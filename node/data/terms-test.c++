#include "terms.h"

#include "shard-state.h"

#include <kj/debug.h>

#include <algorithm>
#include <bit>
#include <iostream>
#include <map>
#include <memory>
#include <set>
#include <stdexcept>

namespace {
using namespace coworkerd::data;
using Strings = std::vector<std::string>;
constexpr uint64_t FORMAT = 7;  // test bucket
const Shard SHARD{std::string(64, 'a'), 4};
const Member A{"a", 1}, B{"b", 2}, C{"c", 3}, D{"d", 4}, E{"e", 5};
const std::vector<Member> members{A, B, C, D, E};

void check(bool ok, const char* context) {
  if (!ok) throw std::runtime_error(context);
}

template <typename F>
void invalid(F attempt) {
  try {
    attempt();
  } catch (const std::invalid_argument&) {
    return;
  }
  throw std::runtime_error("accepted an invalid term or quorum");
}

// A node with no departure in progress.
struct NoDeparture final: VoluntaryDepartureStore {
  kj::Promise<std::optional<VoluntaryDepartureState>> load(std::string) override {
    return std::optional<VoluntaryDepartureState>{};
  }
  kj::Promise<VoluntaryDepartureState> update(std::string, std::function<void(VoluntaryDepartureState&)>) override {
    throw std::logic_error("unexpected departure update");
  }
};

TermRecord proposal(Member owner, Strings partners = {}, const TermRecord* old = nullptr) {
  auto count = quorum(partners.size() + 1, partners.size()).confirmations;
  return {SHARD, old ? old->number + 1 : 1, owner, "instance", std::string(32, owner.nodeId.front()),
      "takeover", 1234567890123, old ? std::optional(old->owner) : std::nullopt,
      old ? old->number : 0, std::move(partners), count};
}

std::string replace(std::string s, std::string_view from, std::string_view to) {
  return s.replace(s.find(from), from.size(), to);
}

void codecs() {
  for (auto kind: {EndMark::RELEASED, EndMark::CONTINUED, EndMark::TAKEN}) {
    EndMark mark{SHARD, 1, B, kind};
    auto bytes = encodeEnd(mark, FORMAT);
    check(decodeEnd(bytes, FORMAT) == mark && !decodeEnd(bytes, FORMAT + 1), "end format");
    check(decodeEnd(replace(bytes, "{", R"({"future":true,)"), FORMAT) == mark, "additional end field");
    for (auto replacement: {"0", "4294967296", "1.0000000000000001", "1e0", "\"1\""}) {
      check(!decodeEnd(replace(bytes, "\"term\":1", std::string("\"term\":") + replacement), FORMAT), "end term");
    }
    check(!decodeEnd(replace(bytes, "{", R"({"kind":"taken",)"), FORMAT), "duplicate end kind");
    check(!decodeEnd(replace(bytes, "\"kind\":", "\"kind\":\"other\",\"old\":"), FORMAT), "unknown end kind");
    for (auto term: {proposal(B), proposal(B, {"a"})}) {
      bool sole = term.partners.empty();
      bool taken = kind == EndMark::TAKEN;
      auto proof = [&](Member writer) { return endProof(term, {SHARD, 1, writer, kind}); };
      check(proof(B) == (taken ? EndProof::INVALID : EndProof::OWNER), "same registration");
      check(proof({"b", 1}) == EndProof::INVALID, "expired owner");
      check(proof({"b", 3}) == (taken ? (sole ? EndProof::INVALID : EndProof::PARTNERS)
          : (sole ? EndProof::OWNER : EndProof::INVALID)), "returning owner");
      check(proof(A) == (!taken ? EndProof::INVALID :
          sole ? EndProof::RETIREMENT_REQUIRED : EndProof::PARTNERS), "foreign writer");
      check(endProof(term, {SHARD, 2, B, kind}) == EndProof::INVALID, "unrelated term");
      check(endProof(term, {{SHARD.namespaceId, 5}, 1, B, kind}) == EndProof::INVALID, "unrelated shard");
    }
  }
  auto first = proposal(A);
  auto term = proposal(B, {"a", "c", "d"}, &first);
  term.reason = "owner \"left\"\n";
  term.owner.nodeEpoch = UINT64_MAX;
  term.number = UINT64_MAX;
  term.previousTerm = UINT64_MAX - 1;
  auto bytes = encodeTerm(term, FORMAT);
  check(bytes == encodeTerm(term, FORMAT) && bytes.find("dataEpoch") == std::string::npos, "unstable term");
  check(decodeTerm(bytes, FORMAT) == term && decodeTerm(encodeTerm(first, FORMAT), FORMAT) == first, "term");
  check(decodeTerm(replace(bytes, "{", R"({"future":[1],)"), FORMAT) == term, "future field");
  check(!decodeTerm(bytes, FORMAT + 1), "term format");
  check(!decodeTerm(replace(encodeTerm(first, FORMAT), "{", R"({"previous":null,)"), FORMAT),
      "null predecessor on first term");
  term.nonce[0] = '0';
  check(encodeTerm(term, FORMAT) != bytes, "two different proposals have equal bytes");
  check(!decodeTerm(replace(bytes, R"(["a","c","d"])", R"(["a","a","d"])"), FORMAT), "duplicate partner");
  check(!decodeTerm(replace(bytes, R"(["a","c","d"])", R"(["a","b","d"])"), FORMAT), "owner partner");
  check(!decodeTerm(replace(bytes, R"("confirmations":2)", R"("confirmations":1.5)"), FORMAT), "fraction");
  check(!decodeTerm(replace(bytes, R"("shard":4)", R"("shard":4294967296)"), FORMAT), "shard overflow");
  check(!decodeTerm(replace(bytes, "18446744073709551615", "18446744073709551616"), FORMAT), "epoch overflow");
  check(!decodeTerm(replace(bytes, "18446744073709551614", "1"), FORMAT), "wrong predecessor");
  check(!decodeTerm(replace(bytes, std::string(32, 'b'), "bad"), FORMAT), "invalid nonce");
  term.confirmations = 0;
  invalid([&] { encodeTerm(term, FORMAT); });
  term.confirmations = 4;
  invalid([&] { encodeTerm(term, FORMAT); });
  for (auto value : {Start::OPEN, Start::VOID}) {
    auto start = encodeStart(value, FORMAT);
    check(decodeStart(replace(start, "{", R"({"more":false,)"), FORMAT) == value, "start");
    check(!decodeStart(start, FORMAT + 1), "start format");
  }
  check(!decodeStart(R"({"format":7,"start":"OPEN"})", FORMAT) &&
      !decodeStart(R"({"format":7,"start":"void","start":"open"})", FORMAT), "invalid start");
  auto release = encodeRelease({SHARD, term.number, term.owner}, FORMAT);
  auto back = decodeRelease(replace(release, "{", R"({"extra":1,)"), FORMAT);
  check(back && back->shard == SHARD && back->number == term.number && back->owner == term.owner, "release");
  check(!decodeRelease(replace(release, R"("shard":4)", R"("shard":4.00000000000000001)"), FORMAT), "release shard");
  check(!decodeRelease(release, FORMAT + 1) && !decodeRelease(replace(release, "\"b\"", "\"..\""), FORMAT),
      "invalid release");
}

void policy() {
  for (uint32_t n = 1; n <= 10; ++n) {
    auto q = quorum(n);
    check(q.partners == std::min(n - 1, 3u) && q.confirmations == (q.partners + 1) / 2, "defaults");
    q = quorum(n, 10);
    check(q.partners == n - 1 && q.confirmations == n / 2, "partner override");
    check(answersNeeded(q) == (n == 1 ? 0 : n - n / 2), "answer threshold");
  }
  check(answersNeeded(quorum(7, 5, 4)) == 2, "confirmation override");
  invalid([] { answersNeeded({3, 2}, 4); });
  invalid([] { quorum(0); });
  invalid([] { quorum(4, 0); });
  invalid([] { quorum(3, 2, 3); });
  invalid([] { quorum(3, 2, 0); });
  std::vector<Connection> links{{"b", false, false, 101}, {"c", true, true, 0}};
  check(choosePartners(members, "a", links, 3) == Strings{"d", "e"}, "exclude unreachable and departing");
  check(choosePartners(members, "b", {}, 2) == Strings{"c", "d"}, "after the owner");
  Strings order{"e", "a", "c", "b", "d"};
  check(successor(order, "c", members) == B && successor(order, "d", members) == E &&
      successor(order, "a", std::vector{D, E}) == D && successor(order, "d", std::vector{D}) == D &&
      !successor(order, "d", std::vector<Member>{}) && !successor(order, "f", members), "successor");

  auto term = proposal(A, {"b", "c", "d"});
  auto decide = [&](bool pending) { return partnerChange(term, members, links, pending, 100); };
  links.resize(1);
  check(decide(true) == PartnerChange::KEEP, "one silent partner is dispensable");
  links.push_back({"c", false, false, 100});
  check(decide(true) == PartnerChange::KEEP, "silence must exceed the window");
  links[1].unchangedMs++;
  check(decide(false) == PartnerChange::KEEP && decide(true) == PartnerChange::REPLACE, "pending writes");
  links[0].unchangedMs = 1;
  links[1] = {"c", true, true, 0};
  check(decide(false) == PartnerChange::REPLACE, "notice broke the remaining quorum");
  links[0].reachable = true;
  check(decide(false) == PartnerChange::KEEP, "dispensable notice");
  term = proposal(A, {"c"});
  links[1] = {"c", true, true, 0};
  check(decide(false) == PartnerChange::REPLACE, "announced stop");
  term = proposal(A, {"d", "e"});
  links.resize(1);
  links[0] = {"b", true, false, 99};
  check(decide(true) == PartnerChange::KEEP, "early return");
  links[0].unchangedMs++;
  check(decide(false) == PartnerChange::READMIT, "stable return");
  auto reduced = proposal(A, {"c", "d", "e"});
  check(partnerChange(reduced, members, links, false, 100) == PartnerChange::KEEP,
      "stable return displaced a full term");
  auto larger = members;
  larger.push_back({"f", 6});
  check(partnerChange(reduced, larger, std::vector<Connection>{{"b", false, false, 101}, {"f", true, false, 100}},
      false, 100, 4) == PartnerChange::READMIT, "configured partner readmission");
}

// The bucket outlives every client. Starts and terms have one winner,
// even when the request reaches the bucket after the client stopped.
struct Bucket {
  std::map<uint64_t, TermRecord> terms;
  std::map<uint64_t, Start> starts;
  std::set<uint64_t> releases;
  std::set<std::string> retired, seenRetirements;
  bool live = true;
  bool fenced = false;
  std::optional<Release> bogus;
  std::optional<std::vector<Member>> currentMembers;
  std::optional<PartnerView> currentView;
  std::set<uint64_t> stoppedTerms;
  std::map<uint64_t, PartnerFence> partnerFences;
  std::optional<Member> owner;
  std::optional<std::string> instance;

  void seed(TermRecord term, std::optional<Start> start = Start::OPEN) {
    if (start) starts.emplace(term.number, *start);
    terms.emplace(term.number, std::move(term));
  }

  uint64_t before(uint64_t n) const {
    while (--n) {
      auto it = starts.find(n);
      check(it != starts.end(), "walk left an undecided start");
      if (it->second == Start::OPEN) break;
    }
    return n;
  }
};

struct Client: TermStore, OwnerDrain {
  Bucket& bucket;
  Strings trace;
  bool stopped = false, drained = false;
  unsigned checks = 0, deleteAt = 0;
  bool failUpload = false, loseReply = false, loseStartReply = false, requeue = false;
  std::string fail;
  std::set<std::string> stalledLookups;
  bool fenced(const TermRecord& term) const override {
    return bucket.fenced || bucket.retired.contains(term.owner.nodeId) || bucket.stoppedTerms.contains(term.number) ||
        (bucket.owner && *bucket.owner != term.owner) || (bucket.instance && *bucket.instance != term.instance);
  }
  explicit Client(Bucket& bucket): bucket(bucket) {}

  virtual kj::Promise<void> step(std::string op) {
    trace.push_back(op);
    if (fail == op) return KJ_EXCEPTION(FAILED, "store failure");
    return kj::READY_NOW;
  }
  virtual void verifyOpen(uint64_t) {}
  virtual bool abandoned() const { return false; }

  kj::Promise<bool> active(Shard shard) override {
    check(shard == SHARD, "checked another registration");
    co_await step("active");
    if (++checks == deleteAt) bucket.live = false;
    co_return bucket.live;
  }
  kj::Promise<void> checkMarker() override { return step("marker"); }
  kj::Promise<std::optional<TermRecord>> latest(Shard) override {
    co_await step("latest");
    if (bucket.terms.empty()) co_return std::nullopt;
    co_return bucket.terms.rbegin()->second;
  }
  kj::Promise<std::optional<TermRecord>> previous(Shard, uint64_t before) override {
    co_await step("previous");
    auto it = bucket.terms.lower_bound(before);
    if (it == bucket.terms.begin()) co_return std::nullopt;
    co_return (--it)->second;
  }
  bool matches(std::span<const Member> expected) const {
    if (std::ranges::any_of(expected, [&](auto& m) { return bucket.retired.contains(m.nodeId); })) return false;
    return !bucket.currentMembers || std::ranges::equal(expected, *bucket.currentMembers);
  }
  kj::Promise<bool> membershipCurrent(Shard shard, std::span<const Member> expected) override {
    check(shard == SHARD, "refreshed another shard");
    co_await step("membership");
    co_return matches(expected);
  }
  kj::Promise<Creation> createTerm(TermRecord next, std::optional<std::span<const Member>> expected,
      CheckPartners checkPartners) override {
    if (expected && requeue) {
      co_await step("queue");
      if (!(co_await membershipCurrent(next.shard, *expected))) co_return Creation::STALE_MEMBERSHIP;
      if (fenced(next)) co_return Creation::CONFLICT;
      if (checkPartners && !checkPartners()) co_return Creation::STALE_PARTNERS;
    }
    co_await step("term");
    check(checks && std::ranges::find(trace, "marker") != trace.end(), "unguarded create");
    if (!bucket.terms.contains(next.number)) {
      if (!expected) co_return Creation::CONFLICT;
      bucket.terms.emplace(next.number, next);
      if (abandoned()) co_await kj::Promise<void>(kj::NEVER_DONE);
      if (!loseReply) co_return Creation::MATCH;
    }
    if (abandoned()) co_await kj::Promise<void>(kj::NEVER_DONE);
    // Read back the actual winner even if a later term has since won.
    co_await step("readBack");
    auto it = bucket.terms.find(next.number);
    co_return it != bucket.terms.end() && encodeTerm(it->second, FORMAT) == encodeTerm(next, FORMAT)
        ? Creation::MATCH : Creation::CONFLICT;
  }
  kj::Promise<std::optional<Start>> createStart(
      Shard shard, uint64_t n, Start start, CheckOpen checkOpen = {}) override {
    co_await step((start == Start::OPEN ? "open" : "void") + std::to_string(n));
    check(checks >= 2 && shard == SHARD && bucket.terms.contains(n), "unguarded start");
    if (!bucket.starts.contains(n) && checkOpen && !checkOpen()) co_return std::nullopt;
    auto [it, created] = bucket.starts.emplace(n, start);
    if (created && start == Start::OPEN) {
      verifyOpen(n);
      if (loseStartReply) {
        co_await step("readStartBack");
        co_return bucket.starts.at(n);
      }
    }
    if (abandoned()) co_await kj::Promise<void>(kj::NEVER_DONE);
    co_return it->second;
  }
  kj::Promise<std::optional<Start>> start(Shard, uint64_t n) override {
    co_await step("start?" + std::to_string(n));
    if (!bucket.starts.contains(n)) co_return std::nullopt;
    co_return bucket.starts.at(n);
  }
  kj::Promise<std::optional<Release>> release(Shard, uint64_t n) override {
    co_await step("release?" + std::to_string(n));
    if (!bucket.releases.contains(n)) co_return std::nullopt;
    if (bucket.bogus) co_return bucket.bogus;
    co_return Release{SHARD, n, bucket.terms.at(n).owner};
  }
  kj::Promise<bool> declaredLost(std::string id) override {
    co_await step("retired?" + id);
    if (stalledLookups.contains(id)) co_await kj::Promise<void>(kj::NEVER_DONE);
    if (!bucket.retired.contains(id)) co_return false;
    bucket.seenRetirements.insert(id);
    co_return true;
  }
  bool retirementSeen(const std::string& id) const override {
    return bucket.seenRetirements.contains(id);
  }
  std::optional<PartnerFence> partnerFence(const TermRecord& old) const override {
    auto it = bucket.partnerFences.find(old.number);
    if (it == bucket.partnerFences.end() || bucket.terms.at(old.number) != old) return {};
    return it->second;
  }
  void beginPartnerDrain(const TermRecord& old, PartnerFence fence) override {
    check(bucket.partnerFences.emplace(old.number, std::move(fence)).second, "replaced an existing fence");
    stopConfirming(old);
  }
  PartnerView refreshPartners(const TermRecord&, const PartnerView& decision) const override {
    return bucket.currentView.value_or(decision);
  }
  void stopConfirming(const TermRecord& old) override {
    bucket.stoppedTerms.insert(old.number);
    trace.push_back("stop");
    stopped = true;
  }
  kj::Promise<void> uploadAll(TermRecord old) override {
    check(draining(old), "upload before stopping confirmations");
    co_await step("upload");
    KJ_REQUIRE(!failUpload, "upload failed");
    drained = true;
  }
};

struct Replies: TermPartners {
  Strings ids;
  std::vector<uint64_t> asked;
  bool stalled = false;
  kj::Promise<void> finish(TermRecord old, TermRecord, DatabaseSink, Answer answer) override {
    asked.push_back(old.number);
    if (stalled) co_await kj::Promise<void>(kj::NEVER_DONE);
    for (auto& id : ids) answer(id, true);
  }
};

void acquisition(kj::WaitScope& wait) {
  auto old = proposal(A, {"b", "c"});
  auto next = proposal(D, {"e"}, &old);
  Replies replies;
  for (unsigned deletion : {1u, 2u}) {
    Bucket bucket;
    bucket.seed(old);
    Client client(bucket);
    client.deleteAt = deletion;
    auto result = takeOver(client, replies, next, {D, E}, {}).wait(wait);
    check(result.status == Takeover::NAMESPACE_GONE && bucket.terms.size() == deletion &&
        !bucket.starts.contains(2) && replies.asked.empty(), "namespace on both sides of create");
  }
  Bucket bucket;
  Client client(bucket);
  check(takeOver(client, replies, old, {A, B, C}, {}).wait(wait).status == Takeover::OPEN &&
      bucket.starts.at(1) == Start::OPEN, "initial term");
  check(takeOver(client, replies, next, members, {}).wait(wait).status == Takeover::INELIGIBLE &&
      !bucket.terms.contains(2), "protected restart");
  check(takeOver(client, replies, next, {{"d", 1}}, {}).wait(wait).status == Takeover::INELIGIBLE,
      "stale membership epoch");
  client.loseReply = true;
  replies.ids = {"b", "b", "d", "not-a-partner"};
  auto waiting = takeOver(client, replies, next, {D, E}, {}).wait(wait);
  check(waiting.status == Takeover::WAITING && waiting.candidate == 2 && waiting.lastOpen == 1 &&
      waiting.required == 2 && waiting.received == 1 && waiting.waitingFor == Strings{"c"} &&
      !bucket.starts.contains(2), "duplicate or unlisted successor counted");
  auto other = next;
  other.nonce[0] = 'e';
  check(takeOver(client, replies, other, {D, E}, {}).wait(wait).status == Takeover::SUPERSEDED,
      "another proposal adopted a lost reply");
  bucket.retired.insert("c");
  auto resumed = takeOver(client, replies, next, {D, E}, {}).wait(wait);
  check(resumed.status == Takeover::OPEN && resumed.required == 1 && resumed.received == 1 &&
      resumed.waitingFor.empty(),
      "retired partner or resume");
  bucket.releases.insert(2);
  check(takeOver(client, replies, next, {D, E}, {}).wait(wait).status != Takeover::OPEN, "reacquired release");

  Bucket voided;
  voided.seed(old);
  voided.seed(next, Start::VOID);
  voided.releases.insert(1);
  Client loser(voided);
  check(takeOver(loser, replies, next, {D, E}, {}).wait(wait).status == Takeover::SUPERSEDED,
      "OPEN lost to VOID");

  Bucket broken;
  broken.seed(next, std::nullopt);
  Client gap(broken);
  auto error = kj::runCatchingExceptions([&] { takeOver(gap, replies, next, {D, E}, {}).wait(wait); });
  check(error != kj::none && broken.starts.empty(), "missing history looked like a new shard");
}

void freshAfterRefusal(kj::WaitScope& wait) {
  auto old = proposal(A, {"b"});
  while (old.number < 7) old = proposal(A, {"b"}, &old);
  auto next = proposal(C, {}, &old);
  Bucket bucket;
  bucket.seed(old);
  Client client(bucket);
  Replies replies;

  // A is still present, then a membership refresh defeats a fresh dispatch.
  auto present = takeOver(client, replies, proposal(C, {"a"}, &old), {A, C}, {}).wait(wait);
  bucket.currentMembers = std::vector{A, C};
  auto stale = takeOver(client, replies, next, {C}, {}).wait(wait);
  check(present.status == Takeover::INELIGIBLE && stale.status == Takeover::INELIGIBLE &&
      std::ranges::count(client.trace, "membership") == 1 && !bucket.terms.contains(8),
      "refused proposal consumed term 8");

  bucket.currentMembers = std::vector{C};
  next.nonce.front() = 'e';
  auto pending = takeOver(client, replies, next, {C}, {}).wait(wait);
  replies.ids = {"b"};
  auto opened = takeOver(client, replies, next, {C}, {}).wait(wait);
  check(pending.status == Takeover::WAITING && opened.status == Takeover::OPEN &&
      bucket.starts.at(8) == Start::OPEN, "fresh attempt failed to acquire term 8");
  bucket.releases.insert(8);
  auto released = takeOver(client, replies, next, {C}, {}).wait(wait);
  check(released.status == Takeover::SUPERSEDED, "release of 8 must supersede only its shard");
  bucket.fenced = true;
  auto fenced = takeOver(client, replies, next, {}, {}).wait(wait);

  NoDeparture clean;
  for (const auto& refusal : {present, stale}) {
    // Notifications of the refusal, wait and verified OPEN may arrive in any order.
    std::string order = "orw";
    do {
      ShardWaitTracker tracker("c", clean, C.nodeEpoch);
      tracker.recoverAdmissionState().wait(wait);
      bool sawWait = false, sawOpen = false;
      for (char event : order) {
        const auto& outcome = event == 'r' ? refusal : event == 'w' ? pending : opened;
        tracker.observeTakeover(old, outcome);
        sawWait = sawWait || event == 'w';
        sawOpen = sawOpen || event == 'o';
        auto request = tracker.checkRequest(SHARD);
        if (sawOpen) {
          check(request.action == ShardRequestAction::SERVE && request.writesAllowed,
              "earlier refusal closed a verified OPEN of 8");
        } else if (sawWait) {
          check(request.action == ShardRequestAction::WAIT_ERROR && !request.writesAllowed && request.wait &&
              request.wait->candidate == 8 && request.wait->missing == Strings{"b"},
              "earlier refusal cleared a fresh wait for 8");
        } else {
          check(request.action == ShardRequestAction::NOT_HELD, "refusal granted ownership");
        }
      }
      auto other = SHARD;
      ++other.number;
      tracker.observeFirstTerm(other, {Takeover::OPEN, 1, 0, 0, 0, {}, C.nodeEpoch});
      tracker.observeTakeover(old, released);
      check(tracker.checkRequest(other).writesAllowed, "release closed a sibling shard");
      check(!tracker.checkRequest(SHARD).writesAllowed, "retry of released 8 left writes open");
      tracker.observeTakeover(old, opened);
      check(tracker.checkRequest(SHARD).action == ShardRequestAction::NOT_HELD,
          "delayed OPEN restored released 8");
    } while (std::next_permutation(order.begin(), order.end()));
  }

  ShardWaitTracker stopped("c", clean, C.nodeEpoch);
  stopped.recoverAdmissionState().wait(wait);
  stopped.observeTakeover(old, opened);
  stopped.observeTakeover(old, fenced);
  check(!stopped.checkRequest(SHARD).writesAllowed, "local fence left 8 open");
  stopped.observeTakeover(old, opened);
  check(!stopped.checkRequest(SHARD).writesAllowed, "delayed OPEN survived the local fence");

  ShardWaitTracker replaced("c", clean, C.nodeEpoch);
  replaced.recoverAdmissionState().wait(wait);
  replaced.observeTakeover(old, opened);
  replaced.markReplaced(SHARD, 9);
  check(replaced.checkRequest(SHARD).action == ShardRequestAction::NOT_HELD, "replacement left 8 open");
  replaced.observeTakeover(old, stale);
  replaced.observeTakeover(old, opened);
  check(replaced.checkRequest(SHARD).action == ShardRequestAction::NOT_HELD,
      "delayed OPEN of 8 survived replacement by 9");
}

void walk(kj::WaitScope& wait) {
  auto one = proposal(A, {"b", "c"});
  auto two = proposal(B, {"a"}, &one);
  auto three = proposal(C, {}, &two);
  auto four = proposal(D, {"e", "a", "b"}, &three);
  for (bool released : {false, true}) {
    Bucket bucket;
    Client client(bucket);
    Replies replies;
    bucket.seed(one);
    bucket.seed(two, Start::VOID);
    bucket.seed(three, std::nullopt);
    if (released) bucket.releases.insert(1);
    check(takeOver(client, replies, four, members, {}).wait(wait).status == Takeover::INELIGIBLE,
        "release below the highest term invited takeover");
    bucket.releases.insert(3);
    auto result = takeOver(client, replies, four, members, {}).wait(wait);
    check(result.lastOpen == 1 && bucket.starts.at(3) == Start::VOID, "stopped at the preceding term");
    if (released) {
      check(result.status == Takeover::OPEN && replies.asked.empty(), "asked after release");
    } else {
      check(result.status == Takeover::WAITING && replies.asked == std::vector<uint64_t>{1}, "wrong round");
    }
  }
}

void soleHolder(kj::WaitScope& wait) {
  auto old = proposal(A);
  auto next = proposal(B, {}, &old);
  Replies replies;
  for (bool retired : {false, true}) {
    Bucket bucket;
    bucket.seed(old);
    Client client(bucket);
    auto waiting = takeOver(client, replies, next, {B}, {}, 1).wait(wait);
    check(waiting.status == Takeover::WAITING && waiting.required == 1 && waiting.received == 0 &&
        waiting.waitingFor == Strings{"a"} && replies.asked.empty(), "sole holder must answer");
    if (retired) bucket.retired.insert("a");
    else bucket.releases.insert(1);
    check(takeOver(client, replies, next, {B}, {}).wait(wait).status == Takeover::OPEN, "holder release or retirement");
  }
  Bucket bucket;
  bucket.seed(old);
  Client client(bucket);
  Member back{"a", 2};
  auto returning = proposal(back, {"b"}, &old);
  check(takeOver(client, replies, returning, {back, B}, {}).wait(wait).status == Takeover::WAITING,
      "same id without upload proof");
  check(takeOver(client, replies, returning, {back, B}, {}, 1).wait(wait).status == Takeover::OPEN &&
      bucket.releases.empty(), "return after uploading own term");
}

// The walk after a released owner wraps once and ends at the owner. Back
// as the only member it takes its own released term without a partner round.
void releasedReturn(kj::WaitScope& wait) {
  auto term = proposal(A);
  while (term.number < 4) term = proposal(A, {}, &term);
  Member back{"a", A.nodeEpoch + 1};
  Strings order{"a", "b"};
  check(successor(order, "a", std::vector{back}) == back && successor(order, "a", std::vector{back, B}) == B,
      "successor after a release");
  {
    Bucket bucket;
    bucket.seed(term);
    bucket.releases.insert(4);
    Client client(bucket);
    Replies partners;
    check(takeOver(client, partners, proposal(A, {}, &term), {A}, {}).wait(wait).status == Takeover::INELIGIBLE &&
        !bucket.terms.contains(5), "released term taken back at the same epoch");
    auto result = takeOver(client, partners, proposal(back, {}, &term), {back}, {}).wait(wait);
    check(result.status == Takeover::OPEN && result.lastOpen == 4 && bucket.starts.at(5) == Start::OPEN &&
        partners.asked.empty(), "sole member could not take back its released term");
  }
  // A failed release read stops a protected return before term 5 exists
  // (§6.4): term 4 stays the highest, open and unreleased.
  {
    Bucket bucket;
    bucket.seed(term);
    Client client(bucket);
    client.fail = "release?4";
    Replies partners;
    auto error = kj::runCatchingExceptions([&] {
      takeOver(client, partners, proposal(back, {}, &term), {back}, {}).wait(wait);
    });
    check(error != kj::none && !bucket.terms.contains(5) && std::ranges::count(client.trace, "term") == 0,
        "failed release read created a term");
  }
  // B is term 4's partner and away. The release needs no partner round
  // (§6.1), so A alone opens term 5 without asking B.
  {
    auto partnered = term;
    partnered.partners = {"b"};
    partnered.confirmations = proposal(A, {"b"}).confirmations;
    Bucket bucket;
    bucket.seed(partnered);
    bucket.releases.insert(4);
    Client client(bucket);
    Replies partners;
    auto result = takeOver(client, partners, proposal(back, {}, &partnered), {back}, {}).wait(wait);
    check(result.status == Takeover::OPEN && bucket.starts.at(5) == Start::OPEN && partners.asked.empty(),
        "released term waited for its partner");
  }
  // An epoch below the released owner's is not a return.
  {
    auto later = term;
    later.owner.nodeEpoch = back.nodeEpoch + 1;
    Bucket bucket;
    bucket.seed(later);
    bucket.releases.insert(4);
    Client client(bucket);
    Replies partners;
    check(takeOver(client, partners, proposal(back, {}, &later), {back}, {}).wait(wait).status ==
        Takeover::INELIGIBLE && !bucket.terms.contains(5), "released term taken back at a lower epoch");
  }
  Bucket bucket;
  bucket.seed(term);
  bucket.releases.insert(4);
  Client client(bucket);
  Replies partners;
  auto refused = takeOver(client, partners, proposal(back, {"b"}, &term), {back, B}, {}).wait(wait);
  check(refused.status == Takeover::INELIGIBLE && !bucket.terms.contains(5),
      "released owner came before the successor");
  Bucket alone = bucket;
  Client returning(alone);
  auto fresh = takeOver(returning, partners, proposal(back, {}, &term), {back}, {}).wait(wait);
  check(fresh.status == Takeover::OPEN, "release consumed 5");
  NoDeparture clean;
  for (bool releaseFirst : {true, false}) {
    ShardWaitTracker tracker("a", clean, A.nodeEpoch);
    tracker.recoverAdmissionState().wait(wait);
    Takeover opened{Takeover::OPEN, 4, 0, 0, 0, {}, A.nodeEpoch};
    if (!releaseFirst) tracker.observeFirstTerm(SHARD, opened);
    tracker.expireLocalEpoch(A.nodeEpoch);
    tracker.beginLocalEpoch(back.nodeEpoch);
    tracker.observeTakeover(term, refused);
    tracker.observeFirstTerm(SHARD, opened);
    check(!tracker.checkRequest(SHARD).writesAllowed, "old OPEN survived release of 4");
    // Isolate the bucket fact from stale-epoch filtering.
    opened.localEpoch = back.nodeEpoch;
    tracker.observeFirstTerm(SHARD, opened);
    check(!tracker.checkRequest(SHARD).writesAllowed, "release of 4 lost on refusal of 5");
    tracker.observeTakeover(term, fresh);
    tracker.observeTakeover(term, refused);
    check(tracker.checkRequest(SHARD).writesAllowed, "refusal consumed fresh 5");
  }
  check(takeOver(client, partners, proposal(B, {"a"}, &term), {back, B}, {}).wait(wait).status == Takeover::OPEN &&
      partners.asked.empty(), "successor could not take a released term");
}

std::string objectId(char digit) {
  return "0000000000000004" + std::string(48, digit);
}

bool placed(const Object& object, const Shard& shard) {
  return object.namespaceId == shard.namespaceId && shardOf(object.objectId, 1024) == shard.number;
}

struct Position {
  std::string holder;
  Database database;
  Term term;
  uint64_t through;

  bool covers(const Position& last) const {
    return holder == last.holder && database == last.database && term == last.term && through == last.through;
  }
};

struct Disk {
  std::optional<Position> settlement;
  bool closed = false, exposureRecorded = false;
  // A complete admission journal (represented by its last entry)
  // or an independently persisted upper bound for the same stream.
  std::optional<Position> journal, bound;
  bool incomplete = false;

  enum class Report { MISSING_ADMISSION, WAITING, COMPLETE };
  Report checkHandover(const Position& facet, const Position& root, const std::optional<FacetKey>& mark,
      const std::optional<Position>& published) const {
    const auto& admitted = journal ? journal : bound;
    if (incomplete || !admitted || admitted->holder != facet.holder ||
        admitted->database != facet.database || admitted->term != facet.term) return Report::MISSING_ADMISSION;
    if (!mark || !mark->deleted || mark->database != facet.database) return Report::WAITING;
    if (!closed || !exposureRecorded || !settlement || !settlement->covers(*admitted)) return Report::WAITING;
    return published && published->covers(root) ? Report::COMPLETE : Report::WAITING;
  }
};

// The returning holder's adapter writes the release. Rebuild it from
// durable evidence after a lost reply. The successor sees only the bucket.
void restartedSoleHolder(kj::WaitScope& wait) {
  struct Holder {
    Disk& disk;
    Bucket& bucket;
    kj::Promise<void> settleAndLoseReply(Position last) {
      disk.closed = true;
      disk.exposureRecorded = true;
      disk.settlement = last;
      return KJ_EXCEPTION(FAILED, "settlement reply lost");
    }
    bool release(const Position& facet, const Position& root, const std::optional<FacetKey>& mark,
        const std::optional<Position>& published) {
      if (disk.checkHandover(facet, root, mark, published) != Disk::Report::COMPLETE) return false;
      return bucket.releases.insert(facet.term.number).second;
    }
  };

  auto old = proposal(A);
  auto next = proposal(B, {}, &old);
  Bucket bucket;
  bucket.seed(old);
  Client successor(bucket);
  Replies replies;
  auto acquire = [&] { return takeOver(successor, replies, next, {B}, {}).wait(wait); };
  check(acquire().status == Takeover::WAITING, "opened without the sole holder");
  Object object{SHARD.namespaceId, objectId('a')};
  Position facet{A.nodeId, {object, 7}, {WRITE_GENERATION, old.number}, 9};
  Position root{A.nodeId, {object, 0}, facet.term, 12};
  FacetKey mark{facet.database, true};
  Disk disk;
  disk.journal = facet;
  {
    Holder first{disk, bucket};
    auto error = kj::runCatchingExceptions([&] { first.settleAndLoseReply(facet).wait(wait); });
    check(error != kj::none && disk.settlement && bucket.releases.empty(), "missing lost settlement reply");
  }
  auto blocked = [&](const std::optional<Position>& proof, const std::optional<FacetKey>& found,
                     const std::optional<Position>& live, const char* why) {
    Disk recovered = disk;
    recovered.settlement = proof;
    Holder restarted{recovered, bucket};
    check(!restarted.release(facet, root, found, live) && bucket.releases.empty() &&
        acquire().status == Takeover::WAITING && !bucket.starts.contains(next.number), why);
  };
  // Hold every other input valid for each mismatch, including the live root.
  auto bad = facet;
  bad.term.number++;
  blocked(bad, mark, root, "wrong settlement term released the shard");
  bad = facet;
  --bad.through;
  blocked(bad, mark, root, "short settlement released the shard");
  bad = facet;
  bad.term.generation++;
  blocked(bad, mark, root, "wrong generation released the shard");
  bad = facet;
  bad.holder = B.nodeId;
  blocked(bad, mark, root, "another holder supplied settlement");
  for (auto other : {Database{object, 8}, Database{{SHARD.namespaceId, objectId('b')}, 7},
           Database{{std::string(64, 'b'), object.objectId}, 7}}) {
    bad = facet;
    bad.database = other;
    blocked(bad, mark, root, "another database supplied settlement");
    blocked(facet, FacetKey{other, true}, root, "another database supplied the permanent mark");
  }
  blocked({}, mark, root, "mark alone released the shard");
  blocked(facet, {}, root, "missing permanent mark");
  blocked(facet, FacetKey{facet.database, false}, root, "facet registration replaced the permanent mark");
  blocked(facet, mark, {}, "settlement discharged the live sibling");
  bad = root;
  --bad.through;
  blocked(facet, mark, bad, "short live publication released the shard");
  bad = root;
  bad.database = facet.database;
  blocked(facet, mark, bad, "facet publication substituted for the live root");
  auto reopened = disk;
  reopened.closed = false;
  Holder unsafe{reopened, bucket};
  check(!unsafe.release(facet, root, mark, root) && acquire().status == Takeover::WAITING,
      "reopened stream released the shard");
  auto forgotten = disk;
  forgotten.exposureRecorded = false;
  Holder incomplete{forgotten, bucket};
  check(!incomplete.release(facet, root, mark, root) && acquire().status == Takeover::WAITING,
      "lost exposure evidence released the shard");
  // Recover from exactly what survived the lost reply.
  Holder restarted{disk, bucket};
  check(restarted.release(facet, root, mark, root) && bucket.releases.contains(old.number) &&
      acquire().status == Takeover::OPEN && replies.asked.empty(), "complete handover did not unblock successor");
}

// Model both sources of admission evidence at the adapter boundary.
// Only the local log knows whether the recovered evidence is complete.
void restartDuringReclamation(kj::WaitScope& wait) {
  struct Partner: PagedTermPartners {
    Partner(): PagedTermPartners(placed) {}
    std::optional<PartnerPage> page;
    kj::Promise<std::optional<PartnerPage>> finishPage(
        std::string, Shard, Term, Term, std::string) override {
      co_return page;
    }
  };
  using Report = Disk::Report;
  // B is either the old owner's partner (and the new owner), or the
  // returning sole holder whose release C needs. Both need the same proof.
  for (bool vote : {false, true}) {
    auto old = vote ? proposal(A, {"b"}) : proposal(B);
    auto next = proposal(vote ? B : C, {}, &old);
    Object object{SHARD.namespaceId, objectId('a')};
    Position four{B.nodeId, {object, 7}, {WRITE_GENERATION, old.number}, 4};
    auto five = four;
    ++five.through;
    Position root{B.nodeId, {object, 0}, four.term, 12};
    FacetKey mark{four.database, true};

    Disk disk;
    disk.settlement = four;
    disk.bound = four;
    disk.journal = five;
    disk.closed = disk.exposureRecorded = true;
    // Crash while the newer admission is still in the journal, or
    // after its independent bound is durable and the entry is gone.
    for (bool reclaimed : {false, true}) {
      Bucket bucket;
      bucket.seed(old);
      Client successor(bucket);
      auto attempt = [&](const Disk& recovered, FacetKey found, std::optional<Position> live, Report expected,
                         const char* why) {
        Partner partner;
        // Only the stream identity is supplied. Recovery has to
        // establish the position independently of the settlement.
        Position stream{B.nodeId, four.database, four.term, 0};
        auto report = recovered.checkHandover(stream, root, found, live);
        if (report == Report::COMPLETE) {
          if (vote) partner.page = PartnerPage{B.nodeId, SHARD, four.term, {root.database}, {}};
          else bucket.releases.insert(old.number);
        }
        size_t hints = 0;
        auto sink = [&](Shard shard, Term term, std::vector<Database> databases) {
          check(shard == SHARD && term.number == next.number && databases == std::vector{root.database},
              "wrong restart hints");
          ++hints;
          return kj::READY_NOW;
        };
        auto result = takeOver(successor, partner, next, {next.owner}, sink).wait(wait);
        bool ready = expected == Report::COMPLETE;
        check(report == expected && result.waitingFor == (ready ? Strings{} : Strings{B.nodeId}) &&
            bucket.releases.contains(old.number) == (!vote && ready) &&
            result.received == (vote && ready ? 1u : 0u) && hints == result.received &&
            result.status == (ready ? Takeover::OPEN : Takeover::WAITING) &&
            bucket.starts.contains(next.number) == ready, why);
      };
      if (reclaimed) {
        // The permanent mark does not authorize discarding admission 5.
        // Stop between persisting its bound and removing its journal entry.
        disk.bound = disk.journal;
        attempt(disk, mark, root, Report::WAITING, "bound allowed release before settlement");
        disk.journal.reset();
        auto lost = disk;
        lost.bound.reset();
        attempt(lost, mark, root, Report::MISSING_ADMISSION, "unreported loss above settlement");
      }
      attempt(disk, mark, root, Report::WAITING, "settlement through four hid the fifth admission");
      auto gap = disk;
      gap.journal.reset();
      gap.bound = four;
      gap.incomplete = true;
      attempt(gap, mark, root, Report::MISSING_ADMISSION, "old bound and settlement masked a journal gap");
      auto settled = disk;
      settled.settlement = five;
      auto missing = settled;
      missing.journal.reset();
      missing.bound.reset();
      attempt(missing, mark, root, Report::MISSING_ADMISSION, "settlement supplied its own admission bound");
      auto incomplete = settled;
      incomplete.incomplete = true;
      attempt(incomplete, mark, root, Report::MISSING_ADMISSION, "incomplete admission evidence counted");
      // A foreign settlement and admission can agree with one
      // another. Bind the pair to the requested stream as well.
      auto foreign = [&](Position wrong, const char* why) {
        auto other = settled;
        (reclaimed ? other.bound : other.journal) = wrong;
        other.settlement = wrong;
        attempt(other, mark, root, Report::MISSING_ADMISSION, why);
      };
      auto wrong = five;
      wrong.holder = A.nodeId;
      foreign(wrong, "evidence from another holder");
      wrong = five;
      wrong.database.number++;
      foreign(wrong, "evidence from another database");
      wrong = five;
      wrong.term.number++;
      foreign(wrong, "evidence from another term");
      wrong = five;
      wrong.term.generation++;
      foreign(wrong, "evidence from another generation");
      attempt(settled, FacetKey{{object, 8}, true}, root, Report::WAITING,
          "another mark covered the reclaimed facet");
      attempt(settled, mark, {}, Report::WAITING, "missing live sibling after reclamation");
      attempt(settled, mark, root, Report::COMPLETE, "complete evidence did not unblock handover");
    }
  }
}

struct Pages: PagedTermPartners {
  Pages(): PagedTermPartners(placed) {}
  std::string invalid;
  unsigned requests = 0;
  bool partial = false, wrong = false;
  kj::Promise<std::optional<PartnerPage>> finishPage(
      std::string id, Shard shard, Term previous, Term next, std::string cursor) override {
    check(id == "b" && shard == SHARD && previous == Term{1, 1} && next == Term{1, 2}, "addressed wrong partner");
    ++requests;
    if (partial && cursor == "next") co_return std::nullopt;
    check(cursor.empty() || cursor == "next", "wrong continuation");
    auto object = Object{shard.namespaceId, objectId(cursor.empty() ? 'b' : 'c')};
    if (invalid == "shard") ++shard.number;
    if (invalid == "term") ++previous.number;
    if (invalid == "namespace") object.namespaceId[0] = 'f';
    if (invalid == "placement") object.objectId = std::string(64, 'b');
    co_return PartnerPage{wrong ? "e" : id, shard, previous, {{object, 0}, {object, 1}}, cursor.empty() ? "next" : ""};
  }
};

void paging(kj::WaitScope& wait) {
  auto old = proposal(A, {"b"});
  auto next = proposal(B, {}, &old);
  for (bool deleted : {false, true}) {
    Bucket bucket;
    Client client(bucket);
    bucket.seed(old);
    Pages pages;
    unsigned delivered = 0;
    auto barrier = kj::newPromiseAndFulfiller<void>();
    auto last = kj::newPromiseAndFulfiller<void>();
    auto sink = [&](Shard shard, Term target, std::vector<Database> page) -> kj::Promise<void> {
      check(shard == SHARD && target == Term{1, 2} && page.size() == 2 &&
          page.front().object.objectId == objectId(delivered == 0 ? 'b' : 'c'), "wrong hint page");
      ++delivered;
      if (delivered == 1) co_await barrier.promise;
      else co_await last.promise;
    };
    auto pending = takeOver(client, pages, next, {B}, sink);
    check(!pending.poll(wait) && pages.requests == 1 && delivered == 1 &&
        !bucket.starts.contains(2), "next page or OPEN before the sink");
    barrier.fulfiller->fulfill();
    check(!pending.poll(wait) && pages.requests == 2 && delivered == 2 &&
        !bucket.starts.contains(2), "OPEN before the final hint page");
    bucket.live = !deleted;
    last.fulfiller->fulfill();
    auto result = pending.wait(wait);
    check(delivered == 2 && result.status == (deleted ? Takeover::NAMESPACE_GONE : Takeover::OPEN) &&
        bucket.starts.contains(2) == !deleted, "last page and namespace recheck");
  }
  Bucket bucket;
  bucket.seed(old);
  Client client(bucket);
  Pages pages;
  auto sink = [](Shard, Term, std::vector<Database>) -> kj::Promise<void> { return kj::READY_NOW; };
  pages.partial = true;
  check(takeOver(client, pages, next, {B}, sink).wait(wait).status == Takeover::WAITING, "partial reply");
  pages.partial = false;
  pages.wrong = true;
  check(takeOver(client, pages, next, {B}, sink).wait(wait).status == Takeover::WAITING, "wrong partner");
  pages.wrong = false;
  for (auto invalid : {"shard", "term", "namespace", "placement"}) {
    pages.invalid = invalid;
    bool sent = false;
    auto bad = [&](Shard, Term, std::vector<Database>) -> kj::Promise<void> {
      sent = true;
      return kj::READY_NOW;
    };
    check(takeOver(client, pages, next, {B}, bad).wait(wait).status == Takeover::WAITING && !sent, invalid);
  }
  pages.invalid.clear();
  auto failed = [](Shard, Term, std::vector<Database>) -> kj::Promise<void> {
    return KJ_EXCEPTION(FAILED, "hint failure");
  };
  auto error = kj::runCatchingExceptions([&] { takeOver(client, pages, next, {B}, failed).wait(wait); });
  check(error != kj::none && !bucket.starts.contains(2), "opened after failed hint");
}

PartnerView replacement() {
  return {{A, D}, {{"b", false, false, 101}, {"c", false, false, 101}, {"d", true, false, 100}}, true, 100};
}

void changes(kj::WaitScope& wait) {
  auto old = proposal(A, {"b", "c"});
  auto next = proposal(A, {"d"}, &old);
  next.nonce[0] = 'e';
  for (unsigned deletion : {0u, 1u, 2u}) {
    Bucket bucket;
    bucket.seed(old);
    Client client(bucket);
    client.deleteAt = deletion;
    auto result = changePartners(client, client, old, next, replacement()).wait(wait);
    if (!deletion) {
      check(result.status == Takeover::OPEN && bucket.starts.at(2) == Start::OPEN &&
          bucket.releases.empty(), "partner change");
      check(client.trace == Strings{"latest", "start?1", "release?1", "stop", "upload", "latest",
          "release?1", "marker", "active", "membership", "term", "active", "start?2", "open2",
          "latest", "release?2", "active"},
          "drain order");
    } else {
      check(result.status == Takeover::NAMESPACE_GONE && !bucket.starts.contains(2) &&
          bucket.terms.size() == deletion, "deleted during partner change");
    }
  }
  Bucket bucket;
  bucket.seed(old);
  Client client(bucket);
  client.failUpload = true;
  auto error = kj::runCatchingExceptions([&] { changePartners(client, client, old, next, replacement()).wait(wait); });
  check(error != kj::none && bucket.terms.size() == 1, "changed partners with pending upload");
  client.failUpload = false;
  bucket.seed(proposal(C, {}, &old), std::nullopt);
  check(changePartners(client, client, old, next, replacement()).wait(wait).status == Takeover::SUPERSEDED &&
      !bucket.starts.contains(2), "did not step back");
}

// Enumerate every possible set of partners that could have confirmed
// a commit before the owner failed. None may be disjoint from the replies.
void intersection(const TermRecord& old, const Strings& answers) {
  unsigned votes = 0;
  for (unsigned i = 0; i < old.partners.size(); ++i) {
    if (std::ranges::find(answers, old.partners[i]) != answers.end()) votes |= 1u << i;
  }
  for (unsigned held = 0; held < (1u << old.partners.size()); ++held) {
    if (std::popcount(held) >= old.confirmations) check(held & votes, "missed a confirmed commit");
  }
}

void numericTokens() {
  auto bytes = encodeTerm(proposal(A, {"b", "c"}), FORMAT);
  for (auto token : {R"("format":7)", R"("shard":4)", R"("confirmations":1)", R"("acquiredAtUnixMs":1234567890123)"}) {
    check(!decodeTerm(replace(bytes, token, std::string(token) + ".0000000000000001"), FORMAT), token);
  }
  check(!decodeStart(R"({"format":7.0000000000000001,"start":"open"})", FORMAT), "fractional format");
  check(!decodeStart(R"({"for\u006dat":7e0,"start":"open"})", FORMAT), "escaped format field");
  check(decodeStart(R"({"other":[1.5,{"format":1e1}],"a:b":"\"","format":7,"start":"open"})", FORMAT)
      == Start::OPEN, "unknown fractions");
  for (unsigned depth : {63, 64}) {
    auto deep = R"({"format":7,"start":"void","unknown":)" + std::string(depth, '[') + "0" +
        std::string(depth, ']') + "}";
    check(decodeStart(deep, FORMAT).has_value() == (depth == 63), "JSON nesting boundary");
  }
  check(!decodeStart(R"({"format":7,"start":"open","extra":0,"extra":1})", FORMAT), "duplicate unknown");
  // The format matches the marker's token exactly, as in bucket-format.md
  // section 11, even where binary64 cannot tell neighbours apart.
  auto record = proposal(A, {"b", "c"});
  const Release release{SHARD, record.number, A};
  constexpr uint64_t exact = uint64_t{1} << 53;
  for (uint64_t format : {exact - 1, exact, exact + 1, UINT64_MAX}) {
    auto start = encodeStart(Start::VOID, format);
    auto term = encodeTerm(record, format);
    auto released = encodeRelease(release, format);
    auto read = decodeRelease(released, format);
    check(decodeStart(start, format) == Start::VOID && decodeTerm(term, format) == record && read &&
        encodeRelease(*read, format) == released, "format near or above 2^53");
    for (uint64_t other : {format - 1, format + 1}) {
      if (other == 0) continue;  // UINT64_MAX + 1
      check(!decodeStart(start, other) && !decodeTerm(term, other) && !decodeRelease(released, other),
          "format compared after rounding");
    }
  }
  // Format 0 is no marker: no record is written or read with it.
  invalid([&] { encodeStart(Start::OPEN, 0); });
  invalid([&] { encodeTerm(record, 0); });
  invalid([&] { encodeRelease(release, 0); });
  auto zero = [](std::string bytes) { return replace(bytes, R"("format":7)", R"("format":0)"); };
  auto released = encodeRelease(release, FORMAT);
  check(!decodeStart(zero(encodeStart(Start::OPEN, FORMAT)), 0) && !decodeTerm(zero(bytes), 0) &&
      !decodeRelease(zero(released), 0), "record with format 0");
  // Integer fields are plain digits in every record.
  for (auto spelled : {"7e0", "7.0", "07"}) {
    check(!decodeRelease(replace(released, R"("format":7)", std::string(R"("format":)") + spelled), FORMAT) &&
        !decodeStart(replace(encodeStart(Start::OPEN, FORMAT), R"("format":7)", std::string(R"("format":)") + spelled),
            FORMAT), spelled);
  }
  check(!decodeTerm(replace(bytes, "takeover", R"(bad\u0000reason)"), FORMAT), "NUL in reason");
}

void plans() {
  auto old = proposal(A, {"c", "d"});
  // The caller supplies one loss interval. A membership listing may
  // discover a change later but adds no time to either comparison.
  constexpr uint64_t ttl = 80, grace = 20;
  auto view = PartnerView{{A, B, C, D}, {{"b", true, false, 100}, {"c", false, false, 110}}, true, ttl + grace};
  auto p = planPartners(old, view);
  check(p.change == PartnerChange::READMIT && p.partners == Strings{"b", "c", "d"} && p.confirmations == 2,
      "stable return beside dispensable silent partner");
  auto vacancy = planPartners(old, {{A, B, D, E}, {{"b", true, false, 100}, {"d", true, false, 200}}, false, 100});
  check(vacancy.change == PartnerChange::READMIT && vacancy.partners == Strings{"b", "d"},
      "absent partner blocked a stable return");

  auto mixed = planPartners(proposal(A, {"d"}), {{A, B, C, D},
      {{"b", true, false, 100}, {"c", true, false, 1, true}, {"d", true, false, 100}}, false, 100});
  check(mixed.change == PartnerChange::READMIT && mixed.partners == Strings{"b", "c", "d"} &&
      mixed.confirmations == 2, "first arrival missing when stable return triggered change");

  auto lost = proposal(A, {"b", "c", "d"});
  PartnerView fresh{members, {{"b", false, false, 101}, {"c", false, false, 101},
      {"d", false, false, 101}, {"e", true, false, 1, true}}, true, 100};
  auto covered = fresh;
  covered.writesPending = false;  // the bucket covered the outstanding writes before this decision
  check(planPartners(lost, covered).change == PartnerChange::KEEP, "changed after bucket coverage");
  // A partner whose lease expired can keep its connection to the owner.
  // The membership drop alone excludes it.
  auto dropped = planPartners(proposal(A, {"b"}), {{A}, {{"b", true, false, 0}}, true, 100});
  check(dropped.change == PartnerChange::REPLACE && dropped.partners.empty() && dropped.confirmations == 0,
      "dropped partner with a live connection kept the term");
  // A stop and another partner's membership drop, link still up, in both
  // orders. While C is present B's stop is dispensable, and the drop then
  // follows the silence rule. After the drop the same stop breaks quorum
  // at once, even when idle (§6.4).
  for (bool stopFirst : {true, false}) {
    for (bool pending : {false, true}) {
      auto three = proposal(A, {"b", "c", "d"});
      PartnerView v{{A, B, C, D}, {{"b", true, false, 200}, {"c", true, false, 200}, {"d", true, false, 200}},
          pending, 100};
      auto stop = [&] {
        v.links[0].announcedStop = true;
        v.rememberStops(three);
      };
      auto drop = [&] {
        v.members = {A, B, D};
        v.rememberStops(three);
      };
      if (stopFirst) {
        stop();
        drop();
      } else {
        drop();
        stop();
      }
      auto plan = planPartners(three, v);
      bool replace = pending || !stopFirst;
      check(three.confirmations == 2 && plan.change == (replace ? PartnerChange::REPLACE : PartnerChange::KEEP) &&
          (!replace || (plan.partners == Strings{"d"} && plan.confirmations == 1)),
          "order of a stop and a membership drop");
    }
  }
  auto withNew = planPartners(lost, fresh);
  check(withNew.change == PartnerChange::REPLACE && withNew.partners == Strings{"e"} &&
      withNew.confirmations == 1, "reachable first arrival excluded");
  check(planPartners(proposal(A, {"b"}), {{A, B, E}, {fresh.links.back()}, false, 100}).change ==
      PartnerChange::GROW, "first arrival left a slot empty");
  check(planPartners(lost, {{A, E, B, C, D}, {fresh.links.back()}, false, 100}).change ==
      PartnerChange::KEEP, "first arrival rebalanced a full term");
  fresh.links.back().reachable = false;
  check(planPartners(lost, fresh).partners.empty(), "unreachable first arrival");
  fresh.links.back() = {"e", true, false, 1, false};
  check(planPartners(lost, fresh).partners.empty(), "return mistaken for a first arrival");

  old = proposal(A, {"d"});
  for (uint64_t b : {1, 99, 100, 101}) {
    for (uint64_t c : {1, 99, 100, 101}) {
      view.links = {{"b", true, false, b}, {"c", true, false, c}};
      auto plan = planPartners(old, view);
      Strings expected;
      if (b >= 100) expected.push_back("b");
      if (c >= 100) expected.push_back("c");
      expected.push_back("d");
      check(plan.partners == expected, "readmission included an unstable peer");
    }
  }
  // Decision 110: the membership drop excludes the partner before its
  // own silence interval has passed.
  view.members = {A};
  view.links = {{"d", false, false, 100}};
  auto silent = planPartners(old, view);
  check(silent.change == PartnerChange::REPLACE && silent.partners.empty(),
      "membership drop waited for the silence rule");
  view.members = {A, B, C, D};
  for (bool pending : {false, true}) {
    for (bool notice : {false, true}) {
      for (uint64_t age : {0, 99, 100, 101}) {
        view.writesPending = pending;
        view.links = {{"d", false, notice, age}};
        check((planPartners(old, view).change == PartnerChange::REPLACE) ==
            (notice || (pending && age > 100)), "notice, age and pending work");
      }
    }
  }
}

void mixedNotices(kj::WaitScope& wait) {
  auto old = proposal(A, {"b", "c", "d"});
  PartnerView notice{{A, B, C, D}, {{"b", true, true, 0}}, false, 100};
  check(planPartners(old, notice).change == PartnerChange::KEEP, "B alone broke quorum");
  for (uint64_t age : {1, 100, 101}) {
    auto view = notice;
    view.rememberStops(old);
    check(view.links.front().notice == Connection::Notice::DISPENSABLE, "dispensable stop required a change");
    view.links.front().unchangedMs = age + 1;
    view.links.push_back({"c", false, false, age});
    for (bool pending : {false, true}) {
      view.writesPending = pending;
      bool replace = pending && age > 100;
      auto expected = replace ? PartnerChange::REPLACE : PartnerChange::KEEP;
      check(planPartners(old, view).change == expected, "old stop waived C's timer");
      auto duplicate = view;
      duplicate.links.front().unchangedMs = 0;
      duplicate.rememberStops(old);
      check(planPartners(old, duplicate).change == expected, "duplicate notice changed the decision");
      auto covered = view;
      covered.writesPending = false;
      check(planPartners(old, covered).change == PartnerChange::KEEP, "ignored bucket coverage");
      auto back = view;
      back.links.back() = {"c", true, false, 0};
      check(planPartners(old, back).change == PartnerChange::KEEP, "C returned before the decision");
    }
    // Reverse the events. B's first notice now breaks quorum immediately.
    auto reverse = view;
    reverse.writesPending = false;
    reverse.links.erase(reverse.links.begin());
    check(planPartners(old, reverse).change == PartnerChange::KEEP, "C alone broke quorum");
    reverse.links.push_back(notice.links.front());
    reverse.rememberStops(old);
    auto plan = planPartners(old, reverse);
    check(plan.change == PartnerChange::REPLACE && plan.partners == Strings{"d"},
        "fresh stop waited for silence");
  }

  auto view = notice;
  view.rememberStops(old);
  view.links.push_back({"c", false, false, 100});
  view.writesPending = true;
  Bucket bucket;
  bucket.seed(old);
  Client owner(bucket);
  auto next = proposal(A, {"d"}, &old);
  next.nonce[0] = 'e';
  check(changePartners(owner, owner, old, next, view).wait(wait).status == Takeover::UNCHANGED &&
      !owner.stopped, "prior notice drained the old term at equality");
  view.links.back().unchangedMs++;
  check(changePartners(owner, owner, old, next, view).wait(wait).status == Takeover::OPEN &&
      bucket.terms.at(2) == next && owner.fenced(old), "stopping sender counted as available");
}

void necessaryStopRetry(kj::WaitScope& wait) {
  auto old = proposal(A, {"b"});
  auto next = proposal(A, {}, &old);
  next.nonce[0] = 'e';
  auto checkRetry = [&](const char* failedRead, bool duplicate) {
    Bucket bucket;
    bucket.seed(old);
    Client first(bucket);
    // A protected restart leaves B listed. The owner is idle.
    PartnerView view{{A, B}, {{"b", true, true, 0}}, false, 100};
    view.rememberStops(old);
    check(planPartners(old, view).change == PartnerChange::REPLACE, "necessary stop not recorded");
    first.fail = failedRead;
    auto error = kj::runCatchingExceptions([&] { changePartners(first, first, old, next, view).wait(wait); });
    check(error != kj::none && first.trace.back() == failedRead && !first.fenced(old) && !first.stopped &&
        bucket.terms.size() == 1 && planPartners(old, view).change == PartnerChange::REPLACE,
        "failed read consumed the replacement or stopped the owner");
    Client retry(bucket);
    // A retry needs no second notice. Also exercise duplicate delivery.
    if (duplicate) {
      view.links.front().reachable = false;
      view.rememberStops(old);
    }
    check(view.links.front().notice == Connection::Notice::REQUIRED &&
        planPartners(old, view).change == PartnerChange::REPLACE, "lost necessary stop on retry");
    check(changePartners(retry, retry, old, next, view).wait(wait).status == Takeover::OPEN &&
        retry.fenced(old) && retry.drained && bucket.terms.at(2) == next &&
        std::ranges::count(retry.trace, "stop") == 1, "replacement did not reach the fence and open");
  };
  for (auto read : {"latest", "start?1", "release?1"}) {
    checkRetry(read, false);
    checkRetry(read, true);
  }

  // The shortage ends when C returns. Another flap cannot reactivate
  // B's old notice. A new stop from B after a return can act again.
  auto three = proposal(A, {"b", "c", "d"});
  PartnerView view{{A, B, C, D}, {{"b", true, true, 0}, {"c", false, false, 1}}, false, 100};
  view.rememberStops(three);
  view.links.back().reachable = true;
  check(planPartners(three, view).change == PartnerChange::KEEP, "replaced despite restored quorum");
  view.rememberStops(three);
  view.links.back().reachable = false;
  view.rememberStops(three);
  check(view.links.front().notice == Connection::Notice::DISPENSABLE &&
      planPartners(three, view).change == PartnerChange::KEEP, "old stop revived on unrelated loss");
  view.links.front().announcedStop = false;
  view.rememberStops(three);
  view.links.front().announcedStop = true;
  view.rememberStops(three);
  check(planPartners(three, view).change == PartnerChange::REPLACE, "ignored a new stop after return");
}

void membership(kj::WaitScope& wait) {
  Bucket bucket;
  Client client(bucket);
  Replies partners;
  for (auto ids : {Strings{}, Strings{"z"}, Strings{"b", "d", "c"}}) {
    auto wrong = proposal(A, ids);
    check(takeOver(client, partners, wrong, {A, B, C, D}, {}).wait(wait).status == Takeover::INELIGIBLE &&
        bucket.terms.empty(), "accepted a fresh proposal outside membership");
  }
  auto wrong = proposal(A, {"b", "c", "d"});
  wrong.confirmations = 1;
  check(takeOver(client, partners, wrong, members, {}).wait(wait).status == Takeover::INELIGIBLE,
      "unconfigured confirmation count");
  auto configured = proposal(A, {"b", "c", "d", "e"});
  configured.confirmations = 3;
  check(takeOver(client, partners, configured, members, {}, {}, {4, 3}).wait(wait).status == Takeover::OPEN,
      "configured fresh term");
  bucket.currentMembers = members;
  check(takeOver(client, partners, configured, {A}, {}).wait(wait).status == Takeover::OPEN,
      "recomputed an existing proposal");
}

void freshPolicy(kj::WaitScope& wait) {
  for (uint32_t count = 1; count <= 9; ++count) {
    auto minimum = (count + 1) / 2;
    for (uint32_t confirmations = 0; confirmations <= count; ++confirmations) {
      if (confirmations < minimum) invalid([&] { quorum(count + 1, count, confirmations); });
      else check(quorum(count + 1, count, confirmations).confirmations == confirmations, "raised confirmation count");
    }
  }
  check(choosePartners(members, "d", {}, 3) == Strings{"e", "a", "b"}, "wrap once");
  check(choosePartners(members, "d", std::vector<Connection>{{"e", false, false, 100}}, 7) ==
      Strings{"a", "b", "c"}, "skip unreachable and stop after one lap");
  auto old = proposal(A, {"b", "c", "d"});
  old.confirmations = 1;
  check(decodeTerm(encodeTerm(old, FORMAT), FORMAT) == old, "reader raised a recorded threshold");
  auto next = proposal(B, {"c", "d", "e"}, &old);
  Bucket released;
  released.seed(old);
  released.releases.insert(1);
  Client client(released);
  Replies replies;
  check(takeOver(client, replies, proposal(B, {"a", "c", "d"}, &old), members, {}).wait(wait).status ==
      Takeover::INELIGIBLE, "selected from the start before wrapping");
  check(takeOver(client, replies, next, members, {}).wait(wait).status == Takeover::OPEN, "released owner order");

  Bucket existing;
  existing.seed(old);
  Client retry(existing);
  check(takeOver(retry, replies, old, members, {}, {}, {4, 3}).wait(wait).status == Takeover::OPEN,
      "retry revalidated an old count");
  replies.ids = {"b", "c"};
  auto result = takeOver(retry, replies, next, {B, C, D, E}, {}).wait(wait);
  check(result.status == Takeover::WAITING && result.required == 3 && result.received == 2,
      "recovery raised recorded confirmations");
  replies.ids.push_back("d");
  check(takeOver(retry, replies, next, {B}, {}).wait(wait).status == Takeover::OPEN, "recovery after third answer");
}

// A sole partner B under an explicit confirmation count of one leaves
// membership while its link stays up, once before and once after a write
// starts waiting. One condition alone keeps the term. With both, no
// partner remains to give the confirmation, so the change is refused
// before the old term is fenced and no partnerless term is created.
// Without the override the change goes ahead.
void droppedSolePartnerOverride(kj::WaitScope& wait) {
  auto old = proposal(A, {"b"});
  for (bool dropFirst : {true, false}) {
    PartnerView view{{A, B}, {{"b", true, false, 200}}, false, 100, {{}, 1}};
    auto next = proposal(A, {}, &old);
    next.nonce[0] = 'e';
    Bucket bucket;
    bucket.seed(old);
    Client owner(bucket);
    auto untouched = [&] {
      return !owner.stopped && !owner.fenced(old) && !owner.drained &&
          std::ranges::count(owner.trace, "term") == 0 && bucket.terms.size() == 1;
    };
    auto drop = [&] {
      view.members = {A};
      view.rememberStops(old);
    };
    auto writeWaits = [&] { view.writesPending = true; };
    if (dropFirst) drop();
    else writeWaits();
    check(planPartners(old, view).change == PartnerChange::KEEP &&
        changePartners(owner, owner, old, next, view).wait(wait).status == Takeover::UNCHANGED && untouched(),
        "one condition changed a sole partner's term");
    if (dropFirst) writeWaits();
    else drop();
    auto planned = kj::runCatchingExceptions([&] { (void)planPartners(old, view); });
    auto changed = kj::runCatchingExceptions([&] { changePartners(owner, owner, old, next, view).wait(wait); });
    check(planned != kj::none && changed != kj::none && untouched(),
        "a dropped sole partner fenced the term or created a partnerless term under the override");
    view.policy.confirmations.reset();
    check(changePartners(owner, owner, old, next, view).wait(wait).status == Takeover::OPEN &&
        bucket.terms.at(2) == next && std::ranges::count(owner.trace, "stop") == 1,
        "the default count did not permit the partnerless term");
  }
}

void fewerEligiblePartners(kj::WaitScope& wait) {
  auto old = proposal(A, {"b", "c", "d"});
  check(quorum(4, {}, 2).confirmations == 2 && quorum(1, {}, 0).confirmations == 0, "independent count");
  for (bool one : {false, true}) {
    // The bucket still lists all five members. The old three partners
    // went silent. The eligible set now contains at most E.
    PartnerView view{members, {{"b", false, false, 101}, {"c", false, false, 101},
        {"d", false, false, 101}, {"e", one, false, 100}}, true, 100, {{}, 2}};
    auto next = proposal(A, one ? Strings{"e"} : Strings{}, &old);
    next.nonce[0] = 'e';
    Bucket bucket;
    bucket.seed(old);
    Client owner(bucket);
    auto error = kj::runCatchingExceptions([&] { changePartners(owner, owner, old, next, view).wait(wait); });
    check(error != kj::none && !owner.stopped && !owner.fenced(old) && !owner.drained &&
        std::ranges::count(owner.trace, "term") == 0 && bucket.terms.size() == 1,
        "out-of-range override stopped the current term");

    Bucket empty;
    Client claimant(empty);
    Replies partners;
    auto snapshot = one ? std::vector{A, E} : std::vector{A};
    auto initial = proposal(A, next.partners);
    auto rejected = kj::runCatchingExceptions([&] {
      takeOver(claimant, partners, initial, snapshot, {}, {}, view.policy).wait(wait);
    });
    check(rejected != kj::none && std::ranges::count(claimant.trace, "term") == 0 && empty.terms.empty(),
        "out-of-range override reached the store");

    view.policy.confirmations.reset();
    auto plan = planPartners(old, view);
    check(plan.change == PartnerChange::REPLACE && plan.partners == next.partners &&
        plan.confirmations == (one ? 1u : 0u), "default based on the full membership");
    check(changePartners(owner, owner, old, next, view).wait(wait).status == Takeover::OPEN &&
        bucket.terms.at(2) == next, "default after eligibility changed");
    view.policy.confirmations = 2;
    view.members = {A};
    check(changePartners(owner, owner, old, next, view).wait(wait).status == Takeover::OPEN &&
        bucket.terms.at(2) == next && std::ranges::count(owner.trace, "stop") == 1,
        "retried a recorded change using a new override");
  }
}

void recoveryProof(kj::WaitScope& wait) {
  auto one = proposal(A, {"b", "c"});
  auto two = proposal(D, {"e"}, &one);
  auto three = proposal(D, {"b"}, &two);
  three.nonce[0] = 'c';
  Bucket bucket;
  bucket.seed(one);
  Client client(bucket);
  Replies replies;
  replies.ids = {"b"};
  check(takeOver(client, replies, two, {D, E}, {}).wait(wait).status == Takeover::WAITING, "missing C");
  PartnerView replace{{B, D}, {{"b", true, false, 101}, {"e", false, false, 101}}, true, 100};
  check(changePartners(client, client, two, three, replace).wait(wait).status != Takeover::OPEN &&
      !bucket.terms.contains(3) && !client.stopped, "drained WAITING term bypassed recovery");
  auto later = proposal(B, {}, &two);
  check(takeOver(client, replies, later, {B}, {}).wait(wait).status == Takeover::WAITING &&
      bucket.starts.at(2) == Start::VOID, "replacement while waiting");
  check(takeOver(client, replies, two, {D, E}, {}).wait(wait).status == Takeover::SUPERSEDED,
      "replaced wait survived");

  for (auto failure : {"marker", "membership", "previous", "latest", "active", "release?1", "retired?b"}) {
    Bucket bad;
    bad.seed(one);
    Client broken(bad);
    broken.fail = failure;
    auto error = kj::runCatchingExceptions([&] { takeOver(broken, replies, two, {D, E}, {}).wait(wait); });
    check(error != kj::none && !bad.starts.contains(2), "store failure granted authority");
  }
  for (auto identity : {Release{SHARD, 1, B}, Release{SHARD, 1, {"a", 2}},
      Release{{SHARD.namespaceId, 7}, 1, A}, Release{SHARD, 2, A}}) {
    Bucket bad;
    bad.seed(one);
    bad.releases.insert(1);
    bad.bogus = identity;
    Client broken(bad);
    auto error = kj::runCatchingExceptions([&] { takeOver(broken, replies, two, {D, E}, {}).wait(wait); });
    check(error != kj::none && !bad.starts.contains(2), "foreign release waived recovery");
  }
  Bucket bad;
  bad.seed(one);
  Client broken(bad);
  two.previousOwner = C;
  check(takeOver(broken, replies, two, {D, E}, {}).wait(wait).status == Takeover::SUPERSEDED,
      "mismatched predecessor");
}

// Suspend before the bucket linearizes one operation. Another attempt
// can complete, give up a term or observe deletion in the meantime.
struct Pause: Client {
  kj::PromiseFulfillerPair<void>& gate;
  std::string at;
  unsigned skip;
  bool paused = false;
  Pause(Bucket& bucket, kj::PromiseFulfillerPair<void>& gate, std::string at, unsigned skip = 0)
      : Client(bucket), gate(gate), at(at), skip(skip) {}
  kj::Promise<void> step(std::string op) override {
    co_await Client::step(op);
    if (!paused && op == at) {
      if (skip) --skip;
      else {
        paused = true;
        co_await gate.promise;
      }
    }
  }
};

void refusalDuringMembership(kj::WaitScope& wait) {
  auto old = proposal(A, {"b"});
  while (old.number < 7) old = proposal(A, {"b"}, &old);
  auto next = proposal(C, {}, &old);
  NoDeparture clean;
  for (std::string at : {"membership", "queue"}) {
    Bucket bucket;
    bucket.seed(old);
    auto gate = kj::newPromiseAndFulfiller<void>();
    Pause first(bucket, gate, at);
    first.requeue = at == "queue";
    Replies partners;
    partners.ids = {"b"};
    auto attempt = takeOver(first, partners, next, {C}, {});
    check(!attempt.poll(wait) && first.paused, "missed membership pause");
    auto upload = kj::newPromiseAndFulfiller<void>();
    Pause owner(bucket, upload, "upload");
    auto opened = takeOver(owner, partners, next, {C}, {}).wait(wait);
    check(opened.status == Takeover::OPEN, "other attempt did not open 8");
    ShardWaitTracker tracker("c", clean, C.nodeEpoch);
    tracker.recoverAdmissionState().wait(wait);
    tracker.observeTakeover(old, opened);
    PartnerView growth{{C, D}, {{"d", true, false, 1, true}}, false, 100};
    bucket.currentMembers = growth.members;
    check(checkPartnerGrowth(owner, owner, next, growth).increase.has_value(), "D did not fence 8");
    auto drain = changePartners(owner, owner, next, proposal(C, {"d"}, &next), growth);
    check(!drain.poll(wait) && owner.paused && owner.fenced(next), "missed upload after growth");
    gate.fulfiller->fulfill();
    tracker.observeTakeover(old, attempt.wait(wait));
    check(!tracker.checkRequest(SHARD).writesAllowed, "stale membership hid a fence on 8");
    tracker.observeTakeover(old, opened);
    check(!tracker.checkRequest(SHARD).writesAllowed, "late OPEN restored fenced 8");
  }

  Bucket bucket;
  bucket.seed(old);
  auto gate = kj::newPromiseAndFulfiller<void>();
  Pause owner(bucket, gate, "release?7");
  PartnerView view{{A, B}, {{"b", false, false, 101}}, true, 100};
  auto change = changePartners(owner, owner, old, proposal(A, {}, &old), view);
  check(!change.poll(wait) && owner.paused && !owner.fenced(old), "missed pre-fence read");
  view.writesPending = false;
  view.members = {A};
  bucket.currentView = view;
  check(planPartners(old, view).change == PartnerChange::KEEP, "bucket coverage did not settle the wait");
  gate.fulfiller->fulfill();
  auto refused = change.wait(wait);
  check(refused.status == Takeover::INELIGIBLE && !owner.fenced(old), "unexpected drain after coverage");
  ShardWaitTracker tracker("a", clean, A.nodeEpoch);
  tracker.recoverAdmissionState().wait(wait);
  Takeover opened{Takeover::OPEN, 7, 0, 0, 0, {}, A.nodeEpoch};
  tracker.observeFirstTerm(SHARD, opened);
  tracker.observeTakeover(old, refused);
  check(tracker.checkRequest(SHARD).writesAllowed, "unfenced refusal closed 7");
  tracker.observeFirstTerm(SHARD, opened);
  check(tracker.checkRequest(SHARD).writesAllowed, "unfenced refusal suppressed OPEN of 7");
}

void membershipEpochs(kj::WaitScope& wait) {
  auto old = proposal(A, {"b"});
  while (old.number < 7) old = proposal(A, {"b"}, &old);
  Member fresh{C.nodeId, C.nodeEpoch + 1};
  Bucket bucket;
  bucket.seed(old);
  auto gate = kj::newPromiseAndFulfiller<void>();
  Pause first(bucket, gate, "queue");
  first.requeue = true;
  Replies partners;
  auto next = proposal(C, {}, &old);
  auto attempt = takeOver(first, partners, next, {C}, {});
  check(!attempt.poll(wait) && first.paused, "missing queued old proposal");
  bucket.owner = fresh;
  bucket.currentMembers = std::vector{fresh};
  gate.fulfiller->fulfill();
  auto refused = attempt.wait(wait);
  auto stale = takeOver(first, partners, next, {C}, {}).wait(wait);
  check(!bucket.terms.contains(8) && refused.localEpoch == C.nodeEpoch && stale.localEpoch == C.nodeEpoch,
      "expired proposal consumed 8 or lost its identity");
  Client owner(bucket);
  auto renewed = proposal(fresh, {}, &old);
  auto pending = takeOver(owner, partners, renewed, {fresh}, {}).wait(wait);
  partners.ids = {"b"};
  auto opened = takeOver(owner, partners, renewed, {fresh}, {}).wait(wait);
  check(pending.status == Takeover::WAITING && opened.status == Takeover::OPEN &&
      opened.localEpoch == fresh.nodeEpoch && pending.localEpoch == fresh.nodeEpoch, "fresh 8 failed");
  NoDeparture clean;
  for (auto& rejected : {refused, stale}) {
    for (unsigned when : {0u, 1u, 2u}) {
      ShardWaitTracker tracker("c", clean, C.nodeEpoch);
      tracker.recoverAdmissionState().wait(wait);
      auto other = SHARD;
      ++other.number;
      Takeover early{Takeover::OPEN, 1, 0, 0, 0, {}, C.nodeEpoch};
      tracker.observeFirstTerm(other, early);
      auto waitingOld = old;
      waitingOld.shard.number += 2;
      tracker.observeTakeover(waitingOld, {Takeover::WAITING, 8, 7, 1, 0, {"b"}, C.nodeEpoch});
      check(tracker.checkRequest(other).writesAllowed && tracker.waitingFor(waitingOld.shard), "old epoch never live");
      tracker.expireLocalEpoch(C.nodeEpoch);
      tracker.observeFirstTerm(other, early);
      check(!tracker.checkRequest(other).writesAllowed && !tracker.waitingFor(waitingOld.shard),
          "expiry kept old authority");
      tracker.beginLocalEpoch(fresh.nodeEpoch);
      if (when == 0) {
        tracker.observeTakeover(old, rejected);
        tracker.observeTakeover(waitingOld, {Takeover::WAITING, 8, 7, 1, 0, {"b"}, C.nodeEpoch});
        check(!tracker.waitingFor(waitingOld.shard), "expired wait was restored");
      }
      tracker.observeTakeover(old, pending);
      if (when == 1) tracker.observeTakeover(old, rejected);
      check(tracker.waitingFor(SHARD) && !tracker.recordPartnerAnswer(SHARD, 8, "b", true, C.nodeEpoch),
          "expired attempt changed the fresh wait");
      tracker.observeTakeover(old, opened);
      if (when == 2) tracker.observeTakeover(old, rejected);
      tracker.observeFirstTerm(other, early);
      tracker.expireLocalEpoch(C.nodeEpoch);
      check(tracker.checkRequest(SHARD).writesAllowed && !tracker.checkRequest(other).writesAllowed,
          "expired attempt changed fresh authority");
    }
  }
  // A stale lease cannot publish OPEN, but its verified observations
  // still rule out earlier terms and persist through later registrations.
  ShardWaitTracker tracker("c", clean, C.nodeEpoch);
  tracker.recoverAdmissionState().wait(wait);
  tracker.beginLocalEpoch(fresh.nodeEpoch);
  tracker.observeTakeover(old, pending);
  check(tracker.recordPartnerAnswer(SHARD, 8, "b", true, fresh.nodeEpoch) &&
      !tracker.markOpened(SHARD, 8, C.nodeEpoch), "expired OPEN completed a fresh wait");
  tracker.expireLocalEpoch(fresh.nodeEpoch);
  tracker.beginLocalEpoch(fresh.nodeEpoch + 1);
  tracker.observeTakeover(old, opened);
  check(!tracker.checkRequest(SHARD).writesAllowed, "expired winner granted authority");
  ShardWaitTracker later("c", clean, fresh.nodeEpoch + 1);
  later.recoverAdmissionState().wait(wait);
  later.observeTakeover(old, pending);
  later.observeFirstTerm(SHARD, {Takeover::OPEN, 7, 0, 0, 0, {}, fresh.nodeEpoch + 1});
  check(!later.checkRequest(SHARD).writesAllowed, "lost creation of 8 from a stale wait");
  bucket.releases.insert(8);
  auto released = takeOver(owner, partners, renewed, {fresh}, {}).wait(wait);
  later.observeTakeover(old, released);
  later.observeFirstTerm(SHARD, {Takeover::OPEN, 8, 0, 0, 0, {}, fresh.nodeEpoch + 1});
  check(!later.checkRequest(SHARD).writesAllowed, "lost release from an expired attempt");
  later.observeFirstTerm(SHARD, {Takeover::OPEN, 9, 0, 0, 0, {}, fresh.nodeEpoch + 1});
  check(later.checkRequest(SHARD).writesAllowed, "release of 8 consumed 9");
}

void competingPartnerFences(kj::WaitScope& wait) {
  auto old = proposal(A, {"b", "c"});
  auto one = proposal(A, {"d"}, &old);
  one.nonce[0] = 'e';
  auto full = proposal(A, {"b", "c", "d"}, &old);
  full.nonce[0] = 'f';
  PartnerView pending{{A, B, C, D}, {{"b", false, false, 101}, {"c", false, false, 101},
      {"d", true, false, 1, true}}, true, 100};
  auto covered = pending;
  covered.writesPending = false;
  check(planPartners(old, pending).partners == one.partners &&
      planPartners(old, covered).partners == full.partners, "expected competing proposals");

  for (auto at : {"latest", "start?1", "release?1"}) {
    Bucket bucket;
    bucket.seed(old);
    auto firstGate = kj::newPromiseAndFulfiller<void>();
    Pause first(bucket, firstGate, at);
    auto stale = changePartners(first, first, old, one, pending);
    check(!stale.poll(wait) && first.paused && !first.fenced(old), "replacement did not wait");

    bucket.currentView = covered;
    auto secondGate = kj::newPromiseAndFulfiller<void>();
    Pause second(bucket, secondGate, "upload");
    auto growth = checkPartnerGrowth(second, second, old, covered);
    check(growth.increase && growth.increase->partners == full.partners &&
        first.partnerFence(old) == PartnerFence{} && first.fenced(old), "growth lost held slots");
    auto valid = changePartners(second, second, old, full, covered);
    check(!valid.poll(wait) && second.paused, "growth skipped upload");
    check(planPartners(old, pending, first.partnerFence(old)).partners == full.partners,
        "old pending count overrode growth fence");

    firstGate.fulfiller->fulfill();
    check(stale.wait(wait).status == Takeover::DRAINING && !first.stopped && !first.drained &&
        !bucket.terms.contains(2) && first.partnerFence(old) == PartnerFence{},
        "older attempt invented vacancies");
    secondGate.fulfiller->fulfill();
    check(valid.wait(wait).status == Takeover::OPEN && bucket.terms.at(2) == full &&
        full.confirmations == 2 && bucket.releases.empty(), "growth lost the race to stale replacement");
  }

  // A resumed change must refresh before upload even if it already
  // sees a fence. D is no longer eligible under the same membership.
  // The old term stays fenced, so a tracker serving it closes writes
  // until the replacement opens. Two attempts obtained OPEN for term 1;
  // the second result is delivered only after the drain.
  {
    Bucket bucket;
    bucket.seed(old);
    Client owner(bucket);
    NoDeparture departures;
    ShardWaitTracker tracker(A.nodeId, departures, A.nodeEpoch);
    tracker.recoverAdmissionState().wait(wait);
    const Takeover openedOld{Takeover::OPEN, old.number, 0, 0, 0, {}, A.nodeEpoch};
    tracker.observeFirstTerm(old.shard, openedOld);
    check(tracker.checkRequest(old.shard).writesAllowed, "tracker did not serve the old term");
    check(checkPartnerGrowth(owner, owner, old, covered).increase.has_value(), "growth did not fence");
    bucket.currentView = covered;
    bucket.currentView->links.back().reachable = false;
    auto stale = changePartners(owner, owner, old, full, covered).wait(wait);
    check(stale.status == Takeover::DRAINING && !owner.drained && bucket.terms.size() == 1 && owner.fenced(old),
        "resumed with stale eligibility");
    check(!tracker.observeTakeover(old, stale) && !tracker.checkRequest(old.shard).writesAllowed &&
        tracker.checkRequest(old.shard).action == ShardRequestAction::NOT_HELD,
        "fenced term kept serving writes");
    tracker.observeFirstTerm(old.shard, openedOld);
    check(!tracker.checkRequest(old.shard).writesAllowed &&
        tracker.checkRequest(old.shard).action == ShardRequestAction::NOT_HELD,
        "a delayed OPEN of the fenced term reopened writes");
    auto plan = planPartners(old, *bucket.currentView, owner.partnerFence(old));
    auto resumed = proposal(A, plan.partners, &old);
    resumed.confirmations = plan.confirmations;
    resumed.nonce[0] = '9';
    check(plan.change == PartnerChange::RESUME && resumed.partners == old.partners, "unexpected replacement plan");
    auto opened = changePartners(owner, owner, old, resumed, *bucket.currentView).wait(wait);
    check(opened.status == Takeover::OPEN && bucket.terms.at(2) == resumed, "replacement did not open");
    check(!tracker.observeTakeover(old, opened) && tracker.checkRequest(old.shard).writesAllowed,
        "replacement did not reopen writes");
    // A delayed result of the stale attempt cannot close the replacement.
    check(!tracker.observeTakeover(old, stale) && tracker.checkRequest(old.shard).writesAllowed,
        "stale attempt closed the replacement");
  }
  {
    Bucket bucket;
    bucket.seed(old);
    auto gate = kj::newPromiseAndFulfiller<void>();
    Pause owner(bucket, gate, "queue");
    owner.requeue = true;
    auto change = changePartners(owner, owner, old, one, pending);
    check(!change.poll(wait) && owner.paused && owner.fenced(old), "expected a queued replacement");
    bucket.partnerFences.clear();
    gate.fulfiller->fulfill();
    check(change.wait(wait).status == Takeover::INELIGIBLE && bucket.terms.size() == 1 &&
        std::ranges::count(owner.trace, "term") == 0, "sent without the shared decision");
  }

  // Reverse the decision. Coverage during a failed replacement upload
  // cannot let a second client reinstate the two relinquished slots.
  Bucket bucket;
  bucket.seed(old);
  auto gate = kj::newPromiseAndFulfiller<void>();
  Pause first(bucket, gate, "upload");
  auto attempt = changePartners(first, first, old, one, pending);
  check(!attempt.poll(wait) && first.paused && first.fenced(old), "replacement did not pause in upload");
  bucket.currentView = covered;
  check(!attempt.poll(wait) && !first.drained && bucket.currentView && !bucket.currentView->writesPending,
      "coverage did not precede upload failure");
  first.failUpload = true;
  gate.fulfiller->fulfill();
  auto error = kj::runCatchingExceptions([&] { attempt.wait(wait); });
  Client second(bucket);
  check(error != kj::none && second.partnerFence(old) == PartnerFence{{"b", "c"}},
      "lost replacement slots during failed upload");
  check(changePartners(second, second, old, full, covered).wait(wait).status == Takeover::DRAINING &&
      !second.drained && !bucket.terms.contains(2), "resumed with the wrong fence");
  check(changePartners(second, second, old, one, covered).wait(wait).status == Takeover::OPEN &&
      !second.stopped && bucket.terms.at(2) == one, "replacement did not survive coverage");
}

void noticeAcrossGrowth(kj::WaitScope& wait) {
  auto old = proposal(A, {"b", "c"});
  auto full = proposal(A, {"b", "c", "d"}, &old);
  full.nonce[0] = 'e';
  Bucket bucket;
  bucket.seed(old);
  auto gate = kj::newPromiseAndFulfiller<void>();
  Pause owner(bucket, gate, "readStartBack");
  owner.loseStartReply = true;
  PartnerView view{{A, B, C}, {{"b", true, true, 0}, {"c", true, false, 100}}, false, 100};
  view.rememberStops(old);
  check(view.links.front().notice == Connection::Notice::DISPENSABLE, "B alone caused a shortage");
  view.members.push_back(D);
  view.links.push_back({"d", true, false, 1, true});
  view.rememberStops(old);
  check(checkPartnerGrowth(owner, owner, old, view).increase.has_value(), "D did not start growth");
  auto change = changePartners(owner, owner, old, full, view);
  check(!change.poll(wait) && owner.paused && bucket.starts.at(2) == Start::OPEN, "missing OPEN reply wait");
  view.links[1] = {"c", false, false, 1};
  gate.fulfiller->fulfill();
  check(change.wait(wait).status == Takeover::OPEN, "growth winner was lost");

  view.links.front().unchangedMs = 2;
  view.rememberStops(full);  // adoption with C already silent
  view.links.front().unchangedMs = 0;
  view.rememberStops(full);  // duplicate from B
  check(view.links.front().notice == Connection::Notice::DISPENSABLE &&
      planPartners(full, view).change == PartnerChange::KEEP, "adoption made a duplicate decisive");
  Client retry(bucket);
  auto shrink = proposal(A, {"d"}, &full);
  shrink.nonce[0] = '0';
  check(changePartners(retry, retry, full, shrink, view).wait(wait).status == Takeover::UNCHANGED &&
      !retry.fenced(full) && !bucket.terms.contains(3), "brief loss after adoption drained an idle term");
  view.writesPending = true;
  view.links[1].unchangedMs = 100;
  check(planPartners(full, view).change == PartnerChange::KEEP, "old notice waived silence interval");
  view.links[1].unchangedMs++;
  check(changePartners(retry, retry, full, shrink, view).wait(wait).status == Takeover::OPEN &&
      bucket.terms.at(3) == shrink, "expired silence did not act after adoption");
}

void stopsDuringGrowth(kj::WaitScope& wait) {
  // B's first notice left enough answers. During growth C also stops.
  // Neither protected restart removes its sender from membership.
  auto old = proposal(A, {"b", "c"});
  auto full = proposal(A, {"b", "c", "d"}, &old);
  full.nonce[0] = 'e';
  auto one = proposal(A, {"d"}, &old);
  one.nonce[0] = 'f';
  for (auto at : {"upload", "membership", "queue"}) {
    Bucket bucket;
    bucket.seed(old);
    auto gate = kj::newPromiseAndFulfiller<void>();
    Pause owner(bucket, gate, at);
    owner.requeue = std::string_view(at) == "queue";
    PartnerView view{{A, B, C, D}, {{"b", true, true, 0}, {"c", true, false, 100},
        {"d", true, false, 1, true}}, false, 100};
    view.rememberStops(old);
    check(checkPartnerGrowth(owner, owner, old, view).increase.has_value(), "growth failed to fence");
    auto change = changePartners(owner, owner, old, full, view);
    check(!change.poll(wait) && owner.paused && owner.partnerFence(old) == PartnerFence{},
        "missing growth wait");
    view.links[1] = {"c", true, true, 0};
    view.rememberStops(old);
    bucket.currentView = view;
    gate.fulfiller->fulfill();
    check(change.wait(wait).status == Takeover::INELIGIBLE && !bucket.terms.contains(2) &&
        std::ranges::count(owner.trace, "term") == 0, "sent despite decisive stop during growth");
    Client retry(bucket);
    auto plan = planPartners(old, view, retry.partnerFence(old));
    check(plan.change == PartnerChange::REPLACE && plan.partners == one.partners && plan.confirmations == 1,
        "first fence hid a necessary stop");
    check(changePartners(retry, retry, old, one, view).wait(wait).status == Takeover::OPEN &&
        bucket.terms.at(2) == one && !retry.stopped && bucket.releases.empty(), "failed to replace after growth");
  }

  // A stop that already relinquished B's slot cannot turn C's
  // subsequent brief silence into another immediate replacement.
  {
    auto three = proposal(A, {"b", "c", "d"});
    three.confirmations = 3;
    auto pair = proposal(A, {"c", "d"}, &three);
    pair.nonce[0] = 'e';
    Bucket bucket;
    bucket.seed(three);
    auto gate = kj::newPromiseAndFulfiller<void>();
    Pause owner(bucket, gate, "upload");
    PartnerView view{{A, B, C, D}, {{"b", true, true, 0}}, false, 100};
    view.rememberStops(three);
    auto task = changePartners(owner, owner, three, pair, view);
    check(!task.poll(wait) && owner.paused && owner.partnerFence(three) == PartnerFence{{"b"}},
        "missing first replacement");
    view.links.push_back({"c", false, false, 1});
    view.rememberStops(three);
    bucket.currentView = view;
    gate.fulfiller->fulfill();
    check(task.wait(wait).status == Takeover::OPEN && bucket.terms.at(2) == pair,
        "consumed stop displaced a second partner");
  }

  // A newly named partner can see OPEN before the owner receives it.
  auto solo = proposal(A);
  auto pair = proposal(A, {"b"}, &solo);
  pair.nonce[0] = 'e';
  Bucket bucket;
  bucket.seed(solo);
  auto gate = kj::newPromiseAndFulfiller<void>();
  Pause owner(bucket, gate, "readStartBack");
  owner.loseStartReply = true;
  PartnerView view{{A, B}, {{"b", true, false, 1, true}}, false, 100};
  check(checkPartnerGrowth(owner, owner, solo, view).increase.has_value(), "solo growth missed B");
  auto change = changePartners(owner, owner, solo, pair, view);
  check(!change.poll(wait) && owner.paused && bucket.starts.at(2) == Start::OPEN, "missing pair OPEN");
  view.links.front() = {"b", true, true, 0};
  view.rememberStops(solo);
  check(view.links.front().notice == Connection::Notice::FRESH, "classified B against the old solo term");
  gate.fulfiller->fulfill();
  check(change.wait(wait).status == Takeover::OPEN, "lost the pair's OPEN after B's first notice");
  view.rememberStops(pair);
  check(view.links.front().notice == Connection::Notice::REQUIRED &&
      planPartners(pair, view).change == PartnerChange::REPLACE, "B's first notice became dispensable");
  auto third = proposal(A, {}, &pair);
  third.nonce[0] = 'f';
  check(changePartners(owner, owner, pair, third, view).wait(wait).status == Takeover::OPEN &&
      bucket.terms.at(3) == third && owner.fenced(pair), "idle owner kept its only stopping partner");
}

void protectedReturn(kj::WaitScope& wait) {
  auto old = proposal(A, {"b"});
  Member back{"a", A.nodeEpoch + 1};
  auto returning = proposal(back, {"b"}, &old);
  returning.instance = "return";
  auto other = proposal(B, {"a"}, &old);
  auto afterExpiry = proposal(B, {}, &old);
  {
    Bucket bucket;
    bucket.seed(old);
    Replies partners;
    partners.ids = {"b"};
    Client observer(bucket);
    check(takeOver(observer, partners, other, {A, B}, {}).wait(wait).status == Takeover::INELIGIBLE,
        "restart protection invited another owner");
    auto stale = proposal(A, {"b"}, &old);
    stale.nonce[0] = 'e';
    check(takeOver(observer, partners, stale, {A, B}, {}).wait(wait).status == Takeover::INELIGIBLE,
        "restart mark authorized an old epoch");
    bucket.fenced = true;
    check(takeOver(observer, partners, returning, {back, B}, {}).wait(wait).status == Takeover::SUPERSEDED &&
        !bucket.terms.contains(2), "restart mark authorized a fenced return");
    bucket.fenced = false;
    auto gate = kj::newPromiseAndFulfiller<void>();
    Pause holder(bucket, gate, "term");
    auto attempt = takeOver(holder, partners, returning, {back, B}, {});
    check(!attempt.poll(wait) && holder.paused && !bucket.terms.contains(2), "protected holder could not start");
    check(takeOver(observer, partners, other, {back, B}, {}).wait(wait).status == Takeover::INELIGIBLE &&
        std::ranges::count(observer.trace, "term") == 0, "another node started during protected return");
    gate.fulfiller->fulfill();
    check(attempt.wait(wait).status == Takeover::OPEN && bucket.terms.at(2) == returning &&
        partners.asked == std::vector<uint64_t>{1} && bucket.releases.empty(), "return skipped handover");
  }
  {
    Bucket bucket;
    bucket.seed(old);
    bucket.releases.insert(1);
    Client holder(bucket);
    Replies partners;
    check(takeOver(holder, partners, returning, {back, B}, {}).wait(wait).status == Takeover::INELIGIBLE &&
        !bucket.terms.contains(2), "continued an already released term as a protected return");
  }

  // Expiry lets B dispatch. A then obtains a new lease and also
  // dispatches before either conditional create reaches the bucket.
  struct Delayed: Pause {
    kj::PromiseFulfillerPair<void>& open;
    bool opening = false;
    Delayed(Bucket& bucket, kj::PromiseFulfillerPair<void>& term, kj::PromiseFulfillerPair<void>& open)
        : Pause(bucket, term, "term"), open(open) {}
    kj::Promise<void> step(std::string op) override {
      co_await Pause::step(op);
      if (op == "open2") {
        opening = true;
        co_await open.promise;
      }
    }
  };
  for (bool holderWins : {false, true}) {
    Bucket bucket;
    bucket.seed(old);
    bucket.currentMembers = std::vector{B};
    Replies partners;
    partners.ids = {"b"};
    auto first = kj::newPromiseAndFulfiller<void>();
    auto second = kj::newPromiseAndFulfiller<void>();
    auto open = kj::newPromiseAndFulfiller<void>();
    Delayed successor(bucket, first, open);
    Delayed holder(bucket, second, open);
    auto b = takeOver(successor, partners, afterExpiry, {B}, {});
    check(!b.poll(wait) && successor.paused, "expiry did not allow dispatch");
    bucket.currentMembers = std::vector{back, B};
    auto a = takeOver(holder, partners, returning, {back, B}, {});
    check(!a.poll(wait) && holder.paused, "return did not race the in-flight create");
    auto& winner = holderWins ? a : b;
    auto& loser = holderWins ? b : a;
    auto& client = holderWins ? holder : successor;
    (holderWins ? second : first).fulfiller->fulfill();
    check(!winner.poll(wait) && client.opening && !bucket.starts.contains(2) &&
        bucket.terms.at(2) == (holderWins ? returning : afterExpiry) &&
        partners.asked == std::vector<uint64_t>{1}, "took authority before delayed OPEN");
    (holderWins ? first : second).fulfiller->fulfill();
    check(loser.wait(wait).status == Takeover::SUPERSEDED && !bucket.starts.contains(2),
        "losing create acquired the term");
    client.open.fulfiller->fulfill();
    check(winner.wait(wait).status == Takeover::OPEN && bucket.starts.at(2) == Start::OPEN &&
        bucket.releases.empty(), "winner missed the fresh start");
  }
}

void coverageBeforeFence(kj::WaitScope& wait) {
  auto old = proposal(A, {"b", "c", "d"});
  auto next = proposal(A, {"d"}, &old);
  next.nonce[0] = 'e';
  for (auto at : {"latest", "start?1", "release?1"}) {
    for (bool required : {false, true}) {
      Bucket bucket;
      bucket.seed(old);
      auto gate = kj::newPromiseAndFulfiller<void>();
      Pause owner(bucket, gate, at);
      PartnerView view{{A, B, C, D}, {{"b", true, true, 0}}, true, 100};
      if (!required) view.rememberStops(old);
      view.links.push_back({"c", false, false, 101});
      view.rememberStops(old);
      check(planPartners(old, view).change == PartnerChange::REPLACE, "expected a pending replacement");
      auto change = changePartners(owner, owner, old, next, view);
      check(!change.poll(wait) && owner.paused && !owner.stopped, "missed pre-fence wait");
      view.writesPending = false;
      bucket.currentView = view;
      gate.fulfiller->fulfill();
      if (required) {
        check(change.wait(wait).status == Takeover::OPEN && owner.fenced(old) && bucket.terms.at(2) == next,
            "coverage consumed a necessary stop");
      } else {
        check(change.wait(wait).status == Takeover::UNCHANGED && !owner.fenced(old) && !owner.stopped &&
            !owner.drained && bucket.terms.size() == 1 && bucket.starts.at(1) == Start::OPEN &&
            bucket.releases.empty(), "coverage arrived before the fence");
      }
    }
  }

  Bucket bucket;
  bucket.seed(old);
  Client owner(bucket);
  PartnerView view{{A, B, C, D}, {{"b", true, true, 0}, {"c", false, false, 1}}, false, 100};
  view.rememberStops(old);
  bucket.currentView = view;
  bucket.currentView->members[1].nodeEpoch++;
  check(changePartners(owner, owner, old, next, view).wait(wait).status == Takeover::INELIGIBLE &&
      !owner.fenced(old) && !owner.stopped, "fenced on an obsolete view");

  // Just after the fence, only the pending count changes. Completing
  // the upload must still open the replacement with D alone.
  for (bool notice : {false, true}) {
    Bucket draining;
    draining.seed(old);
    auto gate = kj::newPromiseAndFulfiller<void>();
    Pause client(draining, gate, "upload");
    PartnerView loss{{A, B, C, D}, {{"b", false, notice, 101}}, true, 100};
    loss.rememberStops(old);
    loss.links.push_back({"c", false, false, 101});
    auto change = changePartners(client, client, old, next, loss);
    check(!change.poll(wait) && client.paused && client.fenced(old), "expected fence before upload");
    loss.writesPending = false;
    draining.currentView = loss;
    gate.fulfiller->fulfill();
    check(change.wait(wait).status == Takeover::OPEN && draining.terms.at(2) == next &&
        client.fenced(old) && draining.releases.empty(), "coverage after the fence cancelled replacement");
  }
}

// #536 publishes the locator inside the start-record adapter. Hold its
// proof here so that a successor can decide VOID during the wait.
void locatorBeforeOpen(kj::WaitScope& wait) {
  struct LocatingStore: Pause {
    using Pause::Pause;
    std::optional<TermRecord> proven;
    std::optional<uint64_t> readVoid;
    kj::Promise<std::optional<Start>> start(Shard shard, uint64_t n) override {
      auto winner = co_await Client::start(shard, n);
      if (winner == Start::VOID) readVoid = n;
      co_return winner;
    }
    kj::Promise<std::optional<Start>> createStart(
        Shard shard, uint64_t n, Start intent, CheckOpen checkOpen = {}) override {
      if (intent == Start::OPEN) {
        auto winner = bucket.terms.at(n);
        co_await step("locator");
        proven = winner;
        if (auto decided = co_await start(shard, n)) co_return *decided;
        KJ_REQUIRE(bucket.live && !fenced(winner) && bucket.terms.rbegin()->second == winner,
            "lost eligibility during locator publication");
      }
      co_return co_await Client::createStart(shard, n, intent, std::move(checkOpen));
    }
  };
  for (bool change : {false, true}) {
    for (std::string_view outcome : {"open", "void", "fenced"}) {
      Bucket bucket;
      auto old = proposal(A, {"b"});
      if (change) bucket.seed(old);
      auto next = proposal(A, {}, change ? &old : nullptr);
      next.nonce[0] = 'e';
      auto gate = kj::newPromiseAndFulfiller<void>();
      LocatingStore owner(bucket, gate, "locator");
      Replies replies;
      PartnerView view{{A}, {}, true, 100};
      auto attempt = [&](LocatingStore& client) {
        if (change) return changePartners(client, client, old, next, view);
        return takeOver(client, replies, next, {A}, {});
      };
      auto task = attempt(owner);
      check(!task.poll(wait) && owner.paused && !owner.proven && !bucket.starts.contains(next.number) &&
          bucket.terms.at(next.number) == next, "sent OPEN before locator proof");
      bool race = outcome == "void";
      if (race) {
        // The retry sees the exact candidate as latest and reads it
        // back before the successor races the candidate's start.
        auto retryGate = kj::newPromiseAndFulfiller<void>();
        LocatingStore retry(bucket, retryGate, "start?" + std::to_string(next.number));
        auto reread = attempt(retry);
        check(!reread.poll(wait) && retry.paused && !retry.readVoid &&
            std::ranges::count(retry.trace, "readBack") == 1 && bucket.terms.rbegin()->second == next,
            "retry did not reach the start read on the winning candidate");
        auto otherGate = kj::newPromiseAndFulfiller<void>();
        LocatingStore successor(bucket, otherGate, "unused");
        auto later = proposal(C, {}, &next);
        auto result = takeOver(successor, replies, later, {C}, {}).wait(wait);
        check(result.status == (change ? Takeover::WAITING : Takeover::OPEN) &&
            bucket.starts.at(next.number) == Start::VOID &&
            std::ranges::count(successor.trace, "locator") == (change ? 0 : 1), "pending proof blocked VOID");
        retryGate.fulfiller->fulfill();
        check(reread.wait(wait).status == Takeover::SUPERSEDED && retry.readVoid == next.number &&
            std::ranges::count(retry.trace, "locator") == 0 && !retry.proven,
            "retry skipped VOID or repeated locator publication");
      }
      if (outcome == "fenced") bucket.fenced = true;
      gate.fulfiller->fulfill();
      if (outcome == "fenced") {
        auto error = kj::runCatchingExceptions([&] { task.wait(wait); });
        check(error != kj::none && owner.proven == next && !bucket.starts.contains(next.number),
            "published OPEN after losing the lease during proof");
        continue;
      }
      auto status = race ? Takeover::SUPERSEDED : Takeover::OPEN;
      check(task.wait(wait).status == status && owner.proven == next &&
          bucket.starts.at(next.number) == (race ? Start::VOID : Start::OPEN), "locator decided authority");
      check(attempt(owner).wait(wait).status == status && std::ranges::count(owner.trace, "locator") == 1,
          "read-back repeated locator publication or changed winner");
    }
  }
}

void concurrentClaims(kj::WaitScope& wait) {
  auto old = proposal(A, {"b", "c"});
  auto change = proposal(A, {"d"}, &old);
  change.nonce[0] = 'e';
  Replies replies;
  replies.ids = {"b", "c"};
  {
    Bucket bucket;
    auto gate = kj::newPromiseAndFulfiller<void>();
    Pause client(bucket, gate, "marker");
    auto task = takeOver(client, replies, proposal(A), {A}, {});
    check(!task.poll(wait) && client.paused, "missing marker wait");
    bucket.currentMembers = members;
    gate.fulfiller->fulfill();
    auto refused = task.wait(wait);
    check(refused.status == Takeover::INELIGIBLE && bucket.terms.empty(),
        "created with membership from before marker check");
    NoDeparture clean;
    ShardWaitTracker tracker("a", clean, A.nodeEpoch);
    tracker.recoverAdmissionState().wait(wait);
    tracker.observeFirstTerm(SHARD, refused);
    bucket.currentMembers = std::vector{A};
    tracker.observeFirstTerm(SHARD, takeOver(client, replies, proposal(A), {A}, {}).wait(wait));
    check(tracker.checkRequest(SHARD).writesAllowed, "refusal consumed the first term");
  }
  {
    Bucket bucket;
    bucket.seed(old);
    auto gate = kj::newPromiseAndFulfiller<void>();
    Pause first(bucket, gate, "term");
    auto next = proposal(D, {"e"}, &old);
    Replies silent;
    silent.stalled = true;
    auto task = takeOver(first, silent, next, {D, E}, {});
    check(!task.poll(wait) && first.paused, "first create already completed");
    Client second(bucket);
    check(takeOver(second, replies, next, {D, E}, {}).wait(wait).status == Takeover::OPEN, "identical winner");
    gate.fulfiller->fulfill();
    check(task.poll(wait) && task.wait(wait).status == Takeover::OPEN && silent.asked.empty(),
        "repeated recovery after a concurrent OPEN");
  }
  {
    Bucket bucket;
    auto gate = kj::newPromiseAndFulfiller<void>();
    Pause first(bucket, gate, "active", 2);
    auto task = takeOver(first, replies, old, {A, B, C}, {});
    check(!task.poll(wait) && first.paused && bucket.starts.at(1) == Start::OPEN, "missing last check");
    Client second(bucket);
    check(takeOver(second, replies, old, {A, B, C}, {}).wait(wait).status == Takeover::OPEN, "second owner");
    check(changePartners(second, second, old, change, replacement()).wait(wait).status == Takeover::OPEN,
        "partner change failed");
    gate.fulfiller->fulfill();
    check(task.wait(wait).status == Takeover::SUPERSEDED && bucket.releases.empty(),
        "old acquisition survived stopConfirming");
  }
}

// A decides its sole-member return on the membership it read (§6.2).
// B joining before the create is dispatched rejects it. B joining after
// leaves term 5 to A, also when A's reply is lost and A retries (§4.1).
void releasedReturnMembership(kj::WaitScope& wait) {
  auto term = proposal(A);
  while (term.number < 4) term = proposal(A, {}, &term);
  Member back{"a", A.nodeEpoch + 1};
  auto solo = proposal(back, {}, &term);
  Replies partners;
  {
    Bucket bucket;
    bucket.seed(term);
    bucket.releases.insert(4);
    bucket.currentMembers = std::vector{back};
    auto gate = kj::newPromiseAndFulfiller<void>();
    Pause client(bucket, gate, "queue");
    client.requeue = true;
    auto task = takeOver(client, partners, solo, {back}, {});
    check(!task.poll(wait) && client.paused, "missing queued return");
    bucket.currentMembers = std::vector{back, B};
    gate.fulfiller->fulfill();
    check(task.wait(wait).status == Takeover::INELIGIBLE && !bucket.terms.contains(5) &&
        std::ranges::count(client.trace, "term") == 0, "queued return dispatched after B joined");
  }
  for (bool lost : {false, true}) {
    Bucket bucket;
    bucket.seed(term);
    bucket.releases.insert(4);
    bucket.currentMembers = std::vector{back};
    auto gate = kj::newPromiseAndFulfiller<void>();
    Pause client(bucket, gate, "term");
    client.loseReply = lost;
    if (lost) client.fail = "readBack";
    auto task = takeOver(client, partners, solo, {back}, {});
    check(!task.poll(wait) && client.paused, "missing dispatched return");
    bucket.currentMembers = std::vector{back, B};
    gate.fulfiller->fulfill();
    if (lost) {
      check(kj::runCatchingExceptions([&] { task.wait(wait); }) != kj::none && bucket.terms.at(5) == solo &&
          !bucket.starts.contains(5), "expected a lost create reply");
      Client successor(bucket);
      check(takeOver(successor, partners, proposal(B, {"a"}, &term), {back, B}, {}).wait(wait).status ==
          Takeover::SUPERSEDED, "B competed with the dispatched return");
      Client retry(bucket);
      check(takeOver(retry, partners, solo, {back, B}, {}).wait(wait).status == Takeover::OPEN,
          "retry after B joined did not open the return");
    } else {
      check(task.wait(wait).status == Takeover::OPEN, "dispatched return was not opened after B joined");
    }
    check(bucket.terms.at(5) == solo && bucket.terms.size() == 2 && bucket.starts.at(5) == Start::OPEN &&
        partners.asked.empty(), "dispatched return was not kept");
  }
}

void membershipAtDispatch(kj::WaitScope& wait) {
  Replies replies;
  auto solo = proposal(A);
  auto full = proposal(A, {"b", "c", "d"});
  full.nonce[0] = 'f';
  for (auto change : {"join", "epoch", "fence", "unknown"}) {
    Bucket bucket;
    bucket.currentMembers = std::vector{A};
    auto gate = kj::newPromiseAndFulfiller<void>();
    Pause client(bucket, gate, "queue");
    client.requeue = true;
    auto task = takeOver(client, replies, solo, {A}, {});
    check(!task.poll(wait) && client.paused, "missing queue after first validation");
    std::string_view kind = change;
    if (kind == "join") bucket.currentMembers = std::vector{A, B, C, D};
    if (kind == "epoch") bucket.currentMembers = std::vector<Member>{{"a", 2}};
    if (kind == "fence") bucket.fenced = true;
    if (kind == "unknown") client.fail = "membership";
    gate.fulfiller->fulfill();
    if (kind == "unknown") {
      auto error = kj::runCatchingExceptions([&] { task.wait(wait); });
      check(error != kj::none, "uncertain membership allowed dispatch");
    } else {
      auto expected = kind == "fence" ? Takeover::SUPERSEDED : Takeover::INELIGIBLE;
      check(task.wait(wait).status == expected, change);
    }
    check(std::ranges::count(client.trace, "term") == 0 && bucket.terms.empty(), "sent after stale check");
  }

  for (bool soloWins : {false, true}) {
    Bucket bucket;
    bucket.currentMembers = std::vector{A};
    auto firstGate = kj::newPromiseAndFulfiller<void>();
    Pause first(bucket, firstGate, "term");
    first.loseReply = true;
    auto early = takeOver(first, replies, solo, {A}, {});
    check(!early.poll(wait) && first.paused, "missing delayed solo create");
    bucket.currentMembers = std::vector{A, B, C, D};
    auto secondGate = kj::newPromiseAndFulfiller<void>();
    Pause second(bucket, secondGate, "term");
    auto late = takeOver(second, replies, full, *bucket.currentMembers, {});
    check(!late.poll(wait) && second.paused, "missing competing create");
    auto& winner = soloWins ? early : late;
    auto& loser = soloWins ? late : early;
    (soloWins ? firstGate : secondGate).fulfiller->fulfill();
    check(winner.wait(wait).status == Takeover::OPEN && bucket.terms.at(1) == (soloWins ? solo : full),
        "revalidated a dispatched winner at acceptance");
    (soloWins ? secondGate : firstGate).fulfiller->fulfill();
    auto& losingClient = soloWins ? second : first;
    check(loser.wait(wait).status == Takeover::SUPERSEDED && losingClient.checks == 1 &&
        std::ranges::count(losingClient.trace, "start?1") == 0, "create accepted different winner bytes");
    Client retry(bucket);
    check(takeOver(retry, replies, soloWins ? solo : full, *bucket.currentMembers, {}).wait(wait).status ==
        Takeover::OPEN && bucket.terms.at(1) == (soloWins ? solo : full), "changed winner on retry");
    // The membership refresh preceded adoption. Do not wait for a second
    // refresh or a pending write to notice the winning term is short.
    PartnerView view{*bucket.currentMembers, {{"b", true, false, 1, true}, {"c", true, false, 1, true},
        {"d", true, false, 1, true}}, false, 100};
    auto growth = checkPartnerGrowth(retry, retry, bucket.terms.at(1), view);
    if (soloWins) {
      check(growth.state == PartnerGrowth::DRAINING && growth.increase &&
          growth.increase->partners == full.partners && growth.increase->confirmations == 2 &&
          retry.fenced(solo) && !growth.localOnly, "solo winner still confirming after adoption");
    } else {
      check(growth.state == PartnerGrowth::FULL && !retry.stopped, "full winner started a drain");
    }
  }

  Bucket bucket;
  bucket.seed(full);
  auto retryGate = kj::newPromiseAndFulfiller<void>();
  Pause retry(bucket, retryGate, "term");
  auto reread = takeOver(retry, replies, full, {A, B, C, D}, {});
  check(!reread.poll(wait) && retry.paused, "missing read-back window");
  bucket.live = false;
  bucket.terms.clear();
  bucket.starts.clear();
  retryGate.fulfiller->fulfill();
  check(reread.wait(wait).status == Takeover::SUPERSEDED && bucket.terms.empty(),
      "read-back recreated a purged term");
}

void retryAfterChange(kj::WaitScope& wait) {
  Bucket bucket;
  auto gate = kj::newPromiseAndFulfiller<void>();
  Pause client(bucket, gate, "readBack");
  client.loseReply = true;
  auto next = proposal(A, {"b", "c", "d"});
  Replies replies;
  auto task = takeOver(client, replies, next, members, {});
  check(!task.poll(wait) && client.paused && bucket.terms.at(1) == next, "missing lost reply");
  bucket.currentMembers = std::vector{A, E};
  Client other(bucket);
  auto retry = takeOver(other, replies, next, *bucket.currentMembers, {}, {}, {4, 1}).wait(wait);
  check(retry.status == Takeover::OPEN && bucket.terms.at(1) == next, "retry recomputed recorded partners");
  gate.fulfiller->fulfill();
  check(task.wait(wait).status == Takeover::OPEN && bucket.terms.at(1) == next, "changed proposal on read-back");
  bucket.live = false;
  check(!other.active(SHARD).wait(wait) &&
      takeOver(other, replies, next, *bucket.currentMembers, {}).wait(wait).status == Takeover::NAMESPACE_GONE,
      "acquired again after observing deletion");
}

void delayed(kj::WaitScope& wait) {
  auto old = proposal(A, {"b", "c"});
  auto next = proposal(D, {"e"}, &old);
  Replies replies;
  replies.ids = {"b", "c"};
  for (bool changing : {false, true}) {
    Bucket bucket;
    bucket.seed(old);
    auto gate = kj::newPromiseAndFulfiller<void>();
    Pause client(bucket, gate, "open2");
    client.loseStartReply = true;
    auto change = proposal(A, {"d"}, &old);
    change.nonce[0] = 'e';
    auto task = changing ? changePartners(client, client, old, change, replacement())
                         : takeOver(client, replies, next, {D, E}, {});
    check(!task.poll(wait) && client.paused, "OPEN did not reach store");
    bucket.live = false;
    gate.fulfiller->fulfill();
    check(task.wait(wait).status == Takeover::NAMESPACE_GONE && bucket.starts.at(2) == Start::OPEN &&
        std::ranges::count(client.trace, "readStartBack") == 1, "late OPEN after deletion granted authority");
    Client retry(bucket);
    auto repeated = changing ? changePartners(retry, retry, old, change, replacement())
                             : takeOver(retry, replies, next, {D, E}, {});
    check(repeated.wait(wait).status == Takeover::NAMESPACE_GONE, "retry acquired a deleted namespace");
  }

  for (bool changing : {false, true}) {
    // The first two registration checks succeeded on retry. Delete the
    // namespace as the caller is reading back the winning OPEN.
    Bucket bucket;
    bucket.seed(old);
    auto change = proposal(A, {"d"}, &old);
    change.nonce[0] = 'e';
    bucket.seed(changing ? change : next);
    auto gate = kj::newPromiseAndFulfiller<void>();
    Pause retry(bucket, gate, "start?2");
    auto task = changing ? changePartners(retry, retry, old, change, replacement())
                         : takeOver(retry, replies, next, {D, E}, {});
    check(!task.poll(wait) && retry.paused && retry.checks == 2, "expected durable start read");
    bucket.live = false;
    gate.fulfiller->fulfill();
    check(task.wait(wait).status == Takeover::NAMESPACE_GONE && retry.checks == 3,
        "reused OPEN after namespace deletion");
  }

  for (bool changing : {false, true}) {
    Bucket bucket;
    bucket.seed(old);
    auto gate = kj::newPromiseAndFulfiller<void>();
    Pause client(bucket, gate, "latest", changing ? 2 : 1);
    auto change = proposal(A, {"d"}, &old);
    change.nonce[0] = 'e';
    auto task = changing ? changePartners(client, client, old, change, replacement())
                         : takeOver(client, replies, next, {D, E}, {});
    check(!task.poll(wait) && client.paused && bucket.starts.at(2) == Start::OPEN, "missing purge window");
    bucket.live = false;
    bucket.terms.clear();
    bucket.starts.clear();
    gate.fulfiller->fulfill();
    check(task.wait(wait).status == Takeover::SUPERSEDED, "authority after namespace purge");
  }

  for (bool local : {false, true}) {
    Bucket bucket;
    bucket.seed(old);
    bucket.seed(next, std::nullopt);
    auto gate = kj::newPromiseAndFulfiller<void>();
    Pause first(bucket, gate, local ? "active" : "start?2", local ? 3 : 0);
    auto task = takeOver(first, replies, next, {D, E}, {});
    check(!task.poll(wait) && first.paused, "could not overlap acquisitions");
    Client second(bucket);
    check(takeOver(second, replies, next, {D, E}, {}).wait(wait).status == Takeover::OPEN, "second attempt");
    if (local) bucket.fenced = true;
    else bucket.releases.insert(2);
    gate.fulfiller->fulfill();
    check(task.wait(wait).status == Takeover::SUPERSEDED, "outstanding attempt survived release");
  }

  for (bool landed : {false, true}) {
    Bucket bucket;
    bucket.seed(old);
    auto gate = kj::newPromiseAndFulfiller<void>();
    Pause first(bucket, gate, landed ? "latest" : "open2", landed ? 1 : 0);
    {
      auto task = takeOver(first, replies, next, {D, E}, {});
      check(!task.poll(wait) && first.paused, "missing abandoned request");
    }
    Client retry(bucket);
    Replies now;
    now.ids = {"b"};
    auto result = takeOver(retry, now, next, {D}, {}).wait(wait);
    check(landed ? result.status == Takeover::OPEN && now.asked.empty()
                 : result.status == Takeover::WAITING && now.asked.size() == 1, "lost OPEN reply");
  }
  Bucket bucket;
  bucket.seed(old);
  auto gate = kj::newPromiseAndFulfiller<void>();
  Pause first(bucket, gate, "latest", 1);
  auto task = takeOver(first, replies, next, {D, E}, {});
  check(!task.poll(wait) && first.paused && bucket.starts.at(2) == Start::OPEN, "missing late latest");
  bucket.seed(proposal(E, {}, &next), std::nullopt);
  gate.fulfiller->fulfill();
  check(task.wait(wait).status == Takeover::SUPERSEDED, "returned OPEN below the highest term");
}

struct Slow: PagedTermPartners {
  Slow(): PagedTermPartners(placed) {}
  Strings stalled, missing;
  unsigned cycling = 0;
  kj::Promise<std::optional<PartnerPage>> finishPage(
      std::string id, Shard shard, Term previous, Term, std::string cursor) override {
    if (std::ranges::find(stalled, id) != stalled.end()) co_await kj::Promise<void>(kj::NEVER_DONE);
    if (std::ranges::find(missing, id) != missing.end()) co_return std::nullopt;
    std::string next;
    if (id == "d") {
      check(++cycling < 8, "cyclic cursor made unbounded progress");
      next = cursor == "x" ? "y" : "x";
    }
    co_return PartnerPage{id, shard, previous, {{{shard.namespaceId, objectId(id.front())}, 0}}, next};
  }
};

// B and C confirmed W. Only C can still report its database after B retires.
struct FinishGates: PagedTermPartners {
  FinishGates(): PagedTermPartners(placed) {}
  std::map<std::string, kj::PromiseFulfillerPair<void>> gates;
  kj::Promise<std::optional<PartnerPage>> finishPage(
      std::string id, Shard shard, Term previous, Term, std::string) override {
    auto& gate = gates.emplace(id, kj::newPromiseAndFulfiller<void>()).first->second;
    co_await gate.promise;
    PartnerPage page{id, shard, previous, {}, {}};
    if (id == "c") page.databases.push_back({{shard.namespaceId, objectId('c')}, 0});
    co_return page;
  }
  void reply(const std::string& id) { gates.at(id).fulfiller->fulfill(); }
};

// Two different store handles represent attempts by one successor. Lose A
// during finish, the last registration read or the adapter's OPEN queue.
void concurrentRetirement(kj::WaitScope& wait) {
  auto old = proposal(D, {"a", "b", "c"});
  auto next = proposal(E, {}, &old);
  for (std::string pause : {"finish", "active", "open2"}) {
    Bucket bucket;
    bucket.seed(old);
    auto gate = kj::newPromiseAndFulfiller<void>();
    Pause first(bucket, gate, pause, pause == "active" ? 2 : 0);
    Client second(bucket);
    FinishGates partners;
    Replies silent;
    auto sink = [](Shard, Term, std::vector<Database>) -> kj::Promise<void> { return kj::READY_NOW; };
    auto task = takeOver(first, partners, next, {E}, sink);
    check(!task.poll(wait), "first attempt missed finish");
    partners.reply("a");
    check(!task.poll(wait), "opened on A");
    if (pause != "finish") {
      partners.reply("b");
      check(!task.poll(wait) && first.paused, "missed pre-dispatch pause");
    }
    bucket.retired.insert("a");
    auto retry = takeOver(second, silent, next, {E}, {}).wait(wait);
    check(retry.status == Takeover::WAITING && retry.waitingFor == Strings{"b", "c"} &&
        retry.retiredPartners.contains("a"), "second attempt missed A's retirement");
    if (pause == "finish") {
      partners.reply("b");
      check(!task.poll(wait) && !bucket.starts.contains(2), "first attempt opened on retired A and B");
      partners.reply("c");
      auto result = task.wait(wait);
      check(result.status == Takeover::OPEN && result.received == 2 && result.retiredPartners.contains("a"),
          "first attempt did not open on B and C");
    } else {
      gate.fulfiller->fulfill();
      auto result = task.wait(wait);
      check(result.status == Takeover::WAITING && !bucket.starts.contains(2) &&
          result.received == 1 && result.required == 2 && result.waitingFor == Strings{"c"} &&
          result.retiredPartners.contains("a"), "stale quorum during OPEN dispatch");
    }
  }
  // A is enough if the other attempt saw B and C retire while their
  // lookups and finish calls in this attempt are still outstanding.
  Bucket bucket;
  bucket.seed(old);
  Client first(bucket), second(bucket);
  first.stalledLookups = {"b", "c"};
  FinishGates partners;
  Replies silent;
  auto task = takeOver(first, partners, next, {E},
      [](Shard, Term, std::vector<Database>) -> kj::Promise<void> { return kj::READY_NOW; });
  check(!task.poll(wait), "missing silent partners");
  bucket.retired = {"b", "c"};
  auto retry = takeOver(second, silent, next, {E}, {}).wait(wait);
  check(retry.status == Takeover::WAITING && retry.required == 1, "second attempt did not wait for A");
  partners.reply("a");
  check(task.poll(wait) && task.wait(wait).status == Takeover::OPEN,
      "waited for partners the successor knows have retired");
}

void retirementOrders(kj::WaitScope& wait) {
  auto old = proposal(D, {"a", "b", "c"});
  auto next = proposal(E, {}, &old);
  {
    auto unanimous = old;
    unanimous.confirmations = 3;
    Bucket bucket;
    bucket.seed(unanimous);
    bucket.retired.insert("b");
    Client client(bucket);
    FinishGates partners;
    auto task = takeOver(client, partners, next, {E},
        [](Shard, Term, std::vector<Database>) -> kj::Promise<void> { return kj::READY_NOW; });
    check(!task.poll(wait), "retirement alone opened a unanimous term");
    partners.reply("a");
    check(task.poll(wait), "did not use the recorded three confirmations");
    auto result = task.wait(wait);
    check(result.status == Takeover::OPEN && result.required == 1 && result.received == 1 &&
        result.retiredPartners.contains("b"), "wrong unanimous recovery count");
  }
  for (bool retireA : {false, true}) {
    for (bool answerFirst : {false, true}) {
      Bucket bucket;
      bucket.seed(old);
      std::string retired = retireA ? "a" : "b";
      bucket.retired.insert(retired);
      auto gate = kj::newPromiseAndFulfiller<void>();
      Pause client(bucket, gate, "retired?" + retired);
      FinishGates partners;
      Strings marked;
      auto sink = [&](Shard, Term, std::vector<Database> page) -> kj::Promise<void> {
        for (auto& db : page) marked.push_back(db.object.objectId);
        return kj::READY_NOW;
      };
      auto task = takeOver(client, partners, next, {E}, sink);
      check(!task.poll(wait) && client.paused, "missing retirement read");
      for (bool answer : {answerFirst, !answerFirst}) {
        if (answer) partners.reply("a");
        else gate.fulfiller->fulfill();
        check(!task.poll(wait) && !bucket.starts.contains(2), "opened on A and a retirement");
      }
      if (retireA) {
        partners.reply("b");
        check(!task.poll(wait) && !bucket.starts.contains(2), "counted retired A with B");
      }
      partners.reply("c");
      check(task.poll(wait), "waited for a retired partner");
      auto result = task.wait(wait);
      check(result.status == Takeover::OPEN && result.required == 2 && result.received == 2 &&
          marked == Strings{objectId('c')}, "opened without C's database for W");
    }
  }

  Bucket bucket;
  bucket.seed(old);
  bucket.retired = {"b", "c"};
  Client client(bucket);
  Replies partners;
  auto silent = takeOver(client, partners, next, {E}, {}).wait(wait);
  NoDeparture clean;
  ShardWaitTracker tracker("e", clean, E.nodeEpoch);
  tracker.recoverAdmissionState().wait(wait);
  WaitingShard expected{SHARD, 2, 1, 1, 0, {"a"}};
  check(silent.status == Takeover::WAITING && silent.required == 1 && silent.received == 0 &&
      tracker.observeTakeover(old, silent) == expected && !bucket.starts.contains(2) &&
      tracker.checkRequest(SHARD).errorJson == waitingError(expected), "wrong wait for silent A");
  partners.ids = {"a"};
  auto resumed = takeOver(client, partners, next, {E}, {}).wait(wait);
  check(resumed.status == Takeover::OPEN && resumed.required == 1 && resumed.received == 1,
      "A alone did not suffice after B and C retired");
}

void retirementRace(kj::WaitScope& wait) {
  auto old = proposal(A, {"b", "c", "d"});
  auto next = proposal(E, {}, &old);
  for (unsigned retired = 0; retired <= 3; ++retired) {
    Bucket bucket;
    bucket.seed(old);
    Client client(bucket);
    Replies partners;
    for (unsigned i = 0; i < 3; ++i) {
      auto& id = old.partners[i];
      if (i < retired) bucket.retired.insert(id);
      else {
        client.stalledLookups.insert(id);
        if (partners.ids.size() < 2) partners.ids.push_back(id);
      }
    }
    partners.stalled = retired == 3;
    auto task = takeOver(client, partners, next, {E}, {});
    check(task.poll(wait), "blocked on a retirement lookup");
    auto result = task.wait(wait);
    check(result.status == Takeover::OPEN && result.required == partners.ids.size() &&
        result.received == result.required, "wrong live answer threshold");
  }
  Bucket bucket;
  bucket.seed(old);
  bucket.retired.insert("b");
  Client client(bucket);
  Replies partners;
  partners.ids = {"b"};
  auto result = takeOver(client, partners, next, {E}, {}).wait(wait);
  check(result.status == Takeover::WAITING && result.received == 0 && result.waitingFor == Strings{"c", "d"},
      "counted a retired partner");
}

void partialEvidence(kj::WaitScope& wait) {
  auto old = proposal(A, {"b", "c", "d"});
  auto next = proposal(E, {}, &old);
  for (bool peerStalls : {false, true}) {
    Bucket bucket;
    bucket.seed(old);
    Client client(bucket);
    Slow partners;
    partners.missing = {"c", "d"};
    // C and D return no pages. Only the redundant proof for B hangs.
    if (peerStalls) {
      bucket.retired.insert("b");
      partners.stalled = {"b"};
    } else {
      client.stalledLookups.insert("b");
    }
    auto sink = [](Shard, Term, std::vector<Database>) -> kj::Promise<void> { return kj::READY_NOW; };
    auto task = takeOver(client, partners, next, {E}, sink);
    check(task.poll(wait), "redundant proof blocked WAITING");
    auto outcome = task.wait(wait);
    check(outcome.status == Takeover::WAITING && outcome.received == (peerStalls ? 0u : 1u) &&
        outcome.waitingFor == Strings{"c", "d"} && !bucket.starts.contains(2), "wrong missing peers");
  }
}

void retiredSuccessor(kj::WaitScope& wait) {
  auto old = proposal(A, {"b", "c", "d"});
  auto next = proposal(B, {}, &old);
  Replies replies;
  replies.ids = {"c"};
  Bucket bucket;
  bucket.seed(old);
  bucket.retired.insert("b");
  Client client(bucket);
  check(takeOver(client, replies, next, {B}, {}).wait(wait).status == Takeover::SUPERSEDED &&
      !bucket.terms.contains(2), "retired successor created a term");
  check(takeOver(client, replies, proposal(E, {"b"}, &old), {E, B}, {}).wait(wait).status ==
      Takeover::INELIGIBLE && !bucket.terms.contains(2), "retired partner in a fresh list");

  Bucket concurrent;
  concurrent.seed(old);
  auto gate = kj::newPromiseAndFulfiller<void>();
  Pause late(concurrent, gate, "retired?b");
  auto task = takeOver(late, replies, next, {B}, {});
  check(!task.poll(wait) && late.paused, "local retirement read did not stall");
  concurrent.retired.insert("b");
  gate.fulfiller->fulfill();
  auto result = task.wait(wait);
  check(result.status == Takeover::SUPERSEDED && result.received == 1 &&
      !concurrent.starts.contains(2) && late.fenced(next), "counted our own retirement");
  check(takeOver(late, replies, next, {B}, {}).wait(wait).status == Takeover::SUPERSEDED,
      "retired node retried its recorded term");

  auto sole = proposal(A);
  Bucket single;
  single.seed(sole);
  auto blocked = kj::newPromiseAndFulfiller<void>();
  Pause returned(single, blocked, "retired?a");
  Member back{"a", 2};
  auto reopen = takeOver(returned, replies, proposal(back, {}, &sole), {back}, {});
  check(!reopen.poll(wait) && returned.paused, "missing holder retirement read");
  single.retired.insert("a");
  blocked.fulfiller->fulfill();
  auto denied = reopen.wait(wait);
  check(denied.status == Takeover::SUPERSEDED && !denied.received && !single.starts.contains(2),
      "sole holder counted its own retirement");
}

void sufficient(kj::WaitScope& wait) {
  for (bool firstStalls : {false, true}) {
    auto old = proposal(A, firstStalls ? Strings{"e", "b", "c"} : Strings{"b", "c", "d"});
    auto next = proposal(B, {}, &old);
    Bucket bucket;
    bucket.seed(old);
    Client client(bucket);
    Slow partners;
    partners.stalled = {"e"};
    Strings marked;
    auto sink = [&](Shard, Term, std::vector<Database> page) -> kj::Promise<void> {
      marked.push_back(page[0].object.objectId);
      return kj::READY_NOW;
    };
    auto task = takeOver(client, partners, next, {B}, sink);
    check(task.poll(wait) && task.wait(wait).status == Takeover::OPEN && marked.size() >= 2 &&
        std::ranges::find(marked, objectId('b')) != marked.end() &&
        std::ranges::find(marked, objectId('c')) != marked.end(), "sufficient replies stalled");
  }
  {
    auto old = proposal(A, {"b", "c", "d"});
    Bucket retired;
    retired.seed(old);
    retired.retired.insert("c");
    retired.retired.insert("d");
    Client client(retired);
    Slow partners;
    // The successor is the only partner left. Its completed local upload suffices.
    partners.stalled = {"c", "d"};
    auto sink = [](Shard, Term, std::vector<Database>) -> kj::Promise<void> { return kj::READY_NOW; };
    auto task = takeOver(client, partners, proposal(B, {}, &old), {B}, sink);
    check(task.poll(wait), "blocked on retired partners");
    auto result = task.wait(wait);
    check(result.status == Takeover::OPEN && result.required == 1 && result.received == 1,
        "local answer did not cover the only remaining partner");
  }
  auto old = proposal(A, {"d"});
  Bucket bucket;
  bucket.seed(old);
  Client client(bucket);
  Slow partners;
  auto sink = [](Shard, Term, std::vector<Database>) -> kj::Promise<void> { return kj::READY_NOW; };
  auto task = takeOver(client, partners, proposal(B, {}, &old), {B}, sink);
  check(task.poll(wait) && task.wait(wait).status == Takeover::WAITING &&
      partners.cycling <= 4, "cyclic continuation counted");
}

void subsets(kj::WaitScope& wait) {
  auto old = proposal(A, {"b", "c", "d"});
  for (unsigned mask = 0; mask < 8; ++mask) {
    for (unsigned membership = 0; membership < 8; ++membership) {
      Bucket bucket;
      bucket.seed(old);
      Client client(bucket);
      Replies replies;
      std::vector<Member> snapshot{E};
      Strings selected;
      for (unsigned i = 0; i < old.partners.size(); ++i) {
        if (mask & (1u << i)) replies.ids.push_back(old.partners[i]);
        if (membership & (1u << i)) {
          snapshot.push_back(members[i + 1]);
          selected.push_back(old.partners[i]);
        }
      }
      auto next = proposal(E, selected, &old);
      auto result = takeOver(client, replies, next, snapshot, {}).wait(wait);
      check(result.received == replies.ids.size() &&
          result.status == (replies.ids.size() >= 2 ? Takeover::OPEN : Takeover::WAITING),
          "new membership changed the old quorum");
      if (result.status == Takeover::OPEN) intersection(old, replies.ids);
    }
  }
}

void growthEvents(kj::WaitScope& wait) {
  auto solo = proposal(A);
  Bucket bucket;
  bucket.seed(solo);
  Client owner(bucket);
  PartnerView view{{A, B, C, D}, {{"b", true, false, 99}, {"c", false, false, 0, true},
      {"d", false, false, 0, true}}, false, 100};
  auto initial = checkPartnerGrowth(owner, owner, solo, {{A}, {}, false, 100});
  check(initial.state == PartnerGrowth::FULL && initial.localOnly, "initial single member");
  auto waiting = checkPartnerGrowth(owner, owner, solo, view);
  check(waiting.state == PartnerGrowth::NO_INCREASE && waiting.localOnly &&
      waiting.recorded == 0 && waiting.defaultPartners == 3 && !owner.stopped,
      "shortfall blocked writes before a partner qualified");
  view.links[1].reachable = true;
  view.policy.confirmations = 2;
  auto invalid = checkPartnerGrowth(owner, owner, solo, view);
  check(invalid.state == PartnerGrowth::INVALID_POLICY && invalid.localOnly && !owner.stopped,
      "invalid growth override stopped confirmations");
  view.policy.confirmations.reset();
  bucket.fenced = true;
  auto fenced = checkPartnerGrowth(owner, owner, solo, view);
  check(fenced.state == PartnerGrowth::FENCED && !fenced.localOnly && !owner.stopped, "grew a fenced term");
  bucket.fenced = false;
  auto partial = checkPartnerGrowth(owner, owner, solo, view);
  check(partial.state == PartnerGrowth::DRAINING && partial.increase &&
      partial.increase->partners == Strings{"c"} && partial.increase->confirmations == 1 &&
      owner.fenced(solo) && !partial.localOnly, "idle growth missed a newcomer or included an early return");
  auto second = proposal(A, {"c"}, &solo);
  second.nonce[0] = 'e';
  owner.failUpload = true;
  auto error = kj::runCatchingExceptions([&] { changePartners(owner, owner, solo, second, view).wait(wait); });
  auto failed = checkPartnerGrowth(owner, owner, solo, view);
  check(error != kj::none && failed.state == PartnerGrowth::DRAINING && !failed.localOnly &&
      failed.recorded == 0 && failed.defaultPartners == 3 && bucket.terms.size() == 1,
      "failed drain concealed the shortfall");
  owner.failUpload = false;
  check(changePartners(owner, owner, solo, second, view).wait(wait).status == Takeover::OPEN &&
      std::ranges::count(owner.trace, "stop") == 1, "partial growth repeated the stop");
  auto stillShort = checkPartnerGrowth(owner, owner, second, view);
  check(stillShort.state == PartnerGrowth::NO_INCREASE && !stillShort.localOnly &&
      stillShort.recorded == 1 && stillShort.defaultPartners == 3 && !owner.fenced(second),
      "partial increase concealed the shortfall");
  auto smaller = view;
  smaller.members = {A, C};
  check(checkPartnerGrowth(owner, owner, second, smaller).state == PartnerGrowth::FULL,
      "lower default did not clear shortfall");
  view.links[0].unchangedMs = 100;
  view.links[2].reachable = true;
  auto eligible = checkPartnerGrowth(owner, owner, second, view);
  check(eligible.state == PartnerGrowth::DRAINING && eligible.increase &&
      eligible.increase->partners == Strings{"b", "c", "d"} && owner.fenced(second),
      "eligibility change did not fence immediately");
  auto third = proposal(A, eligible.increase->partners, &second);
  third.nonce[0] = 'f';
  check(changePartners(owner, owner, second, third, view).wait(wait).status == Takeover::OPEN &&
      bucket.releases.empty() && checkPartnerGrowth(owner, owner, third, view).state == PartnerGrowth::FULL,
      "sufficient OPEN did not clear the shortfall");
  view.members.push_back(E);
  view.links.push_back({"e", true, false, 1, true});
  view.policy.partners = 4;
  check(checkPartnerGrowth(owner, owner, third, view).state == PartnerGrowth::FULL &&
      planPartners(third, view).change == PartnerChange::KEEP && !owner.fenced(third),
      "growth used configured count instead of membership default");
}

void interruptedDrain(kj::WaitScope& wait) {
  auto old = proposal(A, {"b"});
  auto next = proposal(A, {}, &old);
  next.nonce[0] = 'e';
  Bucket bucket;
  bucket.seed(old);
  auto gate = kj::newPromiseAndFulfiller<void>();
  Pause first(bucket, gate, "upload");
  PartnerView lost{{A}, {}, true, 100};
  auto task = changePartners(first, first, old, next, lost);
  check(!task.poll(wait) && first.paused && first.draining(old), "drain not shared");
  Member back{"b", B.nodeEpoch + 1};
  bucket.currentMembers = std::vector{A, back};
  gate.fulfiller->fulfill();
  check(task.wait(wait).status == Takeover::INELIGIBLE && first.fenced(old) &&
      !bucket.terms.contains(2), "obsolete partner change survived upload");

  Client resumed(bucket);
  PartnerView current{*bucket.currentMembers, {{"b", true, false, 100, false, true}}, false, 100};
  check(planPartners(old, current).change == PartnerChange::KEEP, "original cause still present");
  auto plan = planPartners(old, current, resumed.partnerFence(old));
  check(plan.change == PartnerChange::RESUME && plan.partners == Strings{"b"} && plan.confirmations == 1,
      "no way to finish interrupted drain");
  auto fresh = proposal(A, plan.partners, &old);
  fresh.nonce[0] = 'f';
  resumed.failUpload = true;
  auto error = kj::runCatchingExceptions([&] { changePartners(resumed, resumed, old, fresh, current).wait(wait); });
  check(error != kj::none && !bucket.terms.contains(2) && resumed.fenced(old), "resume skipped upload");
  resumed.failUpload = false;
  check(changePartners(resumed, resumed, old, fresh, current).wait(wait).status == Takeover::OPEN &&
      bucket.terms.at(2) == fresh && resumed.fenced(old) && !resumed.fenced(fresh) && resumed.drained &&
      !resumed.stopped && bucket.releases.empty(), "did not complete interrupted drain");
}

void returningIncumbent(kj::WaitScope& wait) {
  auto old = proposal(A, {"b"});
  auto solo = proposal(A, {}, &old);
  solo.nonce[0] = 'e';
  auto pair = proposal(A, {"b"}, &old);
  pair.nonce[0] = 'f';
  Member back{"b", B.nodeEpoch + 1};
  for (uint64_t age : {1, 99, 100, 101}) {
    Bucket bucket;
    bucket.seed(old);
    bucket.currentMembers = std::vector{A, B};
    PartnerView leaving{*bucket.currentMembers, {{"b", true, true, 0}}, false, 100};
    auto gate = kj::newPromiseAndFulfiller<void>();
    Pause owner(bucket, gate, "upload");
    auto first = changePartners(owner, owner, old, solo, leaving);
    check(!first.poll(wait) && owner.paused && owner.fenced(old), "announced maintenance did not fence");
    bucket.currentMembers = std::vector{A};
    bucket.currentMembers = std::vector{A, back};
    PartnerView view{*bucket.currentMembers, {{"b", true, false, age, false, true}}, false, 100};
    bucket.currentView = view;
    gate.fulfiller->fulfill();
    check(first.wait(wait).status == Takeover::INELIGIBLE && !bucket.terms.contains(2),
        "old membership survived a new epoch");
    Client resumed(bucket);
    auto plan = planPartners(old, view, resumed.partnerFence(old));
    bool stable = age >= 100;
    const auto& expected = stable ? pair : solo;
    check(plan.change == PartnerChange::RESUME && plan.partners == expected.partners &&
        plan.confirmations == expected.confirmations, "old id bypassed individual return timer");
    if (!stable) {
      check(changePartners(resumed, resumed, old, pair, view).wait(wait).status == Takeover::DRAINING &&
          !bucket.terms.contains(2) && resumed.fenced(old), "early incumbent rejoined");
    }
    check(changePartners(resumed, resumed, old, expected, view).wait(wait).status == Takeover::OPEN &&
        bucket.terms.at(2) == expected && bucket.releases.empty(), "wrong resumed winner");
    if (!stable) {
      check(checkPartnerGrowth(resumed, resumed, solo, view).state == PartnerGrowth::NO_INCREASE,
          "growth bypassed old partner timer");
      view.links.front().unchangedMs = 100;
      check(checkPartnerGrowth(resumed, resumed, solo, view).state == PartnerGrowth::DRAINING,
          "stable incumbent could not fill the vacancy");
    }
  }
  // A second flap can invalidate an otherwise eligible resumed proposal
  // after the old partner completed its first full stable interval.
  Bucket bucket;
  bucket.seed(old);
  Client first(bucket);
  first.beginPartnerDrain(old, PartnerFence{{"b"}});
  auto gate = kj::newPromiseAndFulfiller<void>();
  Pause requeued(bucket, gate, "queue");
  requeued.requeue = true;
  PartnerView view{{A, back}, {{"b", true, false, 100, false, true}}, false, 100};
  auto task = changePartners(requeued, requeued, old, pair, view);
  check(!task.poll(wait) && requeued.paused, "missing resumed queue");
  view.links.front().unchangedMs = 1;
  bucket.currentView = view;
  gate.fulfiller->fulfill();
  check(task.wait(wait).status == Takeover::INELIGIBLE && !bucket.terms.contains(2) && first.fenced(old),
      "returning incumbent flapped during queue");
}

void disconnectedReturn(kj::WaitScope& wait) {
  auto old = proposal(A, {"b"});
  auto solo = proposal(A, {}, &old);
  solo.nonce[0] = 'e';
  auto pair = proposal(A, {"b"}, &old);
  pair.nonce[0] = 'f';
  Bucket bucket;
  bucket.seed(old);
  auto gate = kj::newPromiseAndFulfiller<void>();
  Pause first(bucket, gate, "upload");
  PartnerView view{{A, B}, {{"b", true, true, 0}}, false, 100};
  auto attempt = changePartners(first, first, old, solo, view);
  check(!attempt.poll(wait) && first.paused && first.draining(old), "missing maintenance drain");
  bucket.currentMembers = std::vector{A};
  view.members = {A, {"b", B.nodeEpoch + 1}};
  view.links.front() = {"b", true, false, 1, false, true};
  bucket.currentMembers = view.members;
  bucket.currentView = view;
  gate.fulfiller->fulfill();
  auto refused = attempt.wait(wait);
  check(refused.status == Takeover::INELIGIBLE, "stale membership dispatched");
  NoDeparture clean;
  ShardWaitTracker tracker("a", clean, A.nodeEpoch);
  tracker.recoverAdmissionState().wait(wait);
  tracker.observeFirstTerm(SHARD, {Takeover::OPEN, 1, 0, 0, 0, {}, A.nodeEpoch});
  tracker.observeTakeover(old, refused);
  check(!tracker.checkRequest(SHARD).writesAllowed, "refused change left drained term open");
  tracker.observeFirstTerm(SHARD, {Takeover::OPEN, 1, 0, 0, 0, {}, A.nodeEpoch});
  check(!tracker.checkRequest(SHARD).writesAllowed, "delayed OPEN revived a drained predecessor");
  Client retry(bucket);
  check(planPartners(old, view, retry.partnerFence(old)).partners.empty(), "premature return after maintenance");

  view.links.front().newToShard = true;
  check(planPartners(old, view, PartnerFence{}).partners.empty(), "a new epoch erased the return history");
  view.links.front().newToShard = false;

  // A second disconnect without a notice cannot turn the same id into
  // a silent incumbent. There are no pending writes left after upload.
  view.links.front().reachable = false;
  bucket.currentView = view;
  check(planPartners(old, view, retry.partnerFence(old)).partners.empty(), "silent return regained a slot");
  check(changePartners(retry, retry, old, pair, view).wait(wait).status == Takeover::DRAINING &&
      !bucket.terms.contains(2) && retry.fenced(old), "admitted a disconnected return");
  auto opened = changePartners(retry, retry, old, solo, view).wait(wait);
  check(opened.status == Takeover::OPEN && bucket.terms.at(2) == solo, "replacement stalled after second disconnect");
  tracker.observeTakeover(old, opened);
  tracker.observeTakeover(old, refused);
  check(tracker.checkRequest(SHARD).writesAllowed, "refused change consumed its replacement's number");
  for (uint64_t age : {1, 99, 100}) {
    view.links.front() = {"b", true, false, age, false, true};
    auto result = checkPartnerGrowth(retry, retry, solo, view);
    check(result.state == (age == 100 ? PartnerGrowth::DRAINING : PartnerGrowth::NO_INCREASE),
        "return did not restart its full interval");
  }
}

void maintenanceVacancy(kj::WaitScope& wait) {
  auto old = proposal(A, {"b", "c", "d"});
  old.confirmations = 3;
  auto replacement = proposal(A, {"c", "d", "e"}, &old);
  replacement.nonce[0] = 'e';
  replacement.confirmations = 3;
  Bucket bucket;
  bucket.seed(old);
  Client owner(bucket);
  PartnerView view{members, {{"b", true, true, 0}, {"e", true, false, 1, true}}, false, 100, {{}, 3}};
  check(changePartners(owner, owner, old, replacement, view).wait(wait).status == Takeover::OPEN,
      "failed maintenance replacement");
  view.links.front() = {"b", true, false, 100};
  check(planPartners(replacement, view).change == PartnerChange::KEEP && !owner.fenced(replacement),
      "maintenance return displaced a full list");
  view.members.pop_back();
  view.links.pop_back();
  auto fill = planPartners(replacement, view);
  check(fill.change == PartnerChange::READMIT && fill.partners == Strings{"b", "c", "d"},
      "maintenance return did not fill a vacancy");
  auto restored = proposal(A, fill.partners, &replacement);
  restored.nonce[0] = 'f';
  restored.confirmations = fill.confirmations;
  check(changePartners(owner, owner, replacement, restored, view).wait(wait).status == Takeover::OPEN &&
      bucket.terms.at(3) == restored, "failed to readmit after vacancy");

  auto seven = members;
  seven.push_back({"f", 6});
  seven.push_back({"g", 7});
  PartnerView stops{seven, {{"b", true, false, 1, true}, {"c", true, false, 1, true},
      {"d", true, false, 1, true}, {"f", true, true, 0}, {"g", true, true, 0}}, false, 100};
  auto plan = planPartners(proposal(A, {"e", "f", "g"}), stops);
  check(plan.change == PartnerChange::REPLACE && plan.partners == Strings{"b", "c", "e"},
      "higher-ranked additions displaced healthy E");
}

void continuousSlots(kj::WaitScope& wait) {
  auto old = proposal(A, {"b", "c", "d"});
  PartnerView view{members, {{"b", true, false, 1}, {"c", true, false, 1},
      {"e", true, false, 100}}, false, 100};
  for (bool reachable : {false, true}) {
    view.links[0].reachable = view.links[1].reachable = reachable;
    auto plan = planPartners(old, view);
    check(plan.change == PartnerChange::KEEP && plan.partners == old.partners && plan.confirmations == 2,
        "a brief flap manufactured vacancies");
  }
  auto shrink = proposal(A, {"d", "e"}, &old);
  shrink.nonce[0] = 'e';
  Bucket bucket;
  bucket.seed(old);
  Client owner(bucket);
  check(changePartners(owner, owner, old, shrink, view).wait(wait).status == Takeover::UNCHANGED &&
      !owner.stopped && !bucket.terms.contains(2), "idle flap shrank a healthy term");
  // An actual departure, unlike a link flap, can leave a vacancy even
  // in an unrelated drain. Preserve that fact while the id is silent.
  view.links[0].vacated = true;
  view.links[0].reachable = false;
  auto changed = planPartners(old, view, PartnerFence{});
  check(changed.partners == Strings{"c", "d", "e"}, "retained a vacated slot as silent");
}

void fillVacancies(kj::WaitScope& wait) {
  auto old = proposal(A, {"d", "e"});
  PartnerView view{members, {{"b", true, false, 1, true}, {"c", true, false, 1, true}}, false, 100};
  Bucket bucket;
  bucket.seed(old);
  Client client(bucket);
  auto growth = checkPartnerGrowth(client, client, old, view);
  check(growth.increase && growth.increase->partners == Strings{"b", "d", "e"} &&
      growth.increase->confirmations == 2, "newcomer displaced a healthy incumbent");
  check(choosePartners(members, "a", {}, 3) == Strings{"b", "c", "d"}, "fresh owner retained old slots");
  auto next = proposal(A, growth.increase->partners, &old);
  next.nonce[0] = 'e';
  check(changePartners(client, client, old, next, view).wait(wait).status == Takeover::OPEN &&
      bucket.terms.at(2) == next, "failed to preserve incumbents at dispatch");
  view.policy.confirmations = 3;
  auto raised = proposal(A, next.partners, &next);
  raised.nonce[0] = 'f';
  raised.confirmations = 3;
  check(changePartners(client, client, next, raised, view).wait(wait).status == Takeover::OPEN &&
      bucket.terms.at(3) == raised, "confirmation change displaced an incumbent");
}

void retainedCount(kj::WaitScope& wait) {
  auto old = proposal(A, {"b", "c", "d", "e", "f"});
  auto next = proposal(A, old.partners, &old);
  next.nonce[0] = 'e';
  next.confirmations = 4;
  auto six = members;
  six.push_back({"f", 6});
  PartnerView view{six, {}, false, 100, {5, 4}};
  Bucket bucket;
  bucket.seed(old);
  Client owner(bucket);
  owner.failUpload = true;
  auto error = kj::runCatchingExceptions([&] { changePartners(owner, owner, old, next, view).wait(wait); });
  check(error != kj::none && owner.draining(old), "missing interrupted confirmation change");

  owner.failUpload = false;
  view.policy = {};
  for (auto& id : old.partners) view.links.push_back({id, false, false, 1});
  auto retained = planPartners(old, view, owner.partnerFence(old));
  check(retained.partners == old.partners && retained.confirmations == 3, "threshold ignored retained partners");
  view.policy.confirmations = 2;
  invalid([&] { planPartners(old, view, PartnerFence{}); });
  view.policy.confirmations = 5;
  check(planPartners(old, view, PartnerFence{}).confirmations == 5, "valid retained override rejected");
  view.policy = {};
  next.confirmations = 2;
  check(changePartners(owner, owner, old, next, view).wait(wait).status == Takeover::DRAINING &&
      !bucket.terms.contains(2), "recorded two confirmations for five partners");
  next.confirmations = 3;
  check(changePartners(owner, owner, old, next, view).wait(wait).status == Takeover::OPEN &&
      bucket.terms.at(2) == next, "failed to open with retained threshold");
}

void eligibilityAtDispatch(kj::WaitScope& wait) {
  for (auto at : {"upload", "membership", "queue"}) {
    auto old = proposal(A, {"d"});
    auto stale = proposal(A, {"b", "c", "d"}, &old);
    stale.nonce[0] = 'e';
    PartnerView view{{A, B, C, D}, {{"b", true, false, 100}, {"c", true, false, 1, true}}, false, 100};
    Bucket bucket;
    bucket.seed(old);
    auto gate = kj::newPromiseAndFulfiller<void>();
    Pause first(bucket, gate, at);
    first.requeue = std::string_view(at) == "queue";
    auto growth = checkPartnerGrowth(first, first, old, view);
    check(growth.increase && growth.increase->partners == stale.partners, "initial growth");
    auto task = changePartners(first, first, old, stale, view);
    check(!task.poll(wait) && first.paused, "missing eligibility window");
    // B disconnected and reconnected. Membership and epochs are unchanged.
    view.links.front().unchangedMs = 1;
    bucket.currentView = view;
    Client second(bucket);
    check(checkPartnerGrowth(second, second, old, view).state == PartnerGrowth::DRAINING,
        "flap lost drain state");
    gate.fulfiller->fulfill();
    check(task.wait(wait).status == Takeover::INELIGIBLE && !bucket.terms.contains(2) &&
        std::ranges::count(first.trace, "term") == 0 && first.fenced(old), "dispatched an unstable return");
    auto fresh = proposal(A, {"c", "d"}, &old);
    fresh.nonce[0] = 'f';
    check(changePartners(second, second, old, fresh, view).wait(wait).status == Takeover::OPEN &&
        bucket.terms.at(2) == fresh, "could not resume with current eligibility");
    // A recorded proposal keeps its list across a later eligibility change.
    bucket.currentView->links.front().unchangedMs = 101;
    check(changePartners(second, second, old, fresh, view).wait(wait).status == Takeover::OPEN,
        "recomputed a recorded change after a flap");
  }
}

void drainIdentity(kj::WaitScope& wait) {
  {
    auto old = proposal(A, {"b"});
    auto next = proposal(A, {}, &old);
    next.nonce[0] = 'e';
    Bucket bucket;
    bucket.seed(old);
    Client client(bucket);
    PartnerView view{{A}, {}, false, 100};
    check(planPartners(old, view).change == PartnerChange::KEEP, "idle drop with no timer");
    view.writesPending = true;
    check(planPartners(old, view).change == PartnerChange::REPLACE &&
        changePartners(client, client, old, next, view).wait(wait).status == Takeover::OPEN,
        "lost the dropped partner's connection timer");
  }
  auto old = proposal(A, {"b", "c"});
  {
    struct BrokenDrain: Client {
      using Client::Client;
      void stopConfirming(const TermRecord&) override { stopped = true; }
    };
    Bucket bucket;
    bucket.seed(old);
    BrokenDrain client(bucket);
    auto next = proposal(A, {"d"}, &old);
    next.nonce[0] = 'e';
    auto error = kj::runCatchingExceptions([&] { changePartners(client, client, old, next, replacement()).wait(wait); });
    check(error != kj::none && !client.drained && bucket.terms.size() == 1, "adapter failed to fence");
  }
  for (auto changed : {"membership", "epoch", "order", "owner", "instance"}) {
    Bucket bucket;
    bucket.seed(old);
    auto gate = kj::newPromiseAndFulfiller<void>();
    Pause client(bucket, gate, "upload");
    auto next = proposal(A, {"d"}, &old);
    next.nonce[0] = 'e';
    auto task = changePartners(client, client, old, next, replacement());
    check(!task.poll(wait) && client.paused && client.fenced(old), "upload before old term fence");
    std::string_view kind = changed;
    if (kind == "membership") bucket.currentMembers = members;
    if (kind == "epoch") bucket.currentMembers = std::vector<Member>{A, {"d", 5}};
    if (kind == "order") bucket.currentMembers = std::vector{D, A};
    if (kind == "owner") bucket.owner = B;
    if (kind == "instance") bucket.instance = "new";
    gate.fulfiller->fulfill();
    auto expected = bucket.currentMembers ? Takeover::INELIGIBLE : Takeover::SUPERSEDED;
    check(task.wait(wait).status == expected && bucket.terms.size() == 1, changed);
  }
  {
    Bucket bucket;
    bucket.seed(old);
    Client client(bucket);
    auto same = proposal(A, old.partners, &old);
    same.nonce[0] = 'e';
    PartnerView keep{{A, B, C}, {}, false, 100};
    check(changePartners(client, client, old, same, keep).wait(wait).status == Takeover::UNCHANGED &&
        !client.stopped, "made a term despite KEEP");
    keep.policy.confirmations = 2;
    same.confirmations = 2;
    check(changePartners(client, client, old, same, keep).wait(wait).status == Takeover::OPEN,
        "configured confirmation change");
    auto retry = changePartners(client, client, old, same, {{A}, {}, false, 0}).wait(wait);
    check(retry.status == Takeover::OPEN && std::ranges::count(client.trace, "upload") == 1,
        "partner retry repeated the drain or recomputed policy");
  }
  {
    // A count change that would also change the list: B is dropped while
    // idle and policy asks for one confirmation. Never copy the stale list.
    auto both = proposal(A, {"b", "c"});
    both.confirmations = 2;
    auto one = proposal(A, {"c"}, &both);
    one.nonce[0] = 'e';
    Bucket bucket;
    bucket.seed(both);
    Client client(bucket);
    PartnerView idle{{A, C}, {}, false, 100};
    idle.policy.confirmations = 1;
    check(one.confirmations == 1 && planPartners(both, idle).change == PartnerChange::KEEP, "expected KEEP");
    check(changePartners(client, client, both, one, idle).wait(wait).status == Takeover::UNCHANGED &&
        !client.stopped && !client.fenced(both) && !client.draining(both) && bucket.terms.size() == 1,
        "count change copied a stale list");
  }
  for (bool changedOwner : {false, true}) {
    Bucket bucket;
    bucket.seed(old);
    auto next = proposal(A, {"d"}, &old);
    if (changedOwner) next.owner = B;
    else next.instance = "new";
    Client client(bucket);
    check(changePartners(client, client, old, next, replacement()).wait(wait).status == Takeover::SUPERSEDED &&
        !client.stopped, "drained a different owner or instance");
  }
}

struct Lane {
  std::string op, history;
  kj::Own<kj::PromiseFulfiller<void>> ready;
  bool abandoned = false;
  std::optional<kj::Promise<Takeover>> task;
};

struct Scheduled: Client, TermPartners {
  Lane& lane;
  uint64_t answered = 0, hinted = 0;
  Strings votes;

  Scheduled(Bucket& bucket, Lane& lane): Client(bucket), lane(lane) {}

  kj::Promise<void> step(std::string op) override {
    check(!lane.ready, "more than one operation in flight");
    trace.push_back(op);
    lane.op = op;
    auto pair = kj::newPromiseAndFulfiller<void>();
    lane.ready = kj::mv(pair.fulfiller);
    return kj::mv(pair.promise);
  }
  bool abandoned() const override { return lane.abandoned; }

  // These schedules have no retirement records. Races with stalled
  // and successful retirement reads are exercised by retirementRace.
  kj::Promise<bool> declaredLost(std::string) override { return false; }
  kj::Promise<void> finish(TermRecord old, TermRecord next, DatabaseSink sink, Answer answer) override {
    co_await step("answer" + std::to_string(old.number));
    check(old == bucket.terms.at(old.number) && old.number == bucket.before(next.number), "asked wrong partners");
    answered = old.number;
    votes = {old.partners.front(), old.partners.back()};
    co_await sink(SHARD, {1, next.number}, {});
    for (auto& id : votes) answer(id, true);
  }

  void verifyOpen(uint64_t n) override {
    auto prior = bucket.before(n);
    if (drained) {
      check(stopped && n == prior + 1 && bucket.terms.at(n).owner == bucket.terms.at(prior).owner,
          "drain opened a different owner's term");
      return;
    }
    if (bucket.releases.contains(prior)) return;
    check(answered == prior && hinted == n, "OPEN outran answers or sink");
    intersection(bucket.terms.at(prior), votes);
  }
};

// A has already read the absence of a release when B sees it (§6.4).
// Keep both creates in flight, then deliver the loser's conflict while
// the winner is still waiting to read back its lost reply.
void delayedReleaseRace(kj::WaitScope& wait) {
  auto old = proposal(A);
  while (old.number < 4) old = proposal(A, {}, &old);
  Member back{"a", A.nodeEpoch + 1};
  auto returning = proposal(back, {"b"}, &old);
  auto successor = proposal(B, {"a"}, &old);

  // Leave the named operation pending, or run to completion if omitted.
  auto runTo = [&](Lane& lane, std::string_view stop = {}) {
    while (!lane.task->poll(wait)) {
      check(lane.ready.get() != nullptr, "unexpected wait during delayed release");
      if (lane.op == stop) return true;
      auto ready = kj::mv(lane.ready);
      ready->fulfill();
    }
    return false;
  };
  for (bool aWins : {false, true}) {
    Bucket bucket;
    bucket.seed(old);
    bucket.currentMembers = std::vector{back, B};
    NoDeparture departures;
    ShardWaitTracker aState(A.nodeId, departures, back.nodeEpoch);
    ShardWaitTracker bState(B.nodeId, departures, B.nodeEpoch);
    aState.recoverAdmissionState().wait(wait);
    bState.recoverAdmissionState().wait(wait);
    Lane a, b;
    Scheduled holder(bucket, a), next(bucket, b);
    a.task.emplace(takeOver(holder, holder, returning, *bucket.currentMembers, {}));
    check(runTo(a, "release?4") && runTo(a, "marker") && !bucket.terms.contains(5),
        "A did not pass the negative release lookup before dispatch");
    bucket.releases.insert(4);
    b.task.emplace(takeOver(next, next, successor, *bucket.currentMembers, {}));
    check(runTo(b, "release?4") && runTo(b, "term") && runTo(a, "term") && !bucket.terms.contains(5),
        "B did not race A after seeing the release");

    auto& winner = aWins ? a : b;
    auto& loser = aWins ? b : a;
    auto& winningState = aWins ? aState : bState;
    auto& losingState = aWins ? bState : aState;
    auto& expected = aWins ? returning : successor;
    (aWins ? holder : next).loseReply = true;
    check(runTo(winner, "readBack") && bucket.terms.at(5) == expected && !bucket.starts.contains(5),
        "winner skipped read-back after losing the term 5 reply");
    runTo(loser);
    auto rejected = loser.task->wait(wait);
    losingState.observeTakeover(old, rejected);
    check(rejected.status == Takeover::SUPERSEDED && loser.op == "readBack",
        "loser continued with another proposal");
    check(runTo(winner, "open5") && !bucket.starts.contains(5) &&
        aState.checkRequest(SHARD).action == ShardRequestAction::NOT_HELD &&
        bState.checkRequest(SHARD).action == ShardRequestAction::NOT_HELD,
        "served before opening term 5");
    runTo(winner);
    auto opened = winner.task->wait(wait);
    winningState.observeTakeover(old, opened);
    check(opened.status == Takeover::OPEN && opened.candidate == 5 && opened.lastOpen == 4 &&
        bucket.starts.at(5) == Start::OPEN && bucket.terms.at(5) == expected &&
        winningState.checkRequest(SHARD).writesAllowed && !losingState.checkRequest(SHARD).writesAllowed,
        "only the winning proposal may serve after OPEN");
  }
}

struct Scenario {
  TermRecord first;
  std::vector<TermRecord> candidates;
  bool changing = false;
  bool released = false;
};

// Replay one prefix against the real coroutines. A normal move completes
// one operation. An abandonment move leaves its create in flight and
// suppresses the reply forever once that create is selected to land.
struct Race {
  const Scenario& scenario;
  kj::WaitScope& wait;
  Bucket bucket;
  std::vector<std::unique_ptr<Scheduled>> clients;
  std::vector<Lane> lanes;

  Race(const Scenario& scenario, kj::WaitScope& wait)
      : scenario(scenario), wait(wait), lanes(scenario.candidates.size()) {
    bucket.seed(scenario.first);
    if (scenario.released) bucket.releases.insert(1);
    for (size_t i = 0; i < lanes.size(); ++i) {
      auto& c = *clients.emplace_back(std::make_unique<Scheduled>(bucket, lanes[i]));
      auto& next = scenario.candidates[i];
      if (scenario.changing && i == 0) {
        PartnerView view{members, {{"d", false, true, 0}, {"e", true, false, 100}, {"c", false, true, 0}}, false, 100};
        lanes[i].task.emplace(changePartners(c, c, scenario.first, next, std::move(view)));
      } else {
        auto sink = [&c](Shard, Term target, std::vector<Database>) -> kj::Promise<void> {
          co_await c.step("sink");
          c.hinted = target.number;
        };
        // A disappears before lane 0 (or releases while listed), B
        // before lane 1, C before lane 2. No proposal chooses its view.
        const std::vector<Member> order{A, B, C, D, E, {"f", 6}, {"g", 7}};
        auto absent = scenario.released && i == 0 ? 0 : i + 1;
        auto snapshot = scenario.changing ? members : std::vector<Member>(order.begin() + absent, order.end());
        Strings ids{"a", "b", "c", "d", "e", "f", "g"};
        check(successor(ids, next.previousOwner->nodeId, snapshot) == next.owner,
            "candidate skipped a live successor");
        check(next.partners == choosePartners(snapshot, next.owner.nodeId, {}, 3),
            "observer proposed an invalid list");
        lanes[i].task.emplace(takeOver(c, c, next, std::move(snapshot), sink));
      }
      poll(i);
    }
  }

  void poll(size_t i) {
    auto& lane = lanes[i];
    if (lane.task->poll(wait)) {
      auto result = lane.task->wait(wait);
      if (scenario.changing && i != 0) {
        check(result.status != Takeover::OPEN, "observer took a live shard");
      }
      if (!scenario.changing) check(result.status != Takeover::INELIGIBLE, "candidate outside fixed order");
      check(result.status != Takeover::WAITING, "all scheduled replies delivered but still waiting");
      if (result.status == Takeover::OPEN) {
        check(bucket.starts.at(result.candidate) == Start::OPEN, "returned authority after VOID");
      }
      lane.task.reset();
    } else {
      check(lane.ready || lane.abandoned, "unexpected wait");
    }
    if (scenario.changing) {
      check(bucket.releases.empty() && bucket.terms.rbegin()->second.owner == A, "invited a successor");
    }
  }

  void advance(char move) {
    auto i = move % 3;
    auto& lane = lanes[i];
    if (move >= 3) {
      lane.abandoned = true;
      return;
    }
    // Remember both the highest term and any start observed by this
    // client. Other reads are of immutable keys or constants here.
    lane.history += lane.op + ',';
    if (lane.op == "latest") lane.history += bucket.terms.rbegin()->second.owner.nodeId +
        std::to_string(bucket.terms.rbegin()->first);
    if (lane.op.starts_with("start?")) {
      auto n = std::stoull(lane.op.substr(6));
      lane.history += !bucket.starts.contains(n) ? '-' : bucket.starts.at(n) == Start::OPEN ? 'O' : 'V';
    }
    lane.op.clear();
    auto ready = kj::mv(lane.ready);
    ready->fulfill();
    poll(i);
  }

  // Two prefixes have identical futures if the bucket, each client's
  // private history and all pending calls (including late ones) agree.
  std::string state() const {
    std::string key;
    for (auto& [n, term] : bucket.terms) {
      key += term.owner.nodeId;
      key += !bucket.starts.contains(n) ? '-' : bucket.starts.at(n) == Start::OPEN ? 'O' : 'V';
    }
    for (auto& lane : lanes) {
      key += lane.abandoned ? '!' : '|';
      key += lane.history + ':' + lane.op;
    }
    return key;
  }
};

struct Coverage {
  size_t states = 0, edges = 0, late = 0, lostOpen = 0, completed = 0;
};

void explore(kj::WaitScope& wait, Scenario scenario, Coverage& coverage) {
  std::set<std::string> seen;
  Strings todo{""};
  while (!todo.empty()) {
    auto path = std::move(todo.back());
    todo.pop_back();
    Race race(scenario, wait);
    for (char move : path) race.advance(move);
    if (!seen.insert(race.state()).second) continue;
    ++coverage.states;
    bool done = true;
    for (size_t i = 0; i < race.lanes.size(); ++i) {
      auto& lane = race.lanes[i];
      if (!lane.ready) continue;
      done = false;
      todo.push_back(path + char(i));
      ++coverage.edges;
      if (lane.abandoned) ++coverage.late;
      if (lane.op.starts_with("open") && race.bucket.starts.contains(scenario.candidates[i].number) &&
          race.bucket.starts.at(scenario.candidates[i].number) == Start::VOID) ++coverage.lostOpen;
      if (!lane.abandoned && (lane.op == "term" || lane.op.starts_with("open") || lane.op.starts_with("void"))) {
        todo.push_back(path + char(i + 3));
        ++coverage.edges;
      }
    }
    if (done) ++coverage.completed;
  }
}

void schedules(kj::WaitScope& wait) {
  auto first = proposal(A, {"b", "c", "d"});
  auto second = proposal(B, {"c", "d", "e"}, &first);
  auto third = proposal(C, {"d", "e", "f"}, &second);
  auto fourth = proposal(D, {"e", "f", "g"}, &third);
  auto other = proposal(C, {"d", "e", "f"}, &first);
  auto change = proposal(A, {"b", "e"}, &first);
  change.nonce[0] = 'f';
  Coverage coverage;
  explore(wait, {first, {second, other}}, coverage);
  explore(wait, {first, {second, third}}, coverage);
  explore(wait, {first, {second, third}, false, true}, coverage);
  explore(wait, {first, {second, third, fourth}}, coverage);
  explore(wait, {first, {change, second}, true}, coverage);
  explore(wait, {first, {change, proposal(B, {"c", "d", "e"}, &change)}, true}, coverage);
  check(coverage.late && coverage.lostOpen && coverage.completed, "missing late create or lost OPEN schedule");
  std::cout << coverage.states << " states, " << coverage.edges << " transitions, " << coverage.late
            << " late creates, " << coverage.lostOpen << " OPEN attempts after VOID, "
            << coverage.completed << " terminal states\n";
}
}  // namespace

int main() {
  try {
    kj::EventLoop loop;
    kj::WaitScope wait(loop);
    codecs();
    policy();
    acquisition(wait);
    freshAfterRefusal(wait);
    refusalDuringMembership(wait);
    membershipEpochs(wait);
    walk(wait);
    soleHolder(wait);
    releasedReturn(wait);
    releasedReturnMembership(wait);
    delayedReleaseRace(wait);
    restartedSoleHolder(wait);
    restartDuringReclamation(wait);
    paging(wait);
    changes(wait);
    numericTokens();
    plans();
    mixedNotices(wait);
    necessaryStopRetry(wait);
    membership(wait);
    freshPolicy(wait);
    droppedSolePartnerOverride(wait);
    fewerEligiblePartners(wait);
    recoveryProof(wait);
    competingPartnerFences(wait);
    noticeAcrossGrowth(wait);
    stopsDuringGrowth(wait);
    protectedReturn(wait);
    coverageBeforeFence(wait);
    locatorBeforeOpen(wait);
    concurrentClaims(wait);
    membershipAtDispatch(wait);
    retryAfterChange(wait);
    delayed(wait);
    retirementOrders(wait);
    concurrentRetirement(wait);
    retirementRace(wait);
    partialEvidence(wait);
    retiredSuccessor(wait);
    sufficient(wait);
    subsets(wait);
    growthEvents(wait);
    interruptedDrain(wait);
    returningIncumbent(wait);
    disconnectedReturn(wait);
    maintenanceVacancy(wait);
    continuousSlots(wait);
    fillVacancies(wait);
    retainedCount(wait);
    eligibilityAtDispatch(wait);
    drainIdentity(wait);
    schedules(wait);
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
}
