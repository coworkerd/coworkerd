#include "terms.h"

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
  check(!decodeRelease(release, FORMAT + 1) && !decodeRelease(replace(release, "\"b\"", "\"..\""), FORMAT),
      "invalid release");
  auto path = epochsPrefix(SHARD) + "00000000000000af";
  check(key(EpochKey{SHARD, 175, EpochKey::TERM}) == path &&
      key(EpochKey{SHARD, 175, EpochKey::START}) == path + ".start" &&
      key(EpochKey{SHARD, 175, EpochKey::RELEASED}) == path + ".released", "epoch keys");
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
  invalid([] { quorum(0); });
  invalid([] { quorum(3, 2, 3); });
  invalid([] { quorum(3, 2, 0); });
  std::vector<Connection> links{{"b", false, false, 101}, {"c", true, true, 0}};
  check(choosePartners(members, "a", links, 3) == Strings{"d", "e"}, "exclude unreachable and departing");
  check(choosePartners(members, "b", {}, 2) == Strings{"a", "c"}, "fixed order");
  Strings order{"e", "a", "c", "b", "d"};
  check(successor(order, "c", members) == B && successor(order, "d", members) == E &&
      successor(order, "a", std::vector{D, E}) == D && !successor(order, "d", std::vector{D}), "successor");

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
  term = proposal(A, {"c", "d", "e"});
  links[1].announcedStop = false;
  links[0] = {"b", true, false, 99};
  check(decide(true) == PartnerChange::KEEP, "early return");
  links[0].unchangedMs++;
  check(decide(false) == PartnerChange::READMIT, "stable return");
  auto reduced = proposal(A, {"c", "d", "e"});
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
  std::set<std::string> retired;
  bool live = true;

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
  bool failUpload = false, loseReply = false;
  explicit Client(Bucket& bucket): bucket(bucket) {}

  virtual kj::Promise<void> step(std::string op) {
    trace.push_back(op);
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
  kj::Promise<bool> createTerm(TermRecord next) override {
    co_await step("term");
    check(bucket.live && checks && std::ranges::find(trace, "marker") != trace.end(), "unguarded create");
    auto [it, created] = bucket.terms.emplace(next.number, next);
    if (abandoned()) co_await kj::Promise<void>(kj::NEVER_DONE);
    if (created && !loseReply) co_return true;
    // Read back the actual winner even if a later term has since won.
    co_await step("readBack");
    co_return encodeTerm(it->second, FORMAT) == encodeTerm(next, FORMAT);
  }
  kj::Promise<Start> createStart(Shard shard, uint64_t n, Start start) override {
    co_await step((start == Start::OPEN ? "open" : "void") + std::to_string(n));
    check(bucket.live && checks >= 2 && shard == SHARD && bucket.terms.contains(n), "unguarded start");
    auto [it, created] = bucket.starts.emplace(n, start);
    if (created && start == Start::OPEN) verifyOpen(n);
    if (abandoned()) co_await kj::Promise<void>(kj::NEVER_DONE);
    co_return it->second;
  }
  kj::Promise<bool> released(Shard, uint64_t n) override {
    co_await step("release?" + std::to_string(n));
    co_return bucket.releases.contains(n);
  }
  kj::Promise<bool> declaredLost(std::string id) override {
    co_await step("retired?" + id);
    co_return bucket.retired.contains(id);
  }
  void stopConfirming(const TermRecord&) override {
    trace.push_back("stop");
    stopped = true;
  }
  kj::Promise<void> uploadAll(TermRecord) override {
    check(stopped, "upload before stopping confirmations");
    co_await step("upload");
    KJ_REQUIRE(!failUpload, "upload failed");
    drained = true;
  }
};

struct Replies: TermPartners {
  Strings ids;
  std::vector<uint64_t> asked;

  kj::Promise<Strings> finish(TermRecord old, TermRecord, DatabaseSink) override {
    asked.push_back(old.number);
    co_return ids;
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
  check(takeOver(client, replies, old, members, {}).wait(wait).status == Takeover::OPEN &&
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
  check(resumed.status == Takeover::OPEN && resumed.received == 2 && resumed.waitingFor.empty(),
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

void walk(kj::WaitScope& wait) {
  auto one = proposal(A, {"b", "c"});
  auto two = proposal(B, {"a"}, &one);
  auto three = proposal(C, {}, &two);
  auto four = proposal(D, {}, &three);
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

struct Pages: PagedTermPartners {
  unsigned requests = 0;
  bool partial = false, wrong = false;
  kj::Promise<std::optional<PartnerPage>> finishPage(
      std::string id, Shard shard, Term previous, Term next, std::string cursor) override {
    check(id == "b" && shard == SHARD && previous == Term{1, 1} && next == Term{1, 2}, "addressed wrong partner");
    ++requests;
    if (partial && cursor == "next") co_return std::nullopt;
    check(cursor.empty() || cursor == "next", "wrong continuation");
    auto object = Object{shard.namespaceId, std::string(64, cursor.empty() ? 'b' : 'c')};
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
    auto sink = [&](Shard shard, Term target, std::vector<Database> page) -> kj::Promise<void> {
      check(shard == SHARD && target == Term{1, 2} && page.size() == 2 &&
          page.front().object.objectId == std::string(64, delivered == 0 ? 'b' : 'c'), "wrong hint page");
      ++delivered;
      if (delivered == 1) co_await barrier.promise;
    };
    auto pending = takeOver(client, pages, next, {B}, sink);
    check(!pending.poll(wait) && pages.requests == 1 && delivered == 1 &&
        !bucket.starts.contains(2), "next page or OPEN before the sink");
    bucket.live = !deleted;
    barrier.fulfiller->fulfill();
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
  auto failed = [](Shard, Term, std::vector<Database>) -> kj::Promise<void> {
    return KJ_EXCEPTION(FAILED, "hint failure");
  };
  auto error = kj::runCatchingExceptions([&] { takeOver(client, pages, next, {B}, failed).wait(wait); });
  check(error != kj::none && !bucket.starts.contains(2), "opened after failed hint");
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
    auto result = changePartners(client, client, old, next).wait(wait);
    if (!deletion) {
      check(result.status == Takeover::OPEN && bucket.starts.at(2) == Start::OPEN &&
          bucket.releases.empty(), "partner change");
      check(client.trace == Strings{"stop", "upload", "latest", "release?1", "marker", "active",
          "term", "active", "open2", "latest"}, "drain order");
    } else {
      check(result.status == Takeover::NAMESPACE_GONE && !bucket.starts.contains(2) &&
          bucket.terms.size() == deletion, "deleted during partner change");
    }
  }
  Bucket bucket;
  bucket.seed(old);
  Client client(bucket);
  client.failUpload = true;
  auto error = kj::runCatchingExceptions([&] { changePartners(client, client, old, next).wait(wait); });
  check(error != kj::none && bucket.terms.size() == 1, "changed partners with pending upload");
  client.failUpload = false;
  bucket.seed(proposal(C, {}, &old), std::nullopt);
  check(changePartners(client, client, old, next).wait(wait).status == Takeover::SUPERSEDED &&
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

  kj::Promise<Strings> finish(TermRecord old, TermRecord next, DatabaseSink sink) override {
    co_await step("answer" + std::to_string(old.number));
    check(old == bucket.terms.at(old.number) && old.number == bucket.before(next.number), "asked wrong partners");
    answered = old.number;
    votes = {old.partners.front(), old.partners.back()};
    co_await sink(SHARD, {1, next.number}, {});
    co_return votes;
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
        lanes[i].task.emplace(changePartners(c, c, scenario.first, next));
      } else {
        auto sink = [&c](Shard, Term target, std::vector<Database>) -> kj::Promise<void> {
          co_await c.step("sink");
          c.hinted = target.number;
        };
        lanes[i].task.emplace(takeOver(c, c, next,
            scenario.changing ? members : std::vector{next.owner}, sink));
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
    // Remember what the client saw. All other reads except latest are
    // of immutable, already decided keys or constants in this scenario.
    lane.history += lane.op + ',';
    if (lane.op == "latest") lane.history += bucket.terms.rbegin()->second.owner.nodeId +
        std::to_string(bucket.terms.rbegin()->first);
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
  auto third = proposal(C, {"b", "d", "e"}, &second);
  auto fourth = proposal(D, {"b", "c", "e"}, &third);
  auto other = proposal(C, {"b", "d", "e"}, &first);
  auto change = proposal(A, {"b", "c", "e"}, &first);
  change.nonce[0] = 'f';
  Coverage coverage;
  explore(wait, {first, {second, other}}, coverage);
  explore(wait, {first, {second, third}}, coverage);
  explore(wait, {first, {second, third}, false, true}, coverage);
  explore(wait, {first, {second, third, fourth}}, coverage);
  explore(wait, {first, {change, other}, true}, coverage);
  explore(wait, {first, {change, proposal(C, {}, &change)}, true}, coverage);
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
    walk(wait);
    soleHolder(wait);
    paging(wait);
    changes(wait);
    schedules(wait);
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
}
