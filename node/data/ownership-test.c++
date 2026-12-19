#include "bucket-terms.h"

#include <map>
#include <stdexcept>

namespace {
using namespace coworkerd;
using namespace coworkerd::data;
using coworkerd::data::Member;

const Shard shard{std::string(64, 'a'), 3}, other{std::string(64, 'b'), 3};
const Member self{"local", 19};
const std::vector<Member> original{self, {"peer", 26}};

using Creation = TermStore::Creation;

void expect(bool ok, const char* reason) {
  if (!ok) throw std::runtime_error(reason);
}
template <typename T>
void rejected(kj::Promise<T> promise, kj::WaitScope& wait) {
  try {
    promise.wait(wait);
  } catch (const kj::Exception&) {
    return;
  }
  throw std::runtime_error("accepted uncertain or inconsistent evidence");
}

TermRecord proposal() {
  return {shard, 9, self, "instance", std::string(32, 'e'), {"peer"}, 1};
}

struct Store {
  enum Mode { NORMAL, LOST, IN_FLIGHT, FAILED } mode = NORMAL;
  std::map<std::string, std::string> bucket;
  std::vector<std::pair<std::string, std::string>> attempts;
  unsigned writes = 0, membershipReads = 0, lists = 0, locators = 0;
  RetirementView retirements;
  std::vector<Member> current = original;
  EndDispatch dispatch;
  std::optional<TermRecord> pending;
  bool active = true;
  std::function<kj::Promise<void>()> onWrite = [] { return kj::READY_NOW; };
  std::function<kj::Promise<bool>(std::string)> retired =
      [](std::string) -> kj::Promise<bool> { return false; };
  kj::Promise<ObjectResponse> get(std::string path) {
    if (!bucket.contains(path)) return ObjectResponse{404, "<Error><Code>NoSuchKey</Code></Error>"};
    return ObjectResponse{200, bucket.at(path)};
  }
  kj::Promise<CreateResult> createOnce(std::string path, std::string bytes) {
    ++writes;
    attempts.emplace_back(path, bytes);
    co_await onWrite();
    if (mode == IN_FLIGHT) co_return CreateResult{false, 409};
    if (mode == FAILED) failStorage("request failed before write");
    auto created = bucket.emplace(std::move(path), std::move(bytes)).second;
    if (mode == LOST) {
      auto error = KJ_EXCEPTION(DISCONNECTED, "lost reply");
      markWriteOutcomeUnknown(error);
      kj::throwFatalException(kj::mv(error));
    }
    co_return CreateResult{created, created ? 200u : 412u};
  }
  kj::Promise<ObjectListingPage> listPage(std::string prefix, uint32_t, std::string cursor,
      std::string delimiter = {}, std::string after = {}) {
    ++lists;
    KJ_REQUIRE(cursor.empty() && delimiter.empty() && prefix == termsPrefix(shard));
    ObjectListingPage page;
    for (const auto& [path, bytes]: bucket) {
      if (path.starts_with(prefix) && path > after) page.objects.push_back({path, 10, "validator"});
    }
    return page;
  }
  bool present = false;
  unsigned presenceReads = 0;
  unsigned syncs = 0;
  std::optional<TermRecord> receipt;
  std::optional<TermTip> observed;
  auto terms(TermCodecs codec, Member owner = self) {
    TermChecks hooks;
    hooks.live = [] { return true; };
    hooks.marker = [] { return kj::READY_NOW; };
    hooks.active = [this]() -> kj::Promise<bool> { return active; };
    hooks.retired = [this](std::string id) { return retired(std::move(id)); };
    hooks.members = [this]() -> kj::Promise<std::vector<Member>> { ++membershipReads; return current; };
    hooks.fenced = [](const TermRecord&) { return false; };
    hooks.confirmLocator = [this](AlarmLocator locator) -> kj::Promise<AlarmLocator> {
      ++locators;
      return locator;
    };
    hooks.grant = [](TermChecks::Attempt write) { return write(); };
    hooks.retirements = retirements;
    hooks.sending = [this](const TermRecord& term, bool sent) {
      if (sent) pending = term;
      else pending.reset();
    };
    hooks.dispatched = [this](const TermRecord& term) { return pending == term; };
    hooks.ending = &dispatch;
    hooks.receipt = [this](const TermRecord& term, bool install) -> kj::Promise<void> {
      ++syncs;
      KJ_REQUIRE((install ? !receipt : receipt == term));
      if (install) receipt = term;
      else receipt.reset();
      return kj::READY_NOW;
    };
    hooks.present = [this](std::string) -> kj::Promise<bool> { ++presenceReads; return present; };
    hooks.observed = [this](const TermTip& tip) { observed = tip; };
    return BucketTerms<Store, TermCodecs>(*this, codec, shard, owner, std::move(hooks));
  }
};

void endMarks(kj::WaitScope& wait) {
  auto old = proposal();
  old.number = 1;
  const auto first = key(TermKey{shard, 1, TermKey::TERM});
  const auto end = key(TermKey{shard, 1, TermKey::END});
  const Member other{"other", 1};
  TermCodecs codec{2};
  Store store;
  auto terms = store.terms(codec, other);
  store.bucket[first] = codec.encodeTerm(old);
  EndDispatch dispatch;
  store.present = true;
  rejected(terms.endTerm(old, EndMark::TAKEN, dispatch, false), wait);
  expect(!store.writes && !dispatch.pending, "displaced a present owner");
  store.present = false;
  store.mode = Store::IN_FLIGHT;
  rejected(terms.endTerm(old, EndMark::TAKEN, dispatch, false), wait);
  expect(store.writes == 1 && dispatch.pending && store.presenceReads == 2, "missing unresolved end");
  auto retry = store.terms(codec, {"other", 2});
  store.present = true;
  store.mode = Store::LOST;
  auto tip = retry.endTerm(old, EndMark::TAKEN, dispatch, false).wait(wait);
  expect(!tip.damaged && tip.end == EndMark{shard, 1, other, EndMark::TAKEN} &&
      store.attempts[0] == store.attempts[1] && !dispatch.pending &&
      store.presenceReads == 2, "changed the first end attempt or repeated E2");

  store.bucket.erase(end);
  store.mode = Store::NORMAL;
  auto owner = store.terms(codec);
  rejected(owner.endTerm(old, EndMark::CONTINUED, dispatch, false), wait);
  EndMark rival{shard, 1, other, EndMark::TAKEN};
  store.onWrite = [&] {
    store.bucket.emplace(end, codec.encodeEnd(rival));
    return kj::READY_NOW;
  };
  tip = owner.endTerm(old, EndMark::CONTINUED, dispatch, true).wait(wait);
  expect(tip.end == rival && !tip.damaged && !dispatch.pending, "ignored competing end");
  store.bucket[end] = "broken";
  expect(owner.ended(shard, 1).wait(wait) && owner.tip(shard).wait(wait).damaged &&
      store.observed->damaged, "malformed end did not fence and damage");
  store.bucket.erase(end);
  store.bucket[key(TermKey{shard, 2, TermKey::TERM})] = "bad";
  expect(owner.tip(shard).wait(wait).damaged, "missed a gap");
  store.bucket.clear();
  old.partners.clear();
  old.confirmations = 0;
  store.bucket[first] = codec.encodeTerm(old);
  store.onWrite = [] { return kj::READY_NOW; };
  store.present = false;
  rejected(terms.endTerm(old, EndMark::TAKEN, dispatch, false), wait);
  expect(!store.bucket.contains(end) && !dispatch.pending, "ended a missing sole holder");
  store.bucket[end] = codec.encodeEnd(rival);
  store.observed.reset();
  store.retired = [](std::string) -> kj::Promise<bool> { failStorage("retirement unavailable"); };
  rejected(terms.tip(shard), wait);
  expect(!store.observed, "diagnosed an inconclusive read");
  store.retired = [](std::string) -> kj::Promise<bool> { return false; };
  expect(terms.tip(shard).wait(wait).damaged, "accepted sole holder taken without retirement");
  store.retired = [&](std::string id) -> kj::Promise<bool> { return id == self.nodeId; };
  expect(!terms.tip(shard).wait(wait).damaged && !store.observed->damaged, "retirement not observed");
  store.bucket.erase(end);
  expect(terms.endTerm(old, EndMark::TAKEN, dispatch, false).wait(wait).end == rival, "retired owner");
}

void dispatchTerms(kj::WaitScope& wait) {
  TermCodecs codec{2};
  auto first = proposal();
  first.number = 1;
  first.partners.clear();
  first.confirmations = 0;
  const auto name = key(TermKey{shard, 1, TermKey::TERM});
  const std::vector<Member> snapshot{self};
  Store store;
  auto terms = store.terms(codec);
  expect(terms.propose(first, snapshot).wait(wait) == Creation::STALE_MEMBERSHIP &&
      !store.receipt && !store.writes && store.syncs == 2, "stale first proposal retained a receipt");
  store.current = snapshot;
  expect(terms.propose(first, snapshot, [] { return false; }).wait(wait) == Creation::STALE_PARTNERS &&
      !store.receipt && !store.writes && store.syncs == 4, "lost handover dispatched a create");
  store.onWrite = [&] {
    expect(store.receipt == first, "PUT before local receipt");
    return kj::READY_NOW;
  };
  store.mode = Store::IN_FLIGHT;
  rejected(terms.propose(first, snapshot), wait);
  expect(store.receipt == first && store.syncs == 5 && store.writes == 1, "forgot an unresolved proposal");
  store.current.clear();
  store.mode = Store::LOST;
  auto restarted = store.terms(codec, {self.nodeId, self.nodeEpoch + 1});
  auto reads = store.membershipReads;
  expect(restarted.propose(first, {}).wait(wait) == Creation::MATCH &&
      store.attempts[0] == store.attempts[1] && store.receipt == first &&
      store.membershipReads == reads && store.syncs == 5, "rewrote sole-holder replay");
  expect(restarted.propose(first, {}).wait(wait) == Creation::MATCH && store.writes == 2, "recreated winner");
  store.bucket[name].append(" ");
  expect(restarted.propose(first, {}).wait(wait) == Creation::CONFLICT &&
      !store.receipt && store.syncs == 6 && store.writes == 2, "accepted different bytes");
  store.bucket.clear();
  store.mode = Store::NORMAL;
  store.current = snapshot;
  expect(terms.propose(first, snapshot).wait(wait) == Creation::MATCH, "first creation failed");
  store.bucket[key(TermKey{shard, 1, TermKey::END})] =
      codec.encodeEnd({shard, 1, self, EndMark::CONTINUED});
  expect(restarted.propose(first, {}).wait(wait) == Creation::CONFLICT &&
      !store.receipt && store.writes == 3, "kept receipt after reading later key");

  store.onWrite = [] { return kj::READY_NOW; };
  store.current = original;
  auto next = proposal();
  next.number = 2;
  store.mode = Store::IN_FLIGHT;
  rejected(terms.propose(next, original), wait);
  store.current.clear();
  store.mode = Store::LOST;
  rejected(restarted.propose(next, {}), wait);
  expect(terms.propose(next, {}).wait(wait) == Creation::MATCH && !store.receipt &&
      store.attempts[3] == store.attempts[4], "changed protected replay after membership loss");
}


// Exercise the full store and takeover loop. Block the answer and then
// the final hint, inspecting the flat key space at both boundaries.
void handover(kj::WaitScope& wait) {
  Store store;
  auto old = proposal();
  old.number = 1;
  auto owner = store.terms({2});
  auto peer = original.back();
  const auto first = key(TermKey{shard, 1, TermKey::TERM});
  const auto end = key(TermKey{shard, 1, TermKey::END});
  const auto second = key(TermKey{shard, 2, TermKey::TERM});
  struct Partners final: TermPartners {
    unsigned calls = 0;
    kj::Promise<void> finish(TermRecord old, TermRecord next, DatabaseSink sink, Answer answer) override {
      ++calls;
      co_await sink(old.shard, {WRITE_GENERATION, next.number}, {});
      answer(old.partners.front(), true);
    }
  } round;
  auto result = takeOver(owner, round, old, original, {}).wait(wait);
  expect(result.status == Takeover::OPEN && store.locators == 1 && store.bucket.size() == 1 &&
      store.bucket.at(first) == encodeTerm(old, 2), "first term failed");
  store.pending.reset();
  store.current = {peer};
  TermRecord next{shard, 2, peer, "peer-instance", std::string(32, 'a'), {}, 0};
  auto successor = store.terms({2}, peer);
  auto gate = kj::newPromiseAndFulfiller<void>();
  auto acquiring = takeOver(successor, round, next, store.current,
      [&](Shard scope, Term term, std::vector<Database>) {
    expect(scope == shard && term.number == 2 && store.bucket.contains(end) &&
        !store.receipt && !store.bucket.contains(second), "premature successor");
    return kj::mv(gate.promise);
  });
  expect(!acquiring.poll(wait) && round.calls == 1 && store.writes == 2, "did not wait for finish");
  gate.fulfiller->fulfill();
  result = acquiring.wait(wait);
  expect(result.status == Takeover::OPEN && store.bucket.at(second) == encodeTerm(next, 2) &&
      store.receipt == next && store.locators == 2 && store.writes == 3, "takeover did not publish");
  store.pending.reset();
  store.current = {self};
  auto third = old;
  third.number = 3;
  third.partners.clear();
  third.confirmations = 0;
  result = takeOver(owner, round, third, store.current, {}).wait(wait);
  expect(result.status == Takeover::WAITING && result.waitingFor == std::vector{peer.nodeId} &&
      store.writes == 3 && round.calls == 1 && store.receipt == next, "sole holder wait left a trace");
}

// One request can be delayed while a replacement registration finishes
// the same handover. Its late reply must leave a newer dispatch intact.
void interruptedEnds(kj::WaitScope& wait) {
  Store store;
  auto old = proposal();
  old.number = 1;
  auto next = old;
  next.number = 2;
  auto owner = store.terms({2});
  store.bucket[key(TermKey{shard, 1, TermKey::TERM})] = encodeTerm(old, 2);
  auto gate = kj::newPromiseAndFulfiller<void>();
  store.onWrite = [&]() -> kj::Promise<void> {
    if (store.writes == 1) co_await gate.promise;
  };
  auto slow = owner.end(old, EndMark::CONTINUED, true);
  expect(!slow.poll(wait) && store.dispatch.pending.has_value(), "missing first end dispatch");
  auto retry = store.terms({2});
  auto won = retry.end(old, EndMark::RELEASED, true).wait(wait);
  expect(won.end && won.end->kind == EndMark::CONTINUED &&
      store.attempts[0] == store.attempts[1], "changed end intent while pending");
  store.bucket[key(TermKey{shard, 2, TermKey::TERM})] = encodeTerm(next, 2);
  store.mode = Store::IN_FLIGHT;
  rejected(retry.end(next, EndMark::RELEASED, true), wait);
  auto pending = store.dispatch.pending;
  expect(pending.has_value(), "lost second end");
  gate.fulfiller->fulfill();
  expect(slow.wait(wait).term == next && store.dispatch.pending == pending, "late reply erased newer end");
  store.mode = Store::NORMAL;
  expect(retry.end(next, EndMark::CONTINUED, true).wait(wait).end ==
      EndMark{shard, 2, self, EndMark::RELEASED}, "replaced a pending release");
}

void returns(kj::WaitScope& wait) {
  for (bool solo: {false, true}) {
    Store store;
    auto old = proposal();
    old.number = 1;
    if (solo) {
      old.partners.clear();
      old.confirmations = 0;
    }
    auto back = self;
    ++back.nodeEpoch;
    store.current = {back};
    auto terms = store.terms({2}, back);
    auto first = key(TermKey{shard, 1, TermKey::TERM});
    auto last = key(TermKey{shard, 1, TermKey::END});
    store.bucket[first] = encodeTerm(old, 2);
    TermRecord next{shard, 2, back, "new-instance", std::string(32, 'c'), {}, 0};
    struct Finish final: TermPartners {
      unsigned calls = 0;
      kj::Promise<void> finish(TermRecord old, TermRecord, DatabaseSink, Answer answer) override {
        ++calls;
        answer(old.partners.at(0), true);
        return kj::READY_NOW;
      }
    } finish;
    if (solo) {
      auto refused = takeOver(terms, finish, next, store.current, {}).wait(wait);
      expect(refused.status == Takeover::WAITING && !store.writes && !store.receipt,
          "sole holder continued without positive local proof");
    }
    auto acquired = takeOver(terms, finish, next, store.current, {}, solo ? std::optional<uint64_t>(1) : std::nullopt)
        .wait(wait);
    expect(acquired.status == Takeover::OPEN && finish.calls == !solo && store.receipt == next &&
        decodeEnd(store.bucket.at(last), 2) == EndMark{shard, 1, back, solo ? EndMark::CONTINUED : EndMark::TAKEN},
        "return used the wrong handover proof");
    auto beyond = next;
    beyond.number = uint64_t{UINT32_MAX} + 1;
    expect(takeOver(terms, finish, beyond, store.current, {}).wait(wait).status == Takeover::INELIGIBLE &&
        store.writes == 2, "exhausted term was dispatched");
  }
}

}  // namespace

int main() {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  endMarks(wait);
  dispatchTerms(wait);
  handover(wait);
  interruptedEnds(wait);
  returns(wait);
}
