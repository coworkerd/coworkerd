// Orders from #914 that need the boundary between dispatch and acceptance.
// Exercise the real term store. The bucket owns just bytes, sorted names and
// conditional writes. Keys and the expected chain are independent of its parser.
#include "bucket-terms.h"

#include "departure-store.h"
#include "../../common/state/namespaces.h"

#include <kj/debug.h>
#include <algorithm>
#include <map>
#include <set>

namespace {
using namespace coworkerd;
using namespace coworkerd::data;

const Shard shard{std::string(64, 'a'), 17};
const std::string prefix = "do/" + shard.namespaceId + "/shards/17/terms/";
const std::string one = prefix + "00000001", end = one + ".end", two = prefix + "00000002";
const Member a{"a", 7}, b{"b", 8}, c{"c", 9};
const TermRecord first{shard, 1, a, "instance-a", std::string(32, 'a'), {"b", "c"}, 1};
const TermRecord next{shard, 2, b, "instance-b", std::string(32, 'b'), {}, 0};

struct Bucket {
  std::map<std::string, std::string> data;
  std::vector<std::pair<std::string, std::string>> puts;
  std::vector<std::string> gets;
  std::function<kj::Promise<void>()> pause, beforeList;
  bool drop = false, lose = false;

  kj::Promise<ObjectListingPage> listPage(std::string dir, uint32_t, std::string token,
      std::string delimiter, std::string after) {
    KJ_REQUIRE(dir == prefix && delimiter.empty() && token.empty());
    auto hook = std::exchange(beforeList, {});
    if (hook) co_await hook();
    ObjectListingPage page;
    for (const auto& [name, bytes]: data) {
      if (name > after) page.objects.push_back({name, 1000, name, bytes.size()});
    }
    co_return page;
  }
  kj::Promise<ObjectResponse> get(std::string name) {
    gets.push_back(name);
    auto it = data.find(name);
    if (it == data.end()) co_return ObjectResponse{404, "<Error><Code>NoSuchKey</Code></Error>", 0, 0, {}};
    co_return ObjectResponse{200, it->second, 2000, 1000, name};
  }
  kj::Promise<CreateResult> createOnce(std::string name, std::string bytes) {
    puts.emplace_back(name, bytes);
    auto wait = std::exchange(pause, {});
    bool absent = std::exchange(drop, false);
    bool lost = std::exchange(lose, false);
    if (wait) co_await wait();
    bool created = !absent && data.emplace(name, bytes).second;
    if (absent || lost) {
      auto error = KJ_EXCEPTION(DISCONNECTED, "fixture lost the reply");
      markWriteOutcomeUnknown(error);
      kj::throwRecoverableException(kj::mv(error));
    }
    co_return CreateResult{created, created ? 200u : 412u};
  }
  void chain(std::initializer_list<std::string> names) const {
    KJ_REQUIRE(data.size() == names.size(), "I1: wrong chain length");
    auto it = data.begin();
    for (const auto& name: names) {
      KJ_REQUIRE(it->first == name, "I1: unexpected ownership key", it->first.c_str(), name.c_str());
      ++it;
    }
  }
};

using Store = BucketTerms<Bucket, TermCodecs>;
using Status = TermStore::Creation;
struct Site final: state::NamespaceReader {
  Bucket& bucket;
  std::vector<Member> members;
  std::set<std::string> retired;
  bool active = true, leased = true, deleteAtGrant = false;
  std::optional<TermRecord> sent;
  unsigned markReads = 0;
  kj::Promise<std::optional<state::NamespaceRegistration>> registration(std::string id) override {
    KJ_REQUIRE(id == shard.namespaceId);
    return std::optional{state::NamespaceRegistration{id, "blue", state::NamespaceRegistration::CLASS, 1024, 1}};
  }
  kj::Promise<bool> deleted(std::string id) override {
    KJ_REQUIRE(id == shard.namespaceId);
    ++markReads;
    return !active;
  }
  EndDispatch ending;
  std::optional<TermRecord> receipt;
  explicit Site(Bucket& bucket, std::vector<Member> members = {a, b, c}):
      bucket(bucket), members(std::move(members)) {}

  Store store(Member local) {
    TermChecks checks;
    checks.live = [this] { return leased; };
    checks.marker = []() -> kj::Promise<void> { return kj::READY_NOW; };
    checks.active = [this]() -> kj::Promise<bool> { return active; };
    checks.retired = [this](std::string id) -> kj::Promise<bool> { return retired.contains(id); };
    checks.members = [this]() -> kj::Promise<std::vector<Member>> { return members; };
    checks.fenced = [](const TermRecord&) { return false; };
    checks.confirmLocator = [](AlarmLocator l) -> kj::Promise<AlarmLocator> { return l; };
    checks.grant = [this](TermChecks::Attempt run) -> kj::Promise<bool> {
      if (deleteAtGrant) {
        deleteAtGrant = false;
        active = false;
      }
      co_return co_await state::createNamespaceTerm(*this, shard.namespaceId, "blue", std::move(run));
    };
    checks.dispatched = [this](const TermRecord& record) { return sent == record; };
    checks.sending = [this](const TermRecord& record, bool value) {
      if (value) {
        KJ_REQUIRE(!sent || sent == record, "concurrent term create");
        sent = record;
      } else if (sent == record) sent.reset();
    };
    checks.ending = &ending;
    checks.present = [this](std::string id) -> kj::Promise<bool> {
      for (const auto& member: members) if (member.nodeId == id) return true;
      return false;
    };
    checks.receipt = [this](const TermRecord& proposal, bool install) -> kj::Promise<void> {
      if (install) receipt = proposal;
      else receipt.reset();
      return kj::READY_NOW;
    };
    return Store(bucket, TermCodecs{2}, shard, local, kj::mv(checks));
  }
};

template <typename F>
void mustFail(F run) {
  KJ_REQUIRE(kj::runCatchingExceptions(run) != nullptr, "expected operation to be refused");
}

void termReplies(kj::WaitScope& wait) {
  for (bool landed: {true, false}) {
    Bucket bucket;
    Site home(bucket);
    auto store = home.store(a);
    bucket.lose = landed;
    bucket.drop = !landed;
    auto write = [&] { return store.createTerm(first, home.members, {}).wait(wait); };
    if (!landed) {
      mustFail(write);
      bucket.chain({});
      KJ_REQUIRE(home.sent.has_value() && !bucket.gets.empty() && bucket.gets.back() == one, "T4: dropped create not resolved by read");
    }
    if (!landed) {
      auto changed = first;
      changed.nonce.assign(32, 'f');
      mustFail([&] { store.createTerm(changed, std::nullopt, {}).wait(wait); });
      KJ_REQUIRE(bucket.puts.size() == 1 && home.sent == first, "T4: different replay escaped");
      home.members.push_back({"d", 12});
      KJ_REQUIRE(store.createTerm(first, std::nullopt, {}).wait(wait) == Status::MATCH);
    } else {
      KJ_REQUIRE(write() == Status::MATCH, "T4: lost own term");
    }
    bucket.chain({one});
    KJ_REQUIRE(bucket.puts.size() == (landed ? 1 : 2) && bucket.puts.front() == bucket.puts.back() &&
        bucket.data.at(one) == bucket.puts.front().second, "T4: proposal changed");
    KJ_REQUIRE(!bucket.gets.empty() && bucket.gets.back() == one, "T4: no read-back");
  }
  // A dispatch from a partnered epoch remains in flight after a new
  // incarnation starts its own fresh proposal. Let the old request win.
  Bucket bucket;
  Site old(bucket), fresh(bucket, {{"a", 8}, b, c});
  auto original = old.store(a);
  auto replacement = first;
  replacement.owner.nodeEpoch = 8;
  replacement.instance = "new-a";
  replacement.nonce.assign(32, 'd');
  auto current = fresh.store(replacement.owner);
  auto gate = kj::newPromiseAndFulfiller<void>();
  bucket.pause = [&] { return kj::mv(gate.promise); };
  auto late = original.createTerm(first, old.members, {}).eagerlyEvaluate(nullptr);
  KJ_REQUIRE(!late.poll(wait) && bucket.puts.size() == 1);
  bucket.lose = true;
  bucket.pause = [&]() -> kj::Promise<void> {
    gate.fulfiller->fulfill();
    KJ_REQUIRE(co_await late == Status::MATCH, "T4: older dispatch did not land");
  };
  auto status = current.createTerm(replacement, fresh.members, {}).wait(wait);
  KJ_REQUIRE(status == Status::CONFLICT, "T4: two winners");
  KJ_REQUIRE(bucket.puts.size() == 2 && bucket.puts.front() != bucket.puts.back() &&
      bucket.data.at(one) == bucket.puts.front().second, "T4: fresh epoch did not lose to old bytes");
  KJ_REQUIRE(current.tip(shard).wait(wait).term == first, "S3: wrong incumbent");
  auto resumed = current.end(first, EndMark::TAKEN, false).wait(wait);
  KJ_REQUIRE(resumed.end.has_value() && resumed.end->writer == replacement.owner &&
      resumed.end->kind == EndMark::TAKEN, "S3: old partnered term not taken");
  bucket.chain({one, end});
}

void endReplies(kj::WaitScope& wait) {
  for (bool landed: {true, false}) {
    Bucket bucket;
    bucket.data.emplace(one, encodeTerm(first, 2));
    Site peer(bucket, {b, c});
    auto writer = peer.store(b);
    bucket.lose = landed;
    bucket.drop = !landed;
    auto write = [&] { return writer.end(first, EndMark::TAKEN, false).wait(wait); };
    if (!landed) {
      mustFail(write);
      KJ_REQUIRE(peer.ending.pending.has_value(), "E5: discarded unknown create");
      peer.members.push_back(a); // E2 protected again. E5 still binds the original request.
    }
    auto tip = write();
    KJ_REQUIRE(tip.end.has_value() && tip.end->writer == b && tip.end->kind == EndMark::TAKEN &&
        !peer.ending.pending && bucket.puts.front() == bucket.puts.back() &&
        bucket.puts.size() == (landed ? 1 : 2), "E5: changed or forgot end");
    bucket.chain({one, end});
  }
}

// The continued writer has already published under E1. Even so, if the
// competing taken mark wins, that fact alone cannot replace a T1(b) answer.
struct LastAnswer final: TermPartners {
  kj::Promise<void>& gate;
  explicit LastAnswer(kj::Promise<void>& gate): gate(gate) {}
  bool asked = false;

  kj::Promise<void> finish(TermRecord old, TermRecord proposed, DatabaseSink, Answer answer) override {
    KJ_REQUIRE(old == first && proposed.number == 2 && proposed.owner == b);
    asked = true;
    answer(c.nodeId, true);
    co_await gate;
    answer(b.nodeId, true);
  }
};

void race(kj::WaitScope& wait) {
  for (bool ownerFirst: {true, false}) {
    Bucket bucket;
    bucket.data.emplace(one, encodeTerm(first, 2));
    Site home(bucket), peer(bucket, {b, c});
    auto owner = home.store(a);
    auto successor = peer.store(b);
    KJ_REQUIRE(owner.confirm(first).wait(wait), "E1: no initial confirmation authority");
    auto gate = kj::newPromiseAndFulfiller<void>();
    bucket.pause = [&] { return kj::mv(gate.promise); };
    bucket.lose = true;
    auto continued = [&] { return owner.end(first, EndMark::CONTINUED, true); };
    auto taken = [&] { return successor.end(first, EndMark::TAKEN, false); };
    auto delayed = (ownerFirst ? taken() : continued()).eagerlyEvaluate(nullptr);
    KJ_REQUIRE(!delayed.poll(wait) && bucket.puts.size() == 1);
    auto winner = (ownerFirst ? continued() : taken()).wait(wait);
    gate.fulfiller->fulfill();
    auto loser = delayed.wait(wait);
    KJ_REQUIRE(winner.end.has_value() && winner.end == loser.end && winner.end->kind ==
        (ownerFirst ? EndMark::CONTINUED : EndMark::TAKEN), "E1/E2/E5: lost reply changed winner");
    KJ_REQUIRE(bucket.puts.size() == 2 && bucket.data.at(end) == bucket.puts.back().second &&
        bucket.puts.front().second != bucket.puts.back().second, "E1/E2: expected one immutable end");
    KJ_REQUIRE(!owner.confirm(first).wait(wait), "E5: confirmed after end");
    bucket.chain({one, end});

    auto last = kj::newPromiseAndFulfiller<void>();
    LastAnswer partners(last.promise);
    auto proposal = next;
    proposal.partners = {c.nodeId};
    proposal.confirmations = 1;
    auto acquire = takeOver(successor, partners, proposal, peer.members,
        [](Shard, Term, std::vector<Database>) -> kj::Promise<void> { return kj::READY_NOW; })
        .eagerlyEvaluate(nullptr);
    if (!ownerFirst) {
      KJ_REQUIRE(!acquire.poll(wait) && partners.asked && bucket.puts.size() == 2,
          "T1(b): raced ahead of the last answer");
      last.fulfiller->fulfill();
    } else {
      KJ_REQUIRE(acquire.poll(wait) && !partners.asked, "T1(a): waited despite continued");
    }
    auto result = acquire.wait(wait);
    KJ_REQUIRE(result.status == Takeover::OPEN && result.received == (ownerFirst ? 0 : 2) &&
        successor.tip(shard).wait(wait).term == proposal, "T1: wrong handover after end race");
    bucket.chain({one, end, two});
  }
}

void partnerAdmission(kj::WaitScope& wait) {
  for (auto kind: {EndMark::CONTINUED, EndMark::RELEASED, EndMark::TAKEN}) {
    Bucket bucket;
    bucket.data.emplace(one, encodeTerm(first, 2));
    Site peer(bucket, {b, c});
    auto receiving = peer.store(b);
    auto append = [&] {
      authorizePartnerTerm(receiving, first, a, first.instance, b.nodeId, false).wait(wait);
    };
    append();  // An unconditional refusal would also pass all the negative checks.
    auto gate = kj::newPromiseAndFulfiller<void>();
    bool listing = false;
    bucket.beforeList = [&] {
      listing = true;
      return kj::mv(gate.promise);
    };
    auto delayed = authorizePartnerTerm(receiving, first, a, first.instance, b.nodeId, false)
        .eagerlyEvaluate(nullptr);
    KJ_REQUIRE(!delayed.poll(wait) && listing, "P3: admission has not reached storage");
    auto writer = peer.store(kind == EndMark::TAKEN ? c : a);
    auto closed = writer.end(first, kind, kind != EndMark::TAKEN).wait(wait);
    KJ_REQUIRE(closed.end.has_value() && closed.end->kind == kind);
    KJ_REQUIRE(receiving.tip(shard).wait(wait).end == closed.end, "P3: partner missed the end");
    gate.fulfiller->fulfill();
    mustFail([&] { delayed.wait(wait); });
    mustFail(append);  // A fresh send after the end.
    Site restarted(bucket);
    auto cold = restarted.store(b);
    mustFail([&] {
      authorizePartnerTerm(cold, first, a, first.instance, b.nodeId, false).wait(wait);
    });
    bucket.chain({one, end});
  }
}

struct NoAnswers: TermPartners {
  kj::Promise<void> finish(TermRecord, TermRecord, DatabaseSink, Answer) override {
    co_return;
  }
};

void retired(kj::WaitScope& wait, bool sole) {
  Bucket bucket;
  auto old = first;
  if (sole) {
    old.partners.clear();
    old.confirmations = 0;
  } else {
    old.partners = {"c", "d"};
  }
  bucket.data.emplace(one, encodeTerm(old, 2));
  Site peer(bucket, {b});
  auto store = peer.store(b);
  NoAnswers partners;
  auto start = [&] { return takeOver(store, partners, next, peer.members,
      [](Shard, Term, std::vector<Database>) -> kj::Promise<void> { return kj::READY_NOW; }).wait(wait); };
  if (sole) {
    auto waiting = start();
    KJ_REQUIRE(waiting.status == Takeover::WAITING && waiting.required == 1 &&
        waiting.waitingFor == std::vector<std::string>{"a"} && bucket.puts.empty(), "E2: early takeover");
    bucket.chain({one});
    mustFail([&] { store.end(old, EndMark::TAKEN, false).wait(wait); });
    KJ_REQUIRE(bucket.puts.empty(), "E2: attempted a premature end");
    peer.retired.insert("a");
  } else {
    // A successor outside the old partner set can collect zero answers.
    peer.retired = {"c", "d"};
  }
  auto result = start();
  KJ_REQUIRE(result.status == Takeover::OPEN && result.required == 0 && result.received == 0,
      "T1: retirement still awaits an answer");
  auto tip = store.tip(shard).wait(wait);
  KJ_REQUIRE(tip.term == next && !tip.end && !tip.damaged, "T1: wrong successor");
  auto mark = decodeEnd(bucket.data.at(end), 2);
  KJ_REQUIRE(mark.has_value() && mark->writer == b && mark->kind == EndMark::TAKEN, "E2: missing taken mark");
  bucket.chain({one, end, two});
}

void deleted(kj::WaitScope& wait) {
  for (bool beforeEnd: {true, false}) {
    Bucket bucket;
    bucket.data.emplace(one, encodeTerm(first, 2));
    Site peer(bucket, {b});
    auto store = peer.store(b);
    if (!beforeEnd) store.end(first, EndMark::TAKEN, false).wait(wait);
    auto dispatched = bucket.puts.size();
    auto before = peer.markReads;
    peer.deleteAtGrant = true;
    mustFail([&] {
      if (beforeEnd) store.end(first, EndMark::TAKEN, false).wait(wait);
      else store.createTerm(next, peer.members, {}).wait(wait);
    });
    KJ_REQUIRE(!peer.active && peer.markReads > before && bucket.puts.size() == dispatched && !peer.receipt,
        "T3: dispatched after loss of the namespace grant or left a receipt");
    if (beforeEnd) bucket.chain({one});
    else bucket.chain({one, end});
  }
  // Withdraw the registration after dispatch. A successful conditional
  // create is now visible, but the post-create check must withhold the grant.
  for (bool closing: {true, false}) {
    Bucket bucket;
    bucket.data.emplace(one, encodeTerm(first, 2));
    Site peer(bucket, {b});
    auto store = peer.store(b);
    if (!closing) store.end(first, EndMark::TAKEN, false).wait(wait);
    unsigned atDispatch = 0;
    bucket.pause = [&]() -> kj::Promise<void> {
      atDispatch = peer.markReads;
      peer.active = false;
      return kj::READY_NOW;
    };
    mustFail([&] {
      if (closing) store.end(first, EndMark::TAKEN, false).wait(wait);
      else store.createTerm(next, peer.members, {}).wait(wait);
    });
    KJ_REQUIRE(atDispatch > 0 && peer.markReads > atDispatch, "T3: missing namespace recheck");
    if (closing) bucket.chain({one, end});
    else {
      bucket.chain({one, end, two});
      mustFail([&] { store.confirm(next).wait(wait); });
    }
  }
}
// A state-0 receipt is the only trace of this shard at drain time. Lose the
// reply to its replay just as the term lands, with and without a live lease.
struct Local final: VoluntaryDepartureStore {
  VoluntaryDepartureState state;
  kj::Promise<std::optional<VoluntaryDepartureState>> load(std::string) override {
    return std::optional{state};
  }
  kj::Promise<VoluntaryDepartureState> update(std::string,
      std::function<void(VoluntaryDepartureState&)> change) override {
    change(state);
    return state;
  }
};

struct Directory final: state::NodeDirectory {
  state::NodeRegistration registration{a.nodeId, first.instance, a.nodeEpoch};
  std::optional<std::string> boundNodeId() const override { return a.nodeId; }
  bool recorded(const state::NodeRegistration& entry) const override { return entry == registration; }
  kj::Promise<std::optional<state::NodeRegistration>> newest(std::string) override {
    return std::optional{registration};
  }
  kj::Promise<bool> retired(std::string) override { return false; }
  kj::Promise<bool> bindAndFlush(state::NodeRegistration) override { KJ_UNREACHABLE; }
  bool activateIfCurrent(const state::NodeRegistration&) override { KJ_UNREACHABLE; }
};

struct Retirements final: RetirementStore {
  Bucket& bucket;
  bool done = false, reclaimed = false;
  explicit Retirements(Bucket& bucket): bucket(bucket) {}
  kj::Promise<bool> retired(std::string) override { return done; }
  kj::Promise<Retirement> createOnce(const WriteToken&, Retirement record) override {
    if (reclaimed) {
      KJ_REQUIRE(!done && bucket.data.empty());
      done = true;
      return record;
    }
    KJ_REQUIRE(!done && bucket.data.contains(end), "R2: retired before ending the term");
    auto mark = decodeEnd(bucket.data.at(end), 2);
    KJ_REQUIRE(mark.has_value() && mark->kind == EndMark::RELEASED && mark->writer == a);
    done = true;
    return record;
  }
  kj::Promise<void> removeMembership(const WriteToken&, std::string) override { return kj::READY_NOW; }
  kj::Promise<void> removeDurableUsage(const WriteToken&, std::string) override { return kj::READY_NOW; }
};

void leaving() {
  auto io = kj::setupAsyncIo();
  // The client is used only for restart markers, never on permanent leave.
  ObjectStoreConfig config;
  config.endpoint = "http://127.0.0.1:1";
  config.bucket = config.accessKey = config.secretKey = "unused";
  ObjectStore objects(config, io.provider->getNetwork(), io.provider->getTimer());
  enum Outcome { CLEAN, EXPIRED, DELETED };
  for (auto outcome: {CLEAN, EXPIRED, DELETED}) {
    bool expire = outcome == EXPIRED;
    Bucket bucket;
    Site node(bucket, {a});
    auto term = first;
    term.partners.clear();
    term.confirmations = 0;
    node.receipt = term;
    Directory directory;
    Local disk;
    VoluntaryDepartureController controller(a.nodeId, disk);
    controller.recover().wait(io.waitScope);
    Retirements retirement(bucket);
    DepartureAuthority authority(directory, retirement, directory.registration, {},
        [&] { return node.leased; }, [] {});
    DepartureWork work;
    work.stopOwners = [] {};
    work.stopConfirming = [&](const TermRecord& t) { KJ_REQUIRE(t == term); };
    work.closePartner = work.settlePartner = work.drainPartner = []() -> kj::Promise<void> {
      return kj::READY_NOW;
    };
    work.settleAndFreeze = [&]() -> kj::Promise<DepartureInventory> {
      return DepartureInventory{{}, {}, {{term, true}}};
    };
    node.active = outcome != DELETED;
    work.active = [&](std::string id) { return state::namespaceActive(node, std::move(id), "blue"); };
    work.reclaim = [&](std::string id) -> kj::Promise<void> {
      KJ_REQUIRE(id == shard.namespaceId && !node.active && node.receipt == term);
      retirement.reclaimed = true;
      node.receipt.reset();
      return kj::READY_NOW;
    };
    work.handover = [&](TermRecord t) -> kj::Promise<Handover> {
      KJ_REQUIRE(t == term && bucket.data.contains(one) && node.leased && !bucket.data.contains(end));
      return Handover{1, [](TermRecord, size_t) -> kj::Promise<std::optional<Handover::Page>> {
        return std::optional{Handover::Page{0, {}}};
      }, {}, {}};
    };
    work.publish = [](TermRecord, const Handover&, const OwnerInventory&, DepartureWork::Send) {
      return kj::Promise<void>(kj::READY_NOW);
    };
    work.notify = [](Member, std::optional<uint64_t>) -> kj::Promise<void> { return kj::READY_NOW; };
    work.terms = [&](const Shard& scope) {
      KJ_REQUIRE(scope == shard);
      return std::unique_ptr<TermStore>(new Store(node.store(a)));
    };
    work.clock = [] { return 100; };
    NodeDeparture drain(objects, 2, controller, retirement, authority, std::move(work));
    auto gate = kj::newPromiseAndFulfiller<void>();
    bucket.pause = [&] { return kj::mv(gate.promise); };
    bucket.lose = true;
    auto stop = drain.run({a, StopReason::PERMANENT, {}, {}, {}}).eagerlyEvaluate(nullptr);
    if (outcome == DELETED) {
      stop.wait(io.waitScope);
      KJ_REQUIRE(retirement.done && retirement.reclaimed && !node.receipt && bucket.puts.empty() &&
          bucket.gets.empty() && node.markReads >= 2, "R1: replayed a void receipt");
      continue;
    }
    KJ_REQUIRE(!stop.poll(io.waitScope) && !retirement.done && node.receipt == term &&
        bucket.puts.size() == 1 && bucket.puts.front().second == encodeTerm(term, 2),
        "R2: did not wait for the original proposal");
    node.leased = !expire;
    gate.fulfiller->fulfill();
    if (expire) {
      mustFail([&] { stop.wait(io.waitScope); });
      bucket.chain({one});
      KJ_REQUIRE(!retirement.done && node.receipt == term && bucket.puts.size() == 1,
          "R2: expired drain forgot its receipt or dispatched another write");
    } else {
      stop.wait(io.waitScope);
      bucket.chain({one, end});
      KJ_REQUIRE(retirement.done && bucket.puts.size() == 2 &&
          std::count(bucket.gets.begin(), bucket.gets.end(), one) >= 2,
          "R2: no resolution before leaving");
    }
  }
}

}  // namespace

int main(int argc, char** argv) {
  KJ_REQUIRE(argc == 2);
  std::string rule = argv[1];
  if (rule == "R2") {
    leaving();
    return 0;
  }
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  if (rule == "T4") termReplies(wait);
  else if (rule == "E5") endReplies(wait);
  else if (rule == "E1-E2") race(wait);
  else if (rule == "T1b" || rule == "E4") retired(wait, rule == "E4");
  else if (rule == "P1-P3") partnerAdmission(wait);
  else if (rule == "T3") deleted(wait);
  else KJ_FAIL_REQUIRE("unknown rule");
}
