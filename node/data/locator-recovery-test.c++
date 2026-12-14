#include "locator-recovery.h"

#include <set>
#include <stdexcept>

namespace {
using namespace coworkerd::data;

const Shard shard{std::string(64, 'a'), 3};
const TermRecord first{shard, 1, {"a", 10}, "one", std::string(32, '1'), "first", 10,
    {}, 0, {"p", "q"}, 2};
const TermRecord second{shard, 2, {"b", 11}, "two", std::string(32, '2'), "takeover", 20,
    first.owner, 1, {"p", "q"}, 2};
const Database root{{shard.namespaceId, "0000000000000003" + std::string(48, 'a')}, 0};

void expect(bool condition, const char* why) {
  if (!condition) throw std::runtime_error(why);
}

struct History {
  bool live = true, released = false, lost = true;
  std::optional<TermRecord> current = second;
  std::optional<Start> winner;
  unsigned reads = 0, attempts = 0;
  std::set<std::string> locators{key(termLocator(first))};
  std::function<kj::Promise<void>()> reply = [] { return kj::READY_NOW; };
  std::function<void(TermRecord)> takeover = [](TermRecord) {};

  kj::Promise<bool> active(Shard scope) {
    expect(scope == shard, "another namespace");
    return live;
  }
  kj::Promise<std::optional<TermRecord>> latest(Shard scope) {
    expect(scope == shard, "another shard");
    ++reads;
    return current;
  }
  kj::Promise<std::optional<Release>> release(Shard scope, uint64_t n) {
    expect(current && scope == shard && n == current->number, "checked release of the clue");
    co_await reply();
    if (released) co_return Release{scope, n, current->owner};
    co_return std::nullopt;
  }
  kj::Promise<std::optional<Start>> start(Shard scope, uint64_t n) {
    expect(current && scope == shard && n == current->number, "checked start of the clue");
    return winner;
  }

  LocatorRecovery<History> restart() {
    return {*this, {
      [this](const Member& owner) {
        expect(current && owner.nodeId == current->owner.nodeId && owner.nodeEpoch == current->owner.nodeEpoch,
            "used the stale clue as the current lease");
        return lost;
      },
      [this](TermRecord record) -> kj::Promise<void> {
        ++attempts;
        takeover(std::move(record));
        return kj::READY_NOW;
      },
      [this](AlarmLocator locator) -> kj::Promise<bool> {
        co_await reply();
        co_return locators.contains(key(locator));
      }
    }};
  }
};

// The first setter was confirmed by the recorded partners. Its owner
// stopped before publishing any hint. Lose the successor in each phase.
void coldRestart(kj::WaitScope& wait) {
  auto old = termLocator(first), next = termLocator(second);
  for (unsigned phase = 0; phase < 5; ++phase) {
    History h;
    std::set<std::string> partners{"p", "q"};
    std::optional<AlarmHint> due;
    if (phase == 0) h.current = first;
    if (phase >= 2) {
      // The partner page has been marked before it can count as an answer.
      due = AlarmHint{shard, root.object.objectId, {WRITE_GENERATION, second.number}, 0, 0};
      partners.clear();
    }
    if (phase >= 3) h.locators.insert(key(next));
    if (phase == 4) h.winner = Start::OPEN;

    auto proof = h.restart().replacement(old).wait(wait);
    expect(proof.has_value() == (phase == 4), "retired predecessor before replacement OPEN and locator");
    if (proof) expect(*proof == next, "wrong replacement");
    bool found = false;
    h.takeover = [&](TermRecord record) {
      expect(record.number == (phase ? 2 : 1), "trusted the locator instead of the latest term");
      if (due) found = due->objectId == root.object.objectId && due->dueUnixMs == 0;
      else for (auto& id: first.partners) found |= partners.contains(id);
    };
    // A restart keeps only bucket evidence. No request, timer or warm
    // object triggers the scan. Hold the old deletion until after restart.
    auto recovery = h.restart();
    if (proof) h.locators.erase(key(old));
    for (auto& name: h.locators) {
      auto parsed = parseKey(name);
      expect(parsed.has_value(), "invalid locator name");
      recovery.follow(std::get<AlarmLocator>(*parsed)).wait(wait);
    }
    expect(found && h.attempts, "cold discovery lost the only pending alarm");
    if (proof) expect(h.locators == std::set{key(next)}, "late delete erased the next locator");
  }
}

void evidence(kj::WaitScope& wait) {
  auto old = termLocator(first), next = termLocator(second);
  History h;
  auto recovery = h.restart();
  h.lost = false;
  recovery.follow(old).wait(wait);
  expect(!h.attempts, "attempted to replace a live owner");
  h.released = true;
  recovery.follow(old).wait(wait);
  expect(h.attempts == 1, "lost a released shard with a live member");

  auto wrong = next;
  ++wrong.memberEpoch;
  h.locators.insert(key(wrong));
  h.winner = Start::OPEN;
  expect(!recovery.replacement(old).wait(wait), "accepted another membership epoch");
  h.locators.insert(key(next));
  h.winner = Start::VOID;
  expect(!recovery.replacement(old).wait(wait), "a VOID retired its predecessor");
  h.winner = Start::OPEN;
  expect(!recovery.replacement(next).wait(wait), "retired the current locator");

  for (bool retire: {false, true}) {
    auto gate = kj::newPromiseAndFulfiller<void>();
    h.reply = [&] { return kj::mv(gate.promise); };
    auto pending = retire ? recovery.replacement(old).then([](auto proof) {
      expect(!proof, "retired during namespace deletion");
    }) : recovery.follow(old);
    expect(!pending.poll(wait), "completed before evidence arrived");
    h.live = false;
    gate.fulfiller->fulfill();
    pending.wait(wait);
    expect(h.attempts == 1, "late release triggered takeover after deletion");
    h.live = true;
  }
  h.reply = [] { return kj::READY_NOW; };
  h.live = false;
  auto reads = h.reads;
  recovery.follow(old).wait(wait);
  expect(!recovery.replacement(old).wait(wait) && h.reads == reads, "read history after deletion");
  h.live = true;
  for (unsigned i = 0; i < 3; ++i) {
    h.current = i == 2 ? first : second;
    if (i == 0) h.current.reset();
    if (i == 1) ++h.current->shard.number;
    bool failed = false;
    try { recovery.follow(next).wait(wait); } catch (const kj::Exception&) { failed = true; }
    expect(failed, "accepted missing, unrelated or stale history");
  }
}
void afterSweep(kj::WaitScope& wait) {
  namespace state = coworkerd::state;
  struct Reader final: state::NamespaceReader {
    bool marked = false, gone = false, uncertain = false;
    unsigned reads = 0;
    kj::Promise<bool> deleted(std::string id) override {
      return marked && id == shard.namespaceId;
    }
    kj::Promise<std::optional<state::NamespaceRegistration>> registration(std::string id) override {
      ++reads;
      expect(id == shard.namespaceId, "read an unrelated registration");
      if (uncertain) return KJ_EXCEPTION(DISCONNECTED, "inconclusive lookup");
      if (gone) return std::optional<state::NamespaceRegistration>{};
      return std::optional{state::NamespaceRegistration{id, "tenant", state::NamespaceRegistration::CLASS, 4, 1}};
    }
  } reader;
  bool known = false;
  auto check = [&](AlarmLocator clue) {
    return locatorNamespaceDeleted(reader, clue, [&](auto id) {
      return known && id == shard.namespaceId;
    }).wait(wait);
  };
  auto old = termLocator(first), late = termLocator(second);
  auto other = old;
  other.shard.namespaceId[0] = 'b';
  expect(!check(old) && !reader.reads, "unknown id counted as deleted");
  reader.marked = true;
  expect(check(old) && !check(other), "used an unrelated deletion mark");
  // Lose the entire original directory and the permanent marker. The
  // subsequent locator scan can still find a late PUT for this namespace.
  reader.marked = false;
  reader.gone = true;
  expect(!check(late), "no evidence of prior registration");
  known = true;
  reader.uncertain = true;
  bool failed = false;
  try { check(late); } catch (const kj::Exception&) { failed = true; }
  expect(failed, "failed read counted as deletion");
  reader.uncertain = false;
  expect(check(late) && !check(other), "late locator kept or neighboring namespace lost");
  reader.gone = false;
  expect(!check(old) && reader.reads == 3, "cached retirement proof");
}
}  // namespace

int main() {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  coldRestart(wait);
  evidence(wait);
  afterSweep(wait);
}
