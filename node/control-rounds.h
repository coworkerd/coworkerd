#pragma once

#include "object-state.h"

#include <kj/async.h>
#include <kj/debug.h>
#include <kj/vector.h>

#include <array>
#include <cstdint>
#include <functional>
#include <map>
#include <optional>
#include <string>
#include <utility>

namespace coworkerd {

// How old the control information of this node is (docs/durable-data-format.md
// §6.3, the grants of a partner). One per node, on CONTROL only.
//
// Two rounds bring it to the node: the listing of the members and the poll of
// the change notices. Each kind keeps the START of its newest round that completed
// and was applied. The answer of a round shows the bucket as of any moment
// since its start, so nothing younger than the start can be claimed, however
// late the answer came in. The recorders say nothing about a round that
// failed, timed out, was cut off or stopped short of a position it knew.
//
// All times are on the node's lease clock (NodeLease::nowMs): the local clock
// plus what the store's answers put it forward by. A pause that no answer has
// shown yet is not visible here either.
class ControlRounds {
public:
  enum Kind { MEMBERS, CHANGES, RETIREMENT };
  static constexpr std::array<Kind, 3> KINDS{MEMBERS, CHANGES, RETIREMENT};
  // Negative: the clock could not be read. Then nothing is fresh.
  using Clock = std::function<double()>;

  explicit ControlRounds(Clock clock): clock(std::move(clock)) {}

  // Take one before the first request of a round.
  struct Start {
    Kind kind;
    double atMs;
    uint64_t generation;
  };
  Start begin(Kind kind) const { return {kind, clock(), generation}; }

  // The round succeeded as a whole and its result is applied. A round that
  // began under another registration of the node counts for nothing. A late
  // older round never replaces a newer one.
  void applied(const Start& start) {
    if (start.generation != generation || !(start.atMs >= 0)) return;
    auto& last = newest[start.kind];
    if (start.atMs > last) last = start.atMs;
    if (start.kind == CHANGES) {
      missed = false;
      failedChanges = -1;
    }
  }

  // The node's registration changed or ended.
  void newGeneration() {
    ++generation;
    newest[RETIREMENT] = -1;
  }

  // A change notice was lost, unreadable or of an unknown kind. What it said
  // about whom is unknown, so everything learned from notices is void until a
  // later poll reads all of them again.
  void missedChange() {
    ++misses;
    missed = true;
    newest[CHANGES] = -1;
  }
  // A renewal has just ended without all notices. One of them cannot be read,
  // and the control plane takes up to an hour to remove it.
  void changesFailed() { failedChanges = clock(); }
  // That was at most `limitMs` ago, and the other rounds are no older. So
  // there is nothing that another renewal could add now.
  bool onlyChangesMissing(double limitMs) const {
    auto now = clock();
    return missed && failedChanges >= 0 && now >= failedChanges && now - failedChanges <= limitMs &&
        !stale(limitMs, CHANGES);
  }
  uint64_t changesMissed() const { return misses; }
  bool missing() const { return missed; }

  // Reads this node's own retirement record and takes a verified answer into
  // the data plane's view, which sets it. The membership runs it once for each
  // registration. A node can be declared lost only after its lease has run out,
  // so the answer holds as long as the registration does and has no age.
  // Empty: nobody needs it, and nothing is read.
  std::function<kj::Promise<void>()> readOwnRetirement;

  // What the control planes say of their notices, from a listing of the
  // members that began at `listed`. Nothing if one of them does not count. The membership calls it after each listing, the
  // catalog reads the notices when a count has changed. Empty: nobody asks.
  using Counts = std::optional<ChangeCounts>;
  std::function<void(Start listed, const Counts&)> announced;

  // Bring rounds up to now ahead of their timers: the membership its listing,
  // the catalog the poll of the notices to their end. Set once, before the
  // first use.
  std::function<kj::Promise<void>()> renewMembers, renewCatalog;

  // Both, for a node that finds them old. One renewal answers everybody
  // who asked before it began, and a question waits for the first one that
  // begins after it. Its rounds are then as good as if the asker had read the
  // bucket itself, however long they took: a slow store or a long list of
  // notices delays the node and does not stop it. since() tells which of them
  // succeeded.
  kj::Promise<void> renew() {
    if (waiting == kj::none) waiting = renewAll().fork();
    return KJ_ASSERT_NONNULL(waiting).addBranch();
  }
  // A round that began at or after `start` has been applied.
  bool since(const Start& start) const {
    return start.generation == generation && start.atMs >= 0 && newest[start.kind] >= start.atMs;
  }

  double nowMs() const { return clock(); }

  // Of the newest applied round. Negative: none yet, or no usable clock.
  double ageMs(Kind kind) const {
    auto now = clock(), last = newest[kind];
    if (kind == RETIREMENT) return now >= 0 && last >= 0 ? 0 : -1;
    return now >= 0 && last >= 0 && now >= last ? now - last : -1;
  }

  // The first kind whose newest applied round began more than `limitMs`
  // ago, or that has none. Not `except`.
  std::optional<Kind> stale(double limitMs, std::optional<Kind> except = {}) const {
    for (auto kind: KINDS) {
      if (kind == except) continue;
      auto age = ageMs(kind);
      if (age < 0 || age > limitMs) return kind;
    }
    return std::nullopt;
  }

private:
  Clock clock;
  uint64_t generation = 0, misses = 0;
  bool missed = false;
  double failedChanges = -1;
  std::array<double, KINDS.size()> newest{-1, -1, -1};
  // The renewal that has not begun, and the last one that has.
  kj::Maybe<kj::ForkedPromise<void>> waiting, begun;

  kj::Promise<void> renewAll() {
    co_await kj::evalLater([] {});
    KJ_IF_SOME(before, begun) { co_await before.addBranch().catch_([](kj::Exception&&) {}); }
    begun = kj::mv(waiting);
    waiting = kj::none;
    kj::Vector<kj::Promise<void>> parts;
    for (auto* part: {&renewMembers, &renewCatalog}) {
      // Its owner reports a failure.
      if (*part) parts.add(kj::evalNow([&] { return (*part)(); }).catch_([](kj::Exception&&) {}));
    }
    co_await kj::joinPromises(parts.releaseAsArray());
  }
};

}  // namespace coworkerd
