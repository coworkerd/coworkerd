#pragma once

#include <array>
#include <cstdint>
#include <functional>
#include <optional>
#include <set>
#include <string>
#include <utility>

namespace coworkerd {

// How old the control information of this node is (docs/durable-data-format.md
// §6.3, the grants of a partner). One per node, on CONTROL only.
//
// Four rounds bring it to the node: the listing of the members, the listing of
// the retired node ids, the check of the bucket marker and the poll of the
// change notices. Each kind keeps the START of its newest round that completed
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
  enum Kind { MEMBERS, RETIREMENTS, MARKER, CHANGES };
  static constexpr std::array<Kind, 4> KINDS{MEMBERS, RETIREMENTS, MARKER, CHANGES};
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
    if (start.kind == CHANGES) missed = false;
  }

  // The node's registration changed or ended.
  void newGeneration() { ++generation; }

  // A change notice was lost, unreadable or of an unknown kind. What it said
  // about whom is unknown, so everything learned from notices is void until a
  // later poll reads all of them again.
  void missedChange() {
    ++misses;
    missed = true;
    newest[CHANGES] = -1;
  }
  uint64_t changesMissed() const { return misses; }
  bool missing() const { return missed; }

  // Every id that a listing of cluster/retired-nodes/ ever named. Retirement
  // is for good. Only the presence of the name counts here. Whoever acts on
  // a retirement still reads and checks the record.
  void retired(std::string id) { ids.insert(std::move(id)); }
  bool isRetired(const std::string& id) const { return ids.contains(id); }

  double nowMs() const { return clock(); }

  // Of the newest applied round. Negative: none yet, or no usable clock.
  double ageMs(Kind kind) const {
    auto now = clock(), last = newest[kind];
    return now >= 0 && last >= 0 && now >= last ? now - last : -1;
  }

  // The first kind whose newest applied round began more than `limitMs`
  // ago, or that has none.
  std::optional<Kind> stale(double limitMs) const {
    for (auto kind: KINDS) {
      auto age = ageMs(kind);
      if (age < 0 || age > limitMs) return kind;
    }
    return std::nullopt;
  }

private:
  Clock clock;
  uint64_t generation = 0, misses = 0;
  bool missed = false;
  std::array<double, KINDS.size()> newest{-1, -1, -1, -1};
  std::set<std::string> ids;
};

}  // namespace coworkerd
