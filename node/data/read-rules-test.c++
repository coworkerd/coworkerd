#include "read-rules.h"

#include <algorithm>
#include <array>
#include <chrono>
#include <iostream>
#include <map>
#include <set>
#include <stdexcept>
#include <string>

namespace {
using namespace coworkerd::data;
constexpr Term t1{1, 1}, t2{1, 2}, t3{1, 3}, nextGeneration{2, 1};

void check(bool ok, std::string_view what) {
  if (!ok) throw std::runtime_error(std::string(what));
}

File small(uint64_t start, uint64_t end, Term term = t1) {
  return {File::SMALL_LOG, start, end, term};
}
File merge(uint64_t start, uint64_t end, Term term = t1) {
  return {File::MERGED_LOG, start, end, term};
}
File image(uint64_t end, Term term = t1) {
  return {File::SNAPSHOT, 1, end, term};
}
File cut(uint64_t start, Term term, std::optional<Term> previous = {}) {
  return {File::CUT, start, start, term, previous};
}

// Destroy each page before adding the next, even between a cut and its predecessor.
auto scan(const std::vector<File>& files) {
  auto planner = newPlanner();
  for (auto& file : files) {
    auto name = fileName(file);
    auto future = name + ".future";
    std::string_view page[]{"unknown", name, future};
    planner->add(page);
  }
  return planner->finish();
}

ReadPlan read(const std::vector<File>& files) {
  return std::get<ReadPlan>(scan(files));
}

void choices() {
  check(read({}).through == 0, "empty directory");
  auto base = image(3, t2);
  auto longer = small(1, 9, t2);
  auto winner = merge(3, 6, t3);
  auto later = small(7, 7, nextGeneration);
  std::vector<File> files{image(1, t2), base, longer, small(4, 5, t3), winner, later};
  std::array order{0, 1, 2, 3, 4, 5};
  do {
    std::vector<File> listing;
    for (int i : order) listing.push_back(files[i]);
    auto plan = read(listing);
    check(plan.snapshot == base && plan.through == 9, "largest snapshot or final position");
    check(plan.logs == std::vector{winner, later, longer}, "term, end, generation or overlapping tail");
  } while (std::next_permutation(order.begin(), order.end()));

  auto plan = read({image(2), small(3, 5), merge(1, 5), image(2, t2), merge(3, 5, t2), small(3, 5, t2)});
  check(plan.snapshot == image(2, t2) && plan.logs == std::vector{merge(3, 5, t2)}, "equal histories");
  check(fileName(plan.logs.front()) ==
      "log/1/0000000000000003-0000000000000005-00000001-0000000000000002.ltx", "selected merge name");
  auto max = read({image(UINT64_MAX - 1), small(UINT64_MAX, UINT64_MAX)});
  check(max.through == UINT64_MAX && max.logs.size() == 1, "last representable commit");
  check(read({image(UINT64_MAX, t2), image(UINT64_MAX)}).excluded.empty(), "snapshot line overflow");

  auto planner = newPlanner();
  std::string_view unknown[]{"log/2/later", "snapshot/not-ltx", "cut/invalid", ""};
  planner->add(unknown);
  auto empty = std::get<ReadPlan>(planner->finish());
  check(!empty.snapshot && empty.logs.empty() && empty.cutChain.empty() && empty.excluded.empty(),
      "unknown name counted");

  for (auto listing : {std::vector{small(1, 2), merge(4, 6)}, std::vector{merge(4, 6)}}) {
    auto failure = std::get<ReadFailure>(scan(listing));
    check(failure.reason == ReadFailure::GAP && failure.through == (listing.size() == 2 ? 2 : 0) &&
        failure.file == merge(4, 6), "broken chain or wrong stopping position");
  }
  check(read({small(1, 3), merge(4, 6)}).through == 6, "fresh scan after gap");
  check(std::get<ReadFailure>(scan({cut(2, t2)})).reason == ReadFailure::GAP, "lost prefix before cut");
}

void lines() {
  const auto first = cut(1, t1), missed = cut(1, t2), own = cut(2, t3, t1);
  for (auto listing : {std::vector{first, missed, own, small(1, 1)},
                       std::vector{own, first, small(1, 1), missed, own}}) {
    auto plan = read(listing);
    check(plan.cutChain == std::vector{own, first} && plan.outsideChain == std::vector{missed} &&
        plan.logs == std::vector{small(1, 1)}, "late cut drew a line or retry changed the chain");
  }
  auto pruned = cut(4, t3, t2);
  auto plan = read({first, pruned, image(3, t3), small(4, 4, t3)});
  check(plan.cutChain == std::vector{pruned} && plan.outsideChain == std::vector{first},
      "followed past missing predecessor");
  auto duplicate = std::get<ReadFailure>(scan({first, missed, own, cut(2, t2)}));
  check(duplicate.reason == ReadFailure::DUPLICATE_CUT && duplicate.file.term == t2,
      "two names in one off-chain term");
  check(std::get<ReadFailure>(scan({own, cut(2, t3)})).reason == ReadFailure::DUPLICATE_CUT,
      "different predecessor in same term");

  auto second = cut(3, t2, t1), third = cut(5, t3, t2);
  plan = read({third, second, first, small(1, 2), small(1, 3), merge(2, 4, t2), image(6, t2)});
  check(plan.cutChain == std::vector{third, second, first} && plan.through == 4,
      "lost a linked cut or excluded the boundary's own term");
  check(plan.excluded.size() == 2 && plan.excluded[0].file == image(6, t2) &&
      plan.excluded[0].boundary == third && plan.excluded[1].file == small(1, 3) &&
      plan.excluded[1].boundary == second, "wrong higher cut or crossing range");
  auto snapshot = image(2, t2);
  plan = read({image(9), small(1, 2), small(5, 8), snapshot, small(3, 4, t2)});
  check(plan.snapshot == snapshot && plan.through == 4 && plan.excluded.size() == 2,
      "snapshot did not fence older data");
  for (auto& e : plan.excluded)
    check(e.boundary == snapshot && e.file.end > snapshot.end, "snapshot line must be after its end");
}

void checksums() {
  const auto base = image(2), middle = merge(2, 4), tail = small(5, 5);
  // The exact join takes priority over the longer log.
  auto plan = read({tail, middle, base, small(3, 3, t2)});
  const auto join = small(3, 3, t2);
  std::vector<Verification> evidence{{true, 17, 20, 20}, {true, 20, 30, 30},
      {true, 10, 40, 40}, {true, 40, 50, 50}};
  std::vector<File> applied;
  auto run = [&] {
    applied.clear();
    return verify(plan, [&](const File& f) {
      applied.push_back(f);
      return evidence.at(applied.size() - 1);
    });
  };
  auto fails = [&](size_t index, ReadFailure::Reason reason, uint64_t through, File file) {
    auto error = run();
    check(error && error->reason == reason && error->through == through && error->file == file &&
        applied.size() == index + 1, "wrong checksum failure, file or position");
  };
  check(!run() && applied == std::vector{base, join, middle, tail}, "middle apply or verification order");
  evidence[1].preChecksum = 19;
  fails(1, ReadFailure::PRE_CHECKSUM, 2, join);
  evidence[1].valid = false;
  fails(1, ReadFailure::INVALID_FILE, 2, join);
  evidence[1] = {true, 20, 30, 30};
  evidence[2].actualAfterApply = 99;
  fails(2, ReadFailure::POST_CHECKSUM, 3, middle);
  evidence[2].actualAfterApply = 40;
  evidence[3].preChecksum = 30;
  fails(3, ReadFailure::PRE_CHECKSUM, 4, tail);
  evidence[0].actualAfterApply = 19;
  fails(0, ReadFailure::POST_CHECKSUM, 0, base);
  check(!verify(read({small(1, 1)}), [](auto&) { return Verification{true, 17, 1, 1}; }),
      "invented initial checksum");
}

void coverage() {
  auto old = image(3), snapshot = image(4, t2), merged = merge(5, 8, t2);
  const auto own = cut(4, t2, t1), first = cut(1, t1);
  CoverageState state{ListedFile{snapshot, 0, 0}, ListedFile{merged, 33, 44}, {own, first},
      ListedFile{own, 55, 66}};
  const ListedFile replacements[]{{snapshot, 11, 22}, {merged, 33, 44}};
  check(coveredFiles(replacements, t2, state).empty(), "cover removed itself");
  const ListedFile page[]{{old, 1, 999}, {image(4), 1, 999}, {small(2, 3), 2, 999},
      {merge(1, 4), 3, 999}, {own, 4, 999}, {small(5, 8, t2), 5, 999}, {merge(6, 7, t2), 6, 999},
      {small(4, 6, t2), 7, 999}, {small(7, 9, t2), 8, 999}, {small(1, 1, nextGeneration), 9, 999}};
  auto pairs = coveredFiles(page, t2, state);
  check(pairs.size() == 5, "coverage kind, range, owner or strictly newer snapshot");
  const File expected[]{old, small(2, 3), merge(1, 4), own, small(5, 8, t2)};
  for (size_t i = 0; i < pairs.size(); ++i) {
    const auto& cover = pairs[i].replacement;
    const auto& wanted = replacements[i == 4];
    check(pairs[i].obsolete == expected[i] && !pairs[i].outsideChain && cover.file == wanted.file &&
        cover.lastModifiedUnixMs == wanted.lastModifiedUnixMs && cover.pageDateUnixMs == wanted.pageDateUnixMs,
        "wrong replacement or clocks from different pages");
  }
  check(coveredFiles(page, t1, state).empty(), "used a higher-term replacement");

  for (bool late : {true, false}) {
    const auto before = cut(late ? 1 : 3, t1), skipped = cut(late ? 1 : 2, t2);
    const auto head = cut(late ? 2 : 4, t3, t1);
    CoverageState carry{{}, {}, {head, before}, ListedFile{head, 10, 20}};
    auto one = [&](File file) {
      const ListedFile part[]{{file, 1, 90}};
      return coveredFiles(part, t3, carry);
    };
    check(one(before).empty(), "removed linked predecessor without snapshot");
    pairs = one(skipped);
    check(pairs.size() == 1 && pairs.front().outsideChain && pairs.front().obsolete == skipped &&
        pairs.front().replacement.file == head, "cut classified by start instead of link");
    check(one(head).empty() && one(cut(5, t3)).empty(), "removed current or conflicting cut");
    carry.cutChain = {head};
    check(one(before).empty(), "previously missing predecessor reappeared");
    carry.cutChain.clear();
    check(one(skipped).empty(), "incomplete chain");
    carry.cutChain = {head, before};
    carry.ownCut.reset();
    check(one(skipped).empty(), "no own cut");
  }
}

}  // namespace

int main() try {
  choices();
  lines();
  checksums();
  coverage();
} catch (const std::exception& error) {
  std::cerr << error.what() << '\n';
  return 1;
}
