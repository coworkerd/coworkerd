#include "read-rules.h"

#include <algorithm>
#include <array>
#include <chrono>
#include <initializer_list>
#include <iostream>
#include <map>
#include <set>
#include <stdexcept>
#include <string>

namespace {
using namespace coworkerd::data;
constexpr Term t1{1}, t2{2}, t3{3}, higherTerm{100};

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

void databaseListing() {
  // Start in byte order, with the snapshot last, then try all six-file listing orders.
  const std::array files{cut(1, t1), small(165, 165), small(166, 166), small(167, 167),
      merge(101, 164), image(100)};
  std::array order{0, 1, 2, 3, 4, 5};
  do {
    std::vector<File> listing;
    for (auto i : order) listing.push_back(files[i]);
    auto fill = read(listing);
    check(fill.cutChain == std::vector{cut(1, t1)} && fill.snapshot == image(100) && fill.through == 167 &&
        fill.logs == std::vector{merge(101, 164), small(165, 165), small(166, 166), small(167, 167)},
        "mixed database listing did not replay through commit 167");
  } while (std::next_permutation(order.begin(), order.end()));

  // A new merge level must still write log1-. Neither invented name can fill the gap before 65.
  const auto next = fileName(small(65, 65));
  const auto merged = fileName(merge(1, 64));
  const auto range = merged.substr(merged.find('-') + 1);
  auto walk = [](std::initializer_list<std::string_view> names) {
    auto planner = newPlanner();
    planner->add({names.begin(), names.size()});
    return planner->finish();
  };
  for (auto unknown : {"log/2/" + range, "log2-" + range}) {
    // Two independent complete listings stop at the same gap in either order.
    auto first = std::get<ReadFailure>(walk({unknown, next}));
    auto second = std::get<ReadFailure>(walk({next, unknown}));
    for (auto gap : {first, second})
      check(gap.reason == ReadFailure::GAP && gap.through == 0 && gap.file == small(65, 65),
          "unknown merge level closed a gap");

    // A retry can instead find the missing merge, with the unknown entry still present.
    for (const auto& result : {walk({unknown, next, merged}), walk({merged, next, unknown})}) {
      auto& retry = std::get<ReadPlan>(result);
      check(retry.through == 65 && retry.logs == std::vector{merge(1, 64), small(65, 65)},
          "fresh scan missed the newly arrived merge");
    }
  }
}

void choices() {
  check(read({}).through == 0, "empty directory");
  auto base = image(3, t2);
  auto longer = small(1, 9, t2);
  auto winner = merge(3, 6, t3);
  auto later = small(7, 7, higherTerm);
  std::vector<File> files{image(1, t2), base, longer, small(4, 5, t3), winner, later};
  std::array order{0, 1, 2, 3, 4, 5};
  do {
    std::vector<File> listing;
    for (int i : order) listing.push_back(files[i]);
    auto plan = read(listing);
    check(plan.snapshot == base && plan.through == 9, "largest snapshot or final position");
    check(plan.logs == std::vector{winner, later, longer}, "term, end or overlapping tail");
  } while (std::next_permutation(order.begin(), order.end()));

  auto plan = read({image(2), small(3, 5), merge(1, 5), image(2, t2), merge(3, 5, t2), small(3, 5, t2)});
  check(plan.snapshot == image(2, t2) && plan.logs == std::vector{merge(3, 5, t2)}, "equal histories");
  check(fileName(plan.logs.front()) ==
      "log1-0000000000000003-0000000000000005-00000002.ltx", "exact merge name");
  check(read({merge(1, 2), small(1, 4)}).logs == std::vector{small(1, 4)}, "level before greater end");
  // Match the start across levels, even when the overlap is a merge.
  for (auto overlap : {small(1, 5), merge(1, 5)}) {
    for (auto exact : {small(3, 5), merge(3, 5)}) {
      std::array<File, 3> files{image(2), overlap, exact};
      std::array order{0, 1, 2};
      do {
        auto tied = read({files[order[0]], files[order[1]], files[order[2]]});
        check(tied.logs == std::vector{exact}, "tie missed exact join");
        std::vector<File> applied;
        auto pre = verify(tied, [&](const File& file) {
          applied.push_back(file);
          return Verification{true, 0, file.end, file.end};
        });
        check(pre && pre->reason == ReadFailure::PRE_CHECKSUM && pre->file == exact &&
            pre->through == 2 && applied == std::vector{image(2), exact},
            "tie skipped the exact pre-check or fell back after failure");
      } while (std::next_permutation(order.begin(), order.end()));
    }
  }
  check(read({image(2), small(3, 5), merge(1, 5, t2)}).logs == std::vector{merge(1, 5, t2)},
      "exact join outranked higher term");
  check(read({image(2), small(3, 5), merge(1, 6)}).logs == std::vector{merge(1, 6)},
      "exact join outranked greater end");
  check(read({image(2), small(3, 5), merge(3, 5)}).logs == std::vector{merge(3, 5)},
      "exact tie did not reuse merge");
  auto gap = std::get<ReadFailure>(scan({image(2), small(4, 4)}));
  check(gap.reason == ReadFailure::GAP && gap.through == 2, "gap beyond snapshot");
  auto max = read({image(UINT64_MAX - 1), small(UINT64_MAX, UINT64_MAX)});
  check(max.through == UINT64_MAX && max.logs.size() == 1, "last representable commit");
  check(read({image(UINT64_MAX, t2), image(UINT64_MAX)}).excluded.empty(), "snapshot line overflow");

  auto planner = newPlanner();
  std::string_view unknown[]{"log2-later", "snapshot-not-ltx", "cut-invalid", ""};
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
  auto earlier = read({image(8, t2), image(1, t2), small(1, 3)});
  check(earlier.snapshot == image(8, t2) && earlier.excluded.size() == 1 &&
      earlier.excluded.front().file == small(1, 3) && earlier.excluded.front().boundary == image(1, t2),
      "missing non-selected snapshot boundary");
  auto snapshot = image(2, t2);
  plan = read({image(9), small(1, 2), small(5, 8), snapshot, small(3, 4, t2)});
  check(plan.snapshot == snapshot && plan.through == 4 && plan.excluded.size() == 2,
      "snapshot did not fence older data");
  for (auto& e : plan.excluded)
    check(e.boundary == snapshot && e.file.end > snapshot.end, "snapshot line must be after its end");
}

void checksums() {
  const auto base = image(2), middle = merge(2, 4), tail = small(5, 5);
  // The shorter log has the higher term.
  auto plan = read({tail, middle, base, small(3, 3, t2)});
  const auto join = small(3, 3, t2);
  std::vector<Verification> evidence{{true, 0, 20, 20}, {true, 20, 30, 30},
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
  evidence[1] = {true, 20, 30, 99};
  fails(1, ReadFailure::POST_CHECKSUM, 2, join);
  evidence[1] = {false, 20, 30, 30};
  fails(1, ReadFailure::INVALID_FILE, 2, join);
  evidence[1] = {true, 20, 30, 30};
  evidence[2].actualAfterApply = 99;
  fails(2, ReadFailure::POST_CHECKSUM, 3, middle);
  evidence[2].actualAfterApply = 40;
  evidence[3].preChecksum = 30;
  fails(3, ReadFailure::PRE_CHECKSUM, 4, tail);
  evidence[0].actualAfterApply = 19;
  fails(0, ReadFailure::POST_CHECKSUM, 0, base);
  check(!verify(read({small(1, 1)}), [](auto&) { return Verification{true, 0, 1, 1}; }),
      "first log has no preceding file");
}

void coverage() {
  auto old = image(3), snapshot = image(4, t2), merged = merge(5, 8, t2);
  const auto own = cut(4, t2, t1), first = cut(1, t1);
  CoverageState state{ListedFile{snapshot, 0, 0}, ListedFile{merged, 33, 44}, {own, first},
      ListedFile{own, 55, 66}};
  const ListedFile replacements[]{{snapshot, 11, 22}, {merged, 33, 44}};
  state.replacements = {replacements[0], replacements[1]};
  check(coveredFiles(replacements, t2, state).empty(), "cover removed itself");
  const ListedFile page[]{{old, 1, 999}, {image(4), 1, 999}, {small(2, 3), 2, 999},
      {merge(1, 4), 3, 999}, {own, 4, 999}, {small(5, 8, t2), 5, 999}, {merge(6, 7, t2), 6, 999},
      {small(4, 6, t2), 7, 999}, {small(7, 9, t2), 8, 999}, {small(1, 1, higherTerm), 9, 999}};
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

  // The merge cursor can be fed beside the small logs or carried across pages.
  CoverageState cursor{};
  const ListedFile mix[]{{small(1, 1), 1, 2}, {small(3, 4), 2, 3},
      {merge(1, 2), 7, 9}, {merge(3, 5), 10, 13}};
  cursor.replacements = {mix[2], mix[3]};
  pairs = coveredFiles(mix, t1, cursor);
  check(pairs.size() == 2 && pairs[0].replacement.file == merge(1, 2) &&
      pairs[1].replacement.file == merge(3, 5), "wrong merge cursor");
  const ListedFile nextPage[]{{small(5, 5), 18, 19}};
  pairs = coveredFiles(nextPage, t1, cursor);
  check(pairs.size() == 1 && pairs[0].replacement.lastModifiedUnixMs == 10 &&
      pairs[0].replacement.pageDateUnixMs == 13, "merge clock lost across pages");
  const ListedFile lateMerge[]{{small(1, 1), 1, 2}, {merge(1, 3), 5, 6}};
  cursor = {{}, {}, {cut(2, t2, t1), first}, {}, {lateMerge[1]}};
  check(coveredFiles(lateMerge, t2, cursor).empty(), "excluded merge crossed a cut");
  cursor = {{}, {}, {}, {}, {{image(1, t2), 7, 8}, {merge(1, 3), 5, 6}}};
  const ListedFile beyond[]{{small(2, 2, t2), 8, 9}};
  check(coveredFiles(beyond, t2, cursor).empty(), "excluded merge crossed a snapshot");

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
    carry.ownCut = ListedFile{before, 10, 20};
    check(one(skipped).empty(), "predecessor used as own cut");
    carry.ownCut.reset();
    check(one(skipped).empty(), "no own cut");
  }
}

// Compare day 8 with day 9 using each cover's own page clock. Neither
// the largest end nor the term preferred for replay decides the age.
void retention() {
  const auto first = cut(1, t1), second = cut(2, t2, t1), head = cut(3, t3, t2);
  const ListedFile late{image(2), 1, 30}, mergeAB{merge(1, 2, t2), 2, 9};
  const ListedFile early{image(3, t3), 4, 10}, newest{image(8, t3), 7, 12};
  const ListedFile logs[]{{small(1, 1), 3, 50}, {small(2, 2, t2), 4, 50},
      {small(3, 3, t3), 5, 50}};
  // A T1 snapshot through 2 arrived after T2 opened at 2. It cannot
  // replace the T2 log, even if supplied as the only apparent cover.
  CoverageState invalid{late, {}, {second, first}, ListedFile{second}};
  check(coveredFiles(logs, t2, invalid).empty(), "excluded snapshot crossed a cut");

  const ListedFile other{merge(1, 2, t3), 5, 12};
  auto replay = read({first, second, head, mergeAB.file, other.file, late.file, early.file, newest.file});
  check(replay.snapshot == newest.file && replay.logs.empty() && replay.excluded.size() == 1 &&
      replay.excluded.front().file == late.file, "late snapshot chosen for replay");
  CoverageState state{newest, other, replay.cutChain, ListedFile{head}};
  const ListedFile mergePage[]{mergeAB, other}, snapshotPage[]{late, early, newest};
  for (const auto& entry : mergePage) state.replacements.push_back(entry);
  for (const auto& entry : snapshotPage) state.replacements.push_back(entry);
  auto candidates = coveredFiles(logs, t3, state);
  check(candidates.size() == 3, "missing retained cover");
  for (size_t i = 0; i < 3; ++i) {
    auto& found = candidates[i].replacement;
    auto& want = i == 2 ? early : mergeAB;
    check(found.file == want.file && found.lastModifiedUnixMs == want.lastModifiedUnixMs &&
        found.pageDateUnixMs == want.pageDateUnixMs, "replay preference restarted retention");
  }
  // Removing the older merge first requires a snapshot which itself
  // covers the small log and has aged long enough. The caller checks age.
  const ListedFile older[]{mergeAB, early};
  auto retire = coveredFiles(older, t3, state);
  check(retire.size() == 2 && retire[0].replacement.file == early.file &&
      retire[0].replacement.pageDateUnixMs - retire[0].replacement.lastModifiedUnixMs == 6 &&
      retire[1].replacement.file == newest.file, "wrong transitive replacement");
  auto aged = early;
  ++aged.pageDateUnixMs;
  CoverageState after{{}, {}, {head, second, first}, ListedFile{head}, {other, aged, newest}};
  auto stillExpired = coveredFiles(logs, t3, after);
  check(stillExpired.size() == 3 && stillExpired[0].replacement.file == aged.file &&
      stillExpired[0].replacement.pageDateUnixMs - stillExpired[0].replacement.lastModifiedUnixMs == 7,
      "removing the earliest cover revived expired history");

  CoverageState undated{{}, {}, replay.cutChain, ListedFile{head}, {newest, {mergeAB.file, 0, 0}}};
  auto deferred = coveredFiles(logs, t3, undated);
  check(deferred.size() == 3 && deferred[0].replacement.file == mergeAB.file &&
      !deferred[0].replacement.lastModifiedUnixMs && !deferred[0].replacement.pageDateUnixMs,
      "unresolved clock hidden by a known cover");

  auto initial = read({head, early.file});
  CoverageState incomplete{{}, {}, initial.cutChain, ListedFile{head}};
  check(coveredFiles({}, t3, incomplete).empty(), "empty prune page");
  const ListedFile arrived[]{{first, 1, 3}, {second, 2, 3}};
  check(coveredFiles(arrived, t3, incomplete).empty(), "late suffix of missing predecessor pruned");
  CoverageState broken{{}, {}, {head, first}, ListedFile{head}};
  check(coveredFiles(arrived, t3, broken).empty(), "disconnected chain proved a cut outside");
  check(read({first, second, head, early.file}).cutChain == replay.cutChain, "restored predecessor chain");
  CoverageState protectedByImage{early, {}, initial.cutChain, ListedFile{head}};
  auto linked = coveredFiles(arrived, t3, protectedByImage);
  check(linked.size() == 2 && !linked[0].outsideChain && !linked[1].outsideChain &&
      linked[0].replacement.file == early.file, "missing predecessor bypassed retention");

  // An earlier snapshot in the same higher term draws a tighter line
  // than the selected one. A merge excluded by it cannot start the clock.
  CoverageState fenced{{}, {}, {}, {}, {{image(1, t2), 9, 10}, {image(8, t2), 8, 11},
      {merge(1, 3), 2, 10}, {image(2), 1, 9}}};
  auto qualified = coveredFiles(logs, t2, fenced);
  check(qualified.size() == 2 && qualified[0].replacement.file == image(8, t2) &&
      qualified[1].replacement.file == image(8, t2), "ignored non-selected snapshot line");
}

// Check the indexed lookup against a direct search. Each victim is its own
// page, and the complete set of covers arrives in every possible order.
void coverOrders() {
  const std::array covers{ListedFile{merge(1, 3), 2, 20}, ListedFile{merge(1, 4), 4, 21},
      ListedFile{merge(2, 3), 1, 22}, ListedFile{merge(3, 5), 3, 23},
      ListedFile{image(4), 6, 24}, ListedFile{image(6), 5, 25}};
  std::array order{0, 1, 2, 3, 4, 5};
  do {
    CoverageState state{};
    for (auto i : order) state.replacements.push_back(covers[i]);
    for (uint64_t start = 1; start <= 6; ++start) {
      for (uint64_t end = start; end <= 7; ++end) {
        const ListedFile page[]{{small(start, end), 1, 999}};
        const ListedFile* best = nullptr;
        for (const auto& item : covers) {
          if (item.file.start <= start && item.file.end >= end &&
              (!best || item.lastModifiedUnixMs < best->lastModifiedUnixMs)) best = &item;
        }
        auto result = coveredFiles(page, t1, state);
        check(best ? result.size() == 1 && result[0].replacement.file == best->file &&
            result[0].replacement.pageDateUnixMs == best->pageDateUnixMs : result.empty(),
            "wrong earliest full cover across pages");
      }
    }
  } while (std::next_permutation(order.begin(), order.end()));
}

// The physical file can still be needed for its prefix after its end has
// ceased to be a restore point. Both callers use the same listing evidence.
void jointCoverage() {
  using enum Retention;
  auto decide = [](const File& victim, ReplacementFiles replacements,
                    std::vector<File> cuts = {}, uint64_t period = 100) {
    CoverageState state{{}, {}, std::move(cuts), {}, std::move(replacements)};
    state.retentionMs = period;
    const ListedFile page[]{{victim, 1, 999}};
    auto proofs = coveredFiles(page, t3, state);
    check(proofs.size() <= 1, "duplicate coverage result");
    return proofs.empty() ? Covered{victim, {}} : proofs.front();
  };
  const auto late = small(64, 65);
  auto left = ListedFile{merge(1, 64), 10, 110};
  auto right = ListedFile{merge(65, 128), 20, 120};
  for (auto [a, b] : {std::pair{119, 119}, {120, 120}, {121, 121}, {109, 120}, {110, 119}}) {
    left.pageDateUnixMs = a;
    right.pageDateUnixMs = b;
    for (bool reverse : {false, true}) {
      auto evidence = reverse ? ReplacementFiles{right, left} : ReplacementFiles{left, right};
      auto proof = decide(late, evidence);
      check(proof.range == (a >= 110 && b >= 120 ? EXPIRED : KEPT), "incorrect joint expiry");
      check(proof.endpoint == (b >= 120 ? EXPIRED : KEPT) && proof.replacement.file == right.file,
          "late log revived its expired endpoint");
      check(proof.contributors.size() == 2 && proof.contributors[0].file == left.file &&
          proof.contributors[0].pageDateUnixMs == left.pageDateUnixMs &&
          proof.contributors[1].file == right.file &&
          proof.contributors[1].pageDateUnixMs == right.pageDateUnixMs, "mixed contributor clocks");
      check(decide(small(65, 65), evidence).range == proof.endpoint, "expiry depended on batching");
    }
  }
  right.pageDateUnixMs = 120;
  auto gap = decide(small(63, 65), {{merge(1, 63), 10, 110}, right});
  check(gap.range == KEPT && gap.endpoint == EXPIRED, "one-position hole allowed deletion");
  check(decide(late, {right}).range == KEPT, "missing first position");
  check(decide(late, {left}).endpoint == KEPT, "missing last position");
  auto excluded = decide(late, {left, right}, {cut(100, t2)});
  check(excluded.endpoint == KEPT && excluded.contributors.empty(), "excluded merge supplied end");
  auto fenced = decide(late, {left, right, {image(100, t2), 30, 120}});
  check(fenced.range == KEPT && fenced.endpoint == KEPT, "excluded merge beat a young snapshot");
  auto overlap = decide(small(63, 66), {{merge(1, 65), 10, 110}, right});
  check(overlap.range == EXPIRED && overlap.contributors.size() == 2, "overlap failed to join");
  auto replaced = decide(late, {{image(64), 30, 130}, right});
  check(replaced.range == EXPIRED && replaced.contributors.size() == 2 &&
      replaced.contributors.front().file == image(64), "snapshot lost the expired prefix");
  for (auto bad : {ListedFile{left.file, 0, 110}, ListedFile{left.file, 10, 0},
                   ListedFile{left.file, 10, 9}}) {
    auto unknown = decide(late, {bad, right});
    check(unknown.range == UNKNOWN && unknown.endpoint == EXPIRED, "untrusted prefix clock");
    auto last = decide(small(64, 64), {bad, {image(99), 30, 120}});
    check(last.endpoint == UNKNOWN && last.range == UNKNOWN, "unproven end was offered");
    check(decide(small(64, 64), {bad, {image(99), 30, 130}}).range == EXPIRED,
        "independent expiry proof ignored");
  }
  auto nested = decide(small(1, 9), {{merge(1, 9), 20, 120}, {merge(2, 8), 10, 110},
      {merge(3, 7), 5, 105}});
  check(nested.range == EXPIRED && nested.contributors.size() == 3 &&
      nested.replacement.file == merge(1, 9), "lost or repeated nested proof");
  auto max = decide(small(UINT64_MAX - 1, UINT64_MAX), {{image(UINT64_MAX - 1), 1, 101},
      {merge(UINT64_MAX, UINT64_MAX), 2, 102}});
  check(max.range == EXPIRED && max.contributors.size() == 2, "last position overflow");
  check(decide(late, {left, {right.file, 20, 20}}, {}, 0).range == EXPIRED, "zero retention");
  check(decide(merge(64, 65), {left, right}).range == KEPT, "merges retired a merge");
  check(decide(image(65), {{image(65, t2), 10, 110}}).endpoint == KEPT, "same-end snapshot retired");
  auto prior = decide(image(65), {{image(66), 10, 109}, {image(90), 20, 120}});
  check(prior.range == EXPIRED && prior.contributors.size() == 1 &&
      prior.replacement.file == image(90), "aged snapshot hidden by an early listing");
  auto before = decide(merge(64, 65), {{image(65), 10, 109}});
  check(before.range == KEPT && before.endpoint == KEPT, "early snapshot retired merge");
  auto current = cut(100, t3, t1);
  CoverageState sweep{{}, {}, {current, cut(1, t1)}, ListedFile{current}, {left, right}};
  sweep.retentionMs = 100;
  const ListedFile cuts[]{{cut(2, t2), 0, 0}};
  const ListedFile logs[]{{late, 0, 0}};
  auto off = coveredFiles(cuts, t3, sweep);
  check(off.size() == 1 && off.front().outsideChain && off.front().range == EXPIRED &&
      off.front().contributors.front().file == current, "outside cut waited for age");
  check(coveredFiles(logs, t3, sweep).empty(), "ignored higher cut on next page");
  sweep.cutChain.clear();
  sweep.cursor.reset();
  check(coveredFiles(logs, t3, sweep).front().range == EXPIRED, "reset retained old boundaries");
  sweep.replacements.begin()->pageDateUnixMs = 109;
  sweep.cursor.reset();
  check(coveredFiles(logs, t3, sweep).front().range == KEPT, "stale contributor after refresh");
  sweep.cutChain = {current, cut(1, t2)};
  sweep.cursor.reset();
  try {
    coveredFiles(logs, t3, sweep);
  } catch (const std::invalid_argument&) {
    return;
  }
  check(false, "invalid chain treated as a retained point");
}

// A delayed snapshot or merge can become part of a later replay. It
// cannot make an expired point available again. The extending merge alone
// never authorizes deleting either kind of file.
void delayedEndpoints() {
  using enum Retention;
  const auto head = cut(129, t2);
  auto checkEnd = [&](File late, ReplacementFiles replacements) {
    const ListedFile victim[]{{late, 121, 121}};
    std::vector<ListedFile> all(replacements.begin(), replacements.end());
    all.push_back(victim[0]);
    auto query = [&](std::span<const ListedFile> page, bool scoped) {
      CoverageState state{{}, {}, {head}};
      state.retentionMs = 100;
      if (scoped) state.replacements = ReplacementFiles::forPage(page);
      for (const auto& evidence : all) state.replacements.push_back(evidence);
      for (const auto& decision : coveredFiles(page, t2, state)) {
        if (decision.obsolete == late) return decision;
      }
      return Covered{late, {}};
    };
    auto full = query(all, false), single = query(victim, true);
    check(full.endpoint == single.endpoint && full.range == single.range &&
        full.replacement.file == single.replacement.file &&
        std::ranges::equal(full.contributors, single.contributors, {}, &ListedFile::file, &ListedFile::file),
        "scoped and complete endpoint queries disagree");
    return single;
  };
  const ListedFile aged{merge(1, 128, t2), 20, 120};
  for (auto late : {image(65), merge(1, 65)}) {
    auto before = checkEnd(late, {{aged.file, 20, 119}});
    check(before.range == KEPT && before.endpoint == KEPT, "premature loss of delayed point");
    auto proof = checkEnd(late, {aged});
    check(proof.endpoint == EXPIRED, "late snapshot or merge reopened expired point");
    check(proof.range == KEPT && proof.contributors.empty(), "endpoint authorized physical removal");
    check(checkEnd(late, {{merge(65, 128, t2), 20, 120}}).endpoint == EXPIRED,
        "omitted replacement starting at endpoint");
    check(checkEnd(late, {{merge(66, 128, t2), 20, 120}}).endpoint == KEPT,
        "replacement starting after endpoint");
    check(checkEnd(late, {{merge(1, 65, t2), 1, 200}}).endpoint == KEPT,
        "equal-end merge expired a point");
    check(checkEnd(late, {{merge(1, 65, t2), 1, 200}, aged}).endpoint == EXPIRED,
        "older equal-end merge masked a spanning merge");
    check(checkEnd(late, {{image(128, t2), 20, 120}}).endpoint == EXPIRED,
        "spanning snapshot missed a point");
    check(checkEnd(late, {{merge(1, 130), 1, 200}}).endpoint == KEPT,
        "excluded replacement expired a point");
    check(checkEnd(late, {{aged.file, 20, 0}}).endpoint == UNKNOWN, "missing endpoint clock");
    auto separate = checkEnd(late, {{image(128, t2), 50, 120}, aged});
    check(separate.range == KEPT && separate.endpoint == EXPIRED &&
        separate.contributors.size() == 1 && separate.contributors[0].file == image(128, t2),
        "aged endpoint replaced physical snapshot evidence");
    check(read({late, head, aged.file}).through == 128, "late file changed the live history");
  }
  check(checkEnd(aged.file, {{image(65), 1, 200}}).endpoint == KEPT,
      "lost final replay point");
  const ListedFile page[]{{image(65), 121, 121}};
  CoverageState state{};
  state.retentionMs = 100;
  state.replacements = ReplacementFiles::forPage(page);
  state.replacements.push_back(aged);
  const ListedFile outside[]{{merge(1, 66), 121, 121}};
  try {
    coveredFiles(outside, t2, state);
  } catch (const std::invalid_argument&) {
    return;
  }
  check(false, "point outside scoped endpoint evidence accepted");
}

// Independent oracle over six positions. Each of four replacements can be
// absent, young, expired or undated. Query each interval on its own page.
void jointModel() {
  using enum Retention;
  const std::array candidates{image(2), merge(2, 3), merge(4, 5), merge(3, 6)};
  for (unsigned mask = 0; mask < 256; ++mask) {
    CoverageState state{};
    state.retentionMs = 100;
    for (size_t i = 0; i < candidates.size(); ++i) {
      unsigned clock = (mask >> (2 * i)) & 3;
      if (clock) state.replacements.push_back({candidates[i], 10, clock == 1 ? 109u : clock == 2 ? 110u : 0u});
    }
    for (uint64_t start = 1; start <= 6; ++start) {
      auto range = EXPIRED;
      for (auto end = start; end <= 6; ++end) {
        auto endpoint = KEPT;
        for (const auto& item : state.replacements) {
          if (item.file.start > end || item.file.end < end) continue;
          if (item.pageDateUnixMs == 110) endpoint = EXPIRED;
          if (!item.pageDateUnixMs && endpoint != EXPIRED) endpoint = UNKNOWN;
        }
        if (endpoint == KEPT) range = KEPT;
        if (endpoint == UNKNOWN && range != KEPT) range = UNKNOWN;
        const ListedFile page[]{{small(start, end), 1, 999}};
        auto proofs = coveredFiles(page, t1, state);
        if (proofs.empty()) {
          check(endpoint == KEPT && range == KEPT, "joint model missed an endpoint");
          continue;
        }
        auto& proof = proofs.front();
        check(proof.range == range && proof.endpoint == endpoint, "joint model disagreed");
        if (range == EXPIRED) {
          for (auto position = start; position <= end; ++position) {
            check(std::any_of(proof.contributors.begin(), proof.contributors.end(), [&](const auto& item) {
              return item.pageDateUnixMs == 110 && item.file.start <= position && item.file.end >= position;
            }), "proof missed an expired position");
          }
        }
      }
    }
  }
}

// Each commit writes one distinct page. The fake store keeps the writer's
// complete image at the file's end. Applying a log copies only its changed
// pages, so a stale branch or skipped position changes the replayed bytes.
using Bucket = std::map<std::string, std::string>;

uint64_t checksum(std::string_view pages) {
  uint64_t value = 0;
  for (char page : pages) value = value * 256 + page;
  return value;
}

struct Model {
  std::set<std::vector<std::string>> listings;
  std::set<Bucket> visited;

  void replay(const Bucket& bucket, const std::string& expected) {
    auto planner = newPlanner();
    std::vector<std::string> names;
    for (auto& [name, body] : bucket) {
      names.push_back(name);
      const std::string_view page[]{name, "future"};
      planner->add(page);
    }
    const auto inserted = listings.insert(std::move(names)).second;
    auto result = planner->finish();
    check(std::holds_alternative<ReadPlan>(result), "legal publication history failed");
    auto& plan = std::get<ReadPlan>(result);
    if (inserted) {
      auto repeated = newPlanner();
      for (bool logs : {false, true}) {
        if (logs) repeated->beginLogs();
        for (const auto& [name, body] : bucket) {
          if ((name.starts_with("log0-") || name.starts_with("log1-")) != logs) continue;
          const std::string_view page[]{name, "future"};
          repeated->add(page);
        }
      }
      auto other = std::get<ReadPlan>(repeated->finish());
      check(other.snapshot == plan.snapshot && other.logs == plan.logs && other.through == plan.through &&
          other.cutChain == plan.cutChain && other.outsideChain == plan.outsideChain &&
          std::is_permutation(plan.excluded.begin(), plan.excluded.end(),
              other.excluded.begin(), other.excluded.end(), [](const Excluded& a, const Excluded& b) {
            return a.file == b.file && a.boundary == b.boundary;
          }), "boundary pass changed the selected history or its exclusions");
    }
    std::string pages;
    auto error = verify(plan, [&](const File& file) {
      const auto& image = bucket.at(fileName(file));
      auto before = image.substr(0, file.start - 1);
      pages.replace(before.size(), std::string::npos, image, before.size());
      return Verification{true, checksum(before), checksum(image), checksum(pages)};
    });
    check(!error && pages == expected && plan.through == expected.size(), "writer and replay disagree");
  }

  // Freeze a takeover at every reachable compaction state. One owner
  // request, one partner holding AB and one already authorized deletion
  // may arrive in any order relative to the successor's first write.
  void takeover(Bucket bucket, const std::string& prefix, const File& pending, std::optional<File> remove) {
    auto previous = !prefix.empty() && bucket.contains(fileName(cut(1, t1))) ? std::optional(t1) : std::nullopt;
    auto start = prefix.size() + 1;
    bucket[fileName(cut(start, t2, previous))] = {};
    replay(bucket, prefix);
    std::array order{0, 1, 2, 3};
    do {
      auto directory = bucket;
      auto visible = prefix;
      for (int action : order) {
        switch (action) {
          case 0: directory.emplace(fileName(pending), std::string("AB", pending.end)); break;
          case 1: directory.emplace(fileName(small(1, 2)), "AB"); break;
          case 2: if (remove) directory.erase(fileName(*remove)); break;
          case 3:
            visible += 'C';
            directory.emplace(fileName(small(start, start, t2)), visible);
            break;
        }
        replay(directory, visible);
      }
    } while (std::next_permutation(order.begin(), order.end()));
  }

  // Two local commits. Explore every enabled create and delete, including
  // recreation by a partner. Revisiting a directory enables the same moves.
  void compact(const Bucket& bucket, const std::string& visible) {
    if (!visited.insert(bucket).second) return;
    replay(bucket, visible);
    auto has = [&](File file) { return bucket.contains(fileName(file)); };
    auto first = small(1, 1), second = small(2, 2), both = small(1, 2);
    auto combined = merge(1, 2), early = image(1), full = image(2), marker = cut(1, t1);
    std::vector<File> writes{first, both, full};
    if (!has(full)) writes.push_back(early);
    if (!visible.empty()) writes.push_back(second);
    if (has(first) && has(second)) writes.push_back(combined);

    std::vector<File> deletes;
    for (auto file : {first, second, both, combined, early, marker}) {
      if (!has(file)) continue;
      if (has(full) || (has(early) && (file == first || file == marker)) ||
          (has(combined) && file.kind == File::SMALL_LOG)) deletes.push_back(file);
    }
    // Compare the whole deletion set with the writer's table before
    // choosing any one deletion. The two file kinds sort separately.
    CoverageState state{};
    for (auto file : {combined, early, full}) {
      if (has(file)) state.replacements.push_back({file, 1, 2});
    }
    std::vector<ListedFile> page;
    for (const auto& entry : bucket) page.push_back({*parseFileName(entry.first), 1, 2});
    auto covered = coveredFiles(page, t1, state);
    check(covered.size() == deletes.size(), "wrong number of deletable files");
    for (auto file : deletes) {
      check(std::ranges::count(covered, file, &Covered::obsolete) == 1, "wrong deletion set");
    }

    // Break a reachable listing deliberately. Losing the only prefix
    // leaves the second log stranded. A second cut always fails the read.
    if (has(first) && has(second) && !has(both) && !has(combined) && !has(early) && !has(full)) {
      std::vector<File> damaged;
      for (const auto& entry : page) {
        if (entry.file != first) damaged.push_back(entry.file);
      }
      auto failure = std::get<ReadFailure>(scan(damaged));
      check(failure.reason == ReadFailure::GAP && failure.through == 0 && failure.file == second,
          "lost prefix did not stop replay");
    }
    if (has(marker)) {
      std::vector<File> files{cut(2, t1)};
      for (const auto& entry : page) files.push_back(entry.file);
      check(std::get<ReadFailure>(scan(files)).reason == ReadFailure::DUPLICATE_CUT,
          "ambiguous writer history");
    }

    for (auto file : writes) {
      if (has(file)) continue;
      auto next = bucket;
      auto pages = std::string("AB", file.end);
      next.emplace(fileName(file), pages);
      compact(next, pages.size() > visible.size() ? pages : visible);
    }
    for (auto file : deletes) {
      auto next = bucket;
      next.erase(fileName(file));
      compact(next, visible);
    }
    for (auto write : writes) {
      if (deletes.empty()) takeover(bucket, visible, write, {});
      for (auto remove : deletes) takeover(bucket, visible, write, remove);
    }

    // Also open two successors over each compaction state. The partner
    // may still deliver AB before, between or after either owner's cuts.
    State s;
    s.bucket = bucket;
    s.visible = visible;
    if (has(marker)) s.owners[0].sent = marker;
    s.owners[0].mayUpload = true;
    handoffs(s);
  }

  struct Owner {
    std::string prefix;
    std::optional<File> sent;
    bool mayUpload = false, repeated = false;
  };
  struct State {
    Bucket bucket;
    std::array<Owner, 3> owners;
    std::string visible;
    unsigned current = 0, serving = 0;
  };

  // Each successor has one commit. A new process lists before it sends
  // its fixed cut. It may be replaced before the create arrives. A change
  // of partners by the same process first uploads all its records.
  void handoffs(const State& s) {
    replay(s.bucket, s.visible);
    for (unsigned i = 0; i <= s.current; ++i) {
      auto& writer = s.owners[i];
      if (writer.sent && !s.bucket.contains(fileName(*writer.sent))) {
        auto next = s;
        next.bucket.emplace(fileName(*writer.sent), "");
        if (i == s.current) next.owners[i].mayUpload = true;
        if (i > s.serving) {
          next.serving = i;
          next.visible = writer.prefix;
        }
        handoffs(next);
      } else if (writer.sent && i && !writer.repeated) {
        // Lost answer: repeat the exact create, even after other arrivals.
        auto next = s;
        next.owners[i].repeated = true;
        next.bucket.emplace(fileName(*writer.sent), "");
        handoffs(next);
      }
      if (!writer.mayUpload) continue;
      auto pos = writer.prefix.size() + 1;
      auto pages = i == 0 ? std::string("AB") : writer.prefix + char('B' + i);
      auto name = fileName(small(pos, pages.size(), i + 1));
      if (!s.bucket.contains(name)) {
        auto next = s;
        next.bucket.emplace(name, pages);
        if (i == s.serving) next.visible = pages;
        handoffs(next);
      }
    }
    if (s.current == 2) return;
    auto next = s;
    auto i = ++next.current;
    auto& owner = next.owners[i];
    owner.prefix = s.visible;
    auto last = s.current == 0 ? 2 : s.owners[s.current].prefix.size() + 1;
    if (s.serving == s.current && s.visible.size() == last) {
      next.serving = i;
      owner.mayUpload = true;
      handoffs(next);
      owner.mayUpload = false;
      next.serving = s.serving;
    }
    std::optional<Term> previous;
    for (unsigned j = 0; j < i; ++j) {
      auto& prior = s.owners[j].sent;
      if (prior && prior->start <= s.visible.size() && s.bucket.contains(fileName(*prior)))
        previous = prior->term;
    }
    owner.sent = cut(s.visible.size() + 1, i + 1, previous);
    handoffs(next);
  }
};

void delayedSnapshotCut() {
  const Term t4{4}, t5{5};
  const auto first = cut(1, t1), delayed = cut(1, t2), log = small(1, 2);
  check(read({first}).through == 0, "second owner did not start empty");
  auto prior = read({first, log});
  auto stalled = cut(prior.through + 1, t3, prior.cutChain.front().term);
  check(stalled.start == 3 && read({first, delayed, log}).through == 0, "wrong stalled opening");
  const auto fourth = cut(1, t4), snapshot = image(1, t4);
  auto plan = read({first, delayed, log, fourth, small(1, 1, t4), snapshot});
  check(plan.snapshot == snapshot && plan.through == 1, "fourth owner's history");
  // T4 retires all three visible cuts. T3's create arrives afterwards.
  for (int pass = 0; pass < 2; ++pass) {
    auto after = read({stalled, log, snapshot});
    check(after.snapshot == snapshot && after.through == 1 && after.cutChain.empty(),
        "late cut beyond higher snapshot demanded lost history");
  }
  check(std::get<ReadFailure>(scan({snapshot, stalled, cut(4, t3)})).reason ==
      ReadFailure::DUPLICATE_CUT, "masked duplicate cut accepted");

  // An excluded marker need not have named the new head. Once a
  // surviving head is found, do not restart below its zero link.
  const auto survivor = cut(1, t2);
  auto restart = read({stalled, snapshot, survivor, first});
  check(restart.cutChain == std::vector{survivor} &&
      restart.outsideChain == std::vector{stalled, first}, "wrong head after excluded cut");

  // The cut at 4 names T1, but the snapshot through 2 excludes that
  // cut. T2 survives independently and its zero link leaves T1 outside.
  const auto high = cut(4, t3, t1), head = cut(2, t2), later = image(2, t4);
  auto surviving = read({first, high, head, later});
  check(surviving.cutChain == std::vector{head} &&
      surviving.outsideChain == std::vector{high, first} && surviving.through == 2,
      "followed an excluded head or opened a second chain");

  // T5 saw T4 before the old delete landed. T3 starts too late to be
  // linked under T5 even if the missing T4 cut is recreated.
  const auto fifth = cut(2, t5, t4);
  plan = read({snapshot, stalled, fifth});
  check(plan.cutChain == std::vector{fifth} && plan.outsideChain == std::vector{stalled},
      "stalled cut found in successor chain");
  CoverageState state{ListedFile{snapshot, 1, 2}, {}, plan.cutChain, ListedFile{fifth}};
  const ListedFile page[]{{stalled, 1, 2}};
  auto result = coveredFiles(page, t5, state);
  check(result.size() == 1 && result.front().outsideChain && result.front().replacement.file == fifth,
      "impossible predecessor kept behind a missing link");
  const ListedFile earlier[]{{cut(1, t3), 1, 2}, {cut(1, t4), 1, 2}};
  CoverageState tight{{}, {}, {fifth}, ListedFile{fifth}};
  auto outside = coveredFiles(earlier, t5, tight);
  check(outside.size() == 1 && outside.front().obsolete == earlier[0].file &&
      outside.front().outsideChain, "no space for missing predecessor");
}

void singlePublication() {
  const ListedFile current{image(8, t2), 6, 9};
  const ListedFile page[]{{small(2, 2, t2), 1, 9}, {merge(1, 3), 1, 9}, {image(1, t2), 4, 9}};
  CoverageState state{current};
  auto result = coveredFiles(page, t2, state);
  check(result.size() == 3 && result.front().replacement.file == current.file &&
      result.front().replacement.lastModifiedUnixMs == 6, "single publication trusted an excluded merge");
  CoverageState both{current, page[1]};
  both.retentionMs = 7;
  bool rejected = false;
  try {
    coveredFiles(page, t2, both);
  } catch (const std::invalid_argument&) {
    rejected = true;
  }
  check(rejected, "two publication slots bypassed an earlier snapshot");
  both.replacements = {current, page[1], page[2]};
  result = coveredFiles(page, t2, both);
  check(!result.empty() && result.front().replacement.file == current.file &&
      result.front().range == Retention::KEPT, "early deletion using an excluded merge");
}

// Two passes replay the same captured names. The first pass fixes every
// line before deciding whether an old log can be omitted without a trace.
void interruptedCleanup() {
  auto add = [](ReadPlanner& planner, const File& file) {
    auto name = fileName(file);
    std::string_view page[]{name};
    planner.add(page);
  };
  constexpr uint64_t last = 2 * MAX_PLANNING_RECORDS;
  auto old = newPlanner(), again = newPlanner(), excluded = newPlanner();
  std::vector<ListedFile> page;
  size_t retired = 0, peak = 0;
  add(*again, image(last));
  again->beginLogs();
  for (uint64_t i = 1; i <= last; i += 2) {
    add(*old, small(i, i));
    add(*again, small(i, i));
    add(*excluded, small(i, i));
    page.push_back({small(i, i), 1, 2});
    if (page.size() < 1000 && i != last - 1) continue;
    CoverageState state{};
    state.retentionMs = 100;
    state.replacements = ReplacementFiles::forPage(page);
    state.replacements.push_back({image(last), 20, 120});
    for (const auto& proof : coveredFiles(page, t1, state)) {
      check(proof.range == Retention::EXPIRED && proof.endpoint == Retention::EXPIRED &&
          proof.replacement.file == image(last), "odd log survived aged snapshot");
      ++retired;
    }
    peak = std::max(peak, state.cursor->peakWorkingRecords);
    page.clear();
  }
  check(retired == MAX_PLANNING_RECORDS && peak == 3005, "unfinished interrupted sweep");
  add(*excluded, image(1, t2));
  add(*excluded, image(last, t2));
  check(std::get<ReadFailure>(excluded->finish()).reason == ReadFailure::LIMIT,
      "summary hid exclusions behind a snapshot");
  add(*old, image(last));
  auto one = std::get<ReadPlan>(old->finish());
  auto two = std::get<ReadPlan>(again->finish());
  check(one.through == last && one.logs.empty() && two.through == last && two.logs.empty(),
      "interrupted even-log deletion blocked takeover");
  check(one.peakBufferedRecords == MAX_PLANNING_RECORDS && two.peakBufferedRecords == 1 &&
      two.peakWorkingRecords == 3, "covered logs retained in log pass");
  std::cout << MAX_PLANNING_RECORDS << " odd logs plus snapshot, peak " << one.peakWorkingRecords
            << " records in one pass, " << two.peakWorkingRecords << " in two passes, " << peak << " in coverage\n";

  auto exact = newPlanner(), uncertain = newPlanner();
  add(*exact, image(last - 2));
  exact->beginLogs();
  for (uint64_t i = 1; i <= last; i += 2) {
    add(*exact, small(i, i));
    add(*uncertain, small(i, i));
  }
  add(*uncertain, image(last - 2));
  check(std::get<ReadFailure>(uncertain->finish()).reason == ReadFailure::LIMIT,
      "summary dropped a live tail");
  auto tail = std::get<ReadPlan>(exact->finish());
  check(tail.logs == std::vector{small(last - 1, last - 1)} && tail.peakWorkingRecords == 6,
      "log pass lost the exact tail or queue peak");

  auto partial = newPlanner();
  for (auto file : {image(2, t2), image(4, t2), cut(5, t3)}) add(*partial, file);
  partial->beginLogs();
  for (auto file : {small(1, 2), small(2, 3), merge(1, 4, t2), small(5, 6, t3)}) add(*partial, file);
  auto plan = std::get<ReadPlan>(partial->finish());
  check(plan.through == 6 && plan.logs == std::vector{small(5, 6, t3)} && plan.excluded.size() == 1 &&
      plan.excluded[0].file == small(2, 3) && plan.excluded[0].boundary == image(2, t2),
      "log pass hid an exclusion behind the selected snapshot");
  auto invalid = [](auto f) {
    try {
      f();
      return false;
    } catch (const std::invalid_argument&) {
      return true;
    }
  };
  auto duplicate = newPlanner();
  add(*duplicate, cut(1, t2));
  add(*duplicate, cut(2, t2));
  duplicate->beginLogs();
  check(std::get<ReadFailure>(duplicate->finish()).reason == ReadFailure::DUPLICATE_CUT,
      "lost boundary pass error");
  auto mixed = newPlanner();
  add(*mixed, small(1, 1));
  check(invalid([&]() { mixed->beginLogs(); }), "log slipped into boundary pass");
  auto twice = newPlanner();
  twice->beginLogs();
  check(invalid([&]() { twice->beginLogs(); }), "began another log pass");
  check(invalid([&]() { add(*twice, image(1)); }), "late boundary accepted in log pass");
}

// A page of merged logs has only snapshot witnesses. Replay every
// replacement for each page without ever storing the whole directory.
void largeSweep() {
  constexpr uint64_t n = MAX_PLANNING_RECORDS;
  auto one = newPlanner(), two = newPlanner();
  const auto snapshot = fileName(image(n));
  const std::string_view last[]{snapshot};
  two->add(last);
  two->beginLogs();
  auto collect = [&](std::span<const ListedFile> victims) {
    CoverageState state{};
    state.retentionMs = 100;
    state.replacements = ReplacementFiles::forPage(victims);
    for (uint64_t i = 1; i <= n; ++i) state.replacements.push_back({merge(i, i), 10, 110});
    state.replacements.push_back({image(n), 20, 120});
    return state;
  };
  size_t retired = 0, peak = 0;
  std::vector<ListedFile> page;
  for (uint64_t i = 1; i <= n; ++i) {
    auto name = fileName(merge(i, i));
    const std::string_view part[]{name};
    one->add(part);
    two->add(part);
    page.push_back({merge(i, i), 10, 110});
    if (page.size() < 1000 && i != n) continue;
    auto state = collect(page);
    check(state.replacements.size() == 1, "unrelated merges retained");
    auto decisions = coveredFiles(page, t1, state);
    for (const auto& item : decisions) {
      check(item.range == Retention::EXPIRED &&
          item.endpoint == Retention::EXPIRED &&
          item.contributors.size() == 1 && item.replacement.file == image(n), "wrong paged expiry");
    }
    retired += decisions.size();
    peak = std::max(peak, state.cursor->peakWorkingRecords);
    page.clear();
  }
  one->add(last);
  for (auto* planner : {one.get(), two.get()}) {
    auto plan = std::get<ReadPlan>(planner->finish());
    check(plan.through == n && plan.logs.empty() && plan.peakWorkingRecords == 3,
        "merge directory failed to open from its snapshot");
  }
  check(retired == n && peak == 3004, "incomplete paged sweep or missing evidence peak");
  std::cout << retired << " retired merges, peak " << peak << " records including page and indexes\n";

  const ListedFile late[]{{small(64, 65), 0, 0}};
  auto state = collect(late);
  auto proof = coveredFiles(late, t1, state);
  check(state.replacements.size() == 3 && proof.size() == 1 &&
      proof[0].contributors.size() == 2 && proof[0].range == Retention::EXPIRED &&
      proof[0].replacement.file == merge(65, 65), "lost covering merges in bounded scan");
  auto reject = [](auto& page, auto& state) {
    try {
      coveredFiles(page, t1, state);
      return false;
    } catch (const std::invalid_argument&) {
      return true;
    }
  };
  const ListedFile other[]{{small(63, 65), 0, 0}};
  check(reject(other, state), "out-of-scope victim used incomplete evidence");
  auto high = collect(late);
  high.replacements.push_back({merge(1, 10, t2), 1, 120});
  check(reject(late, high), "skipped higher owner");
  CoverageState scoped{ListedFile{image(100), 1, 120}};
  scoped.retentionMs = 100;
  scoped.replacements = ReplacementFiles::forPage(late);
  scoped.replacements.push_back({merge(1, 60), 1, 120});
  check(coveredFiles(late, t1, scoped).empty(), "empty scope used incidental publication");
}

void compactSelection() {
  auto add = [](ReadPlanner& planner, File file) {
    auto name = fileName(file);
    const std::string_view page[]{name};
    planner.add(page);
  };
  constexpr uint64_t n = MAX_PLANNING_RECORDS;
  for (bool passes : {false, true}) {
    auto logs = newPlanner(), snapshots = newPlanner();
    if (passes) logs->beginLogs();
    for (uint64_t i = 1; i <= n; ++i) {
      add(*logs, small(i, i));
      add(*snapshots, image(i, t2));
    }
    add(*logs, merge(1, n));
    auto chosen = std::get<ReadPlan>(logs->finish());
    check(chosen.logs == std::vector{merge(1, n)} && chosen.through == n &&
        chosen.peakWorkingRecords == 7, "small logs expanded under winning merge");
    add(*snapshots, image(n + 1, t2));
    if (passes) snapshots->beginLogs();
    auto images = std::get<ReadPlan>(snapshots->finish());
    check(images.snapshot == image(n + 1, t2) && images.peakWorkingRecords == (passes ? 3u : 2u),
        "snapshot-only scan exceeded working set");
  }
  auto fences = newPlanner();
  add(*fences, image(1, t2));
  for (uint64_t i = n + 1; i >= 3; --i) add(*fences, image(i, t2));
  add(*fences, image(2, t2));
  fences->beginLogs();
  add(*fences, small(1, 2));
  auto compact = std::get<ReadPlan>(fences->finish());
  check(compact.snapshot == image(n + 1, t2) && compact.excluded.size() == 1 &&
      compact.excluded[0].boundary == image(1, t2), "snapshot extrema lost during compaction");
  auto crossed = newPlanner();
  for (uint64_t i = 1; i <= n + 1; ++i) add(*crossed, image(i));
  add(*crossed, image(n, t2));
  auto reported = std::get<ReadPlan>(crossed->finish());
  check(reported.snapshot == image(n, t2) && reported.excluded.size() == 1 &&
      reported.excluded.front().file == image(n + 1), "lost excluded end of snapshot run");
  auto hidden = newPlanner();
  auto feed = [&] {
    for (uint64_t i = 1; i <= n; ++i) add(*hidden, image(i * 2));
    add(*hidden, image(n, t2));
  };
  feed();
  while (hidden->repeat()) feed();
  auto sparse = std::get<ReadPlan>(hidden->finish());
  check(sparse.excluded.size() == n / 2 && sparse.through == n && sparse.snapshot == image(n, t2),
      "hidden snapshot exclusion or wrong equal-end snapshot");
  for (size_t i = 0; i < sparse.excluded.size(); ++i)
    check(sparse.excluded[i].file == image(n + 2 * (i + 1)), "invented an irregular snapshot");

  auto crossing = read({small(1, 4), small(5, 8), small(9, 12), cut(7, t2), small(5, 6, t2)});
  check(crossing.logs == std::vector{small(1, 4), small(5, 6, t2)} && crossing.excluded.size() == 2 &&
      crossing.excluded[0].file == small(5, 8), "partial run crossed cut");
  auto leap = read({small(1, 2), small(3, 4), small(5, 6), merge(1, 5)});
  check(leap.logs == std::vector{merge(1, 5), small(5, 6)}, "skipped live end of run");
  auto excluded = newPlanner();
  add(*excluded, cut(1, t2));
  for (uint64_t i = 1; i <= n + 1; ++i) add(*excluded, small(i, i));
  check(std::get<ReadFailure>(excluded->finish()).reason == ReadFailure::LIMIT,
      "unbounded exclusion report");
  auto tooMany = newPlanner();
  for (uint64_t i = 1; i <= n + 1; ++i) add(*tooMany, image(i));
  add(*tooMany, cut(1, t2));
  check(std::get<ReadFailure>(tooMany->finish()).reason == ReadFailure::LIMIT,
      "unbounded snapshot exclusions");
  std::cout << n << " small logs under one merge, peak 7 records, " << n + 1
            << " consecutive snapshots, peak 2 or 3\n";
}

// The caller owns this capture. The planner borrows one relative name
// at a time and never sees a new listing between passes.
void repeatedPlanning() {
  constexpr uint64_t n = MAX_PLANNING_RECORDS;
  std::vector<File> capture;
  auto resolve = [&](bool split, size_t windows = 0) {
    auto planner = newPlanner();
    auto feed = [&](int group) {
      for (const auto& file : capture) {
        bool log = file.kind == File::MERGED_LOG || file.kind == File::SMALL_LOG;
        if (group >= 0 && group != log) continue;
        auto name = fileName(file);
        const std::string_view page[]{name};
        planner->add(page);
      }
    };
    if (split) {
      feed(0);
      planner->beginLogs();
    }
    feed(split ? 1 : -1);
    size_t passes = 0;
    while (planner->repeat()) {
      check(++passes <= 6, "unbounded passes on short replay");
      feed(-1);
    }
    // Each boundary pass has a matching name pass. These short plans
    // need exactly one final log selection pass, even with no live tail.
    if (windows) check(passes == 2 * windows + 1, "incorrect number of boundary and name passes");
    return planner->finish();
  };
  uint64_t end = 0;
  for (uint64_t i = 0; i < n; ++i) {
    auto start = end + 1;
    end = start + i % 2;
    capture.push_back(small(start, end));
  }
  capture.push_back(merge(1, end));
  for (bool split : {false, true}) {
    auto plan = std::get<ReadPlan>(resolve(split));
    check(plan.logs == std::vector{merge(1, end)} && plan.through == end &&
        plan.peakBufferedRecords == n && plan.peakWorkingRecords <= 3 * n + 1,
        "irregular history failed to select the covering merge");
    if (split) std::cout << n << " irregular logs under one merge, peak " << plan.peakWorkingRecords << " records\n";
  }
  capture.push_back(image(end));
  capture.push_back(image(end, t2));
  for (bool split : {false, true}) {
    auto tied = std::get<ReadPlan>(resolve(split));
    check(tied.snapshot == image(end, t2) && tied.logs.empty() && tied.excluded.empty(),
        "snapshot tie depended on the planning mode");
  }
  capture.resize(n + 1);
  // Both alternatives land beyond the first window. After selecting the
  // short higher term, reconsider the overlap and prefer the exact join.
  capture.push_back(small(1, 1, t2));
  auto overlap = std::get<ReadPlan>(resolve(true));
  check(overlap.logs == std::vector{small(1, 1, t2), merge(1, end)},
      "short higher term dropped the remaining overlap");
  capture.push_back(small(2, end));
  auto exact = std::get<ReadPlan>(resolve(true));
  check(exact.logs == std::vector{small(1, 1, t2), small(2, end)}, "lost overflow overlap or exact join");
  capture.push_back(small(end + 2, end + 3));
  auto gap = std::get<ReadFailure>(resolve(false));
  check(gap.reason == ReadFailure::GAP && gap.through == end && gap.file == capture.back(),
      "missing gap in repeated planning");

  constexpr uint64_t lastOld = 2 * (n - 2);
  auto first = cut(1, t1), second = cut(lastOld - 1, t2, t1);
  capture = {first, second};
  for (uint64_t i = 1; i <= n - 2; ++i) capture.push_back(image(2 * i));
  capture.push_back(image(lastOld + 1, t2));
  for (bool split : {false, true}) {
    auto plan = std::get<ReadPlan>(resolve(split));
    check(plan.cutChain == std::vector{second, first} && plan.snapshot == capture.back() &&
        plan.excluded.size() == 1 && plan.excluded[0].file == image(lastOld) &&
        plan.excluded[0].boundary == second && plan.peakBufferedRecords == n,
        "delayed snapshot lost its exact exclusion");
    std::reverse(capture.begin(), capture.end());
    auto reversed = std::get<ReadPlan>(resolve(split));
    check(reversed.excluded.size() == 1 && reversed.excluded[0].file == image(lastOld) &&
        reversed.snapshot == plan.snapshot, "snapshot order decided the exclusions");
    std::reverse(capture.begin(), capture.end());
  }
  // The first boundary scan fills again after collapsing the T1
  // snapshots. T2's line, cut and image are live when that summary fails.
  for (uint64_t i = 1; i <= n - 4; ++i) capture.push_back(image(lastOld + 1 + i * 2, t2));
  auto retried = std::get<ReadPlan>(resolve(true));
  check(retried.snapshot == capture.back() && retried.excluded.size() == 1 &&
      retried.excluded[0].file == image(lastOld) && retried.peakWorkingRecords == n + 3,
      "discarded the peak of the failed boundary pass");
  std::cout << "failed boundary pass peak " << retried.peakWorkingRecords << " records\n";
  capture.resize(n + 1);
  capture.push_back(small(lastOld - 1, lastOld));
  capture.push_back(small(lastOld + 2, lastOld + 2, t2));
  auto tail = std::get<ReadPlan>(resolve(true));
  check(tail.excluded.size() == 2 && tail.excluded.back().file == small(lastOld - 1, lastOld) &&
      tail.logs == std::vector{capture.back()}, "excluded log selected on repeat");
  capture.push_back(cut(lastOld - 2, t2, t1));
  for (bool split : {false, true}) {
    check(std::get<ReadFailure>(resolve(split)).reason == ReadFailure::DUPLICATE_CUT,
        "late duplicate hidden in repeated boundaries");
  }

  // The same term has a cut and a weaker snapshot line. Every cut
  // still counts, including the last takeover without another write.
  capture.clear();
  std::optional<Term> previous;
  for (uint64_t i = 1; i <= n / 2 + 1; ++i) {
    Term owner{i};
    capture.push_back(cut(i, owner, previous));
    if (i <= n / 2) capture.push_back(image(i, owner));
    previous = owner;
  }
  for (bool split : {true, false}) {
    auto takeover = std::get<ReadPlan>(resolve(split));
    check(takeover.through == n / 2 && takeover.snapshot == image(n / 2, Term{n / 2}) &&
        takeover.logs.empty() && takeover.excluded.empty() && takeover.outsideChain.empty() &&
        takeover.cutChain.size() == n / 2 + 1, "paired cuts and snapshots exhausted the planner");
    for (size_t i = 0; i < takeover.cutChain.size(); ++i)
      check(takeover.cutChain[i].term == Term{n / 2 + 1 - i}, "lost cut in takeover chain");
    if (split) std::cout << n / 2 + 1 << " cuts and " << n / 2 << " snapshots, peak "
                          << takeover.peakWorkingRecords << " records\n";
    std::reverse(capture.begin(), capture.end());
  }

  // Only two cuts. Partner changes advance the term without another
  // cut. The lower window inherits T2's line and predecessor link.
  capture = {cut(1, t1), cut(2, t2, t1)};
  for (uint64_t i = 1; i <= n; ++i) capture.push_back(image(i, Term{i}));
  auto full = std::get<ReadPlan>(resolve(true, 1));
  check(full.snapshot == image(n, Term{n}) && full.peakWorkingRecords == n + 3,
      "last boundary slot or single-window peak");
  capture.push_back(image(n + 1, Term{n + 1}));
  auto transfer = std::get<ReadPlan>(resolve(true, 2));
  // Before releasing the first window the planner holds the T2 cut,
  // the winning snapshot and the outgoing line alongside all n terms.
  check(transfer.snapshot == capture.back() && transfer.peakWorkingRecords == n + 3,
      "unmeasured line during window transfer");
  std::cout << n + 1 << " snapshot terms, two boundary/name pairs, peak " << transfer.peakWorkingRecords
            << " records during transfer\n";
  capture.push_back(image(3));
  capture.push_back(small(1, n + 2));
  for (bool split : {false, true}) {
    auto many = std::get<ReadPlan>(resolve(split, 2));
    check(many.snapshot == image(n + 1, Term{n + 1}) && many.logs.empty() &&
        many.peakWorkingRecords == n + 3 &&
        many.cutChain == std::vector{cut(2, t2, t1), cut(1, t1)} && many.outsideChain.empty() &&
        many.excluded.size() == 2, "lost predecessor or replayed a log across term windows");
    for (auto& excluded : many.excluded)
      check(excluded.boundary == cut(2, t2, t1) &&
          (excluded.file == image(3) || excluded.file == small(1, n + 2)),
          "lost the higher cut across term windows");
    std::reverse(capture.begin(), capture.end());
  }

  capture.push_back(image(1, t2));
  auto sameLine = std::get<ReadPlan>(resolve(false));
  auto direct = read({cut(2, t2, t1), cut(1, t1), image(1), image(1, t2), image(3)});
  check(sameLine.excluded.size() == 2 && direct.excluded.size() == 1 &&
      sameLine.excluded.front().boundary == direct.excluded.front().boundary &&
      sameLine.excluded.back().boundary == direct.excluded.front().boundary,
      "term windows disagreed on identical cut and snapshot lines");

  capture.clear();
  // Cut identities are part of the output, even across input windows.
  for (uint64_t i = 1; i <= n + 1; ++i) capture.push_back(cut(i, Term{i}));
  check(std::get<ReadFailure>(resolve(true)).reason == ReadFailure::LIMIT,
      "cut output exceeded its budget");
  capture.back() = image(n, Term{n});
  auto cuts = std::get<ReadPlan>(resolve(true, 1));
  check(cuts.cutChain.size() + cuts.outsideChain.size() == n, "last cut output slot refused");

  auto incomplete = newPlanner();
  for (uint64_t i = 1; i <= n + 1; ++i) {
    auto name = fileName(image(2 * i));
    const std::string_view page[]{name};
    incomplete->add(page);
  }
  check(incomplete->repeat(), "irregular listing did not enter another pass");
  for (uint64_t i = 1; i <= n + 1; ++i) {
    auto name = fileName(image(2 * i));
    const std::string_view page[]{name};
    incomplete->add(page);
  }
  check(incomplete->repeat(), "lost name pass");
  bool refused = false;
  try { incomplete->finish(); } catch (const std::logic_error&) { refused = true; }
  check(refused, "partial planning pass returned a plan");
  refused = false;
  try { incomplete->repeat(); } catch (const std::invalid_argument&) { refused = true; }
  check(refused, "shorter name pass accepted");
}

void manySnapshotTerms() {
  using enum Retention;
  constexpr uint64_t n = MAX_PLANNING_RECORDS;
  const ListedFile atom[]{{small(1, 1), 100, 110}};
  for (bool descending : {false, true}) {
    for (auto [cutPresent, count] : {std::pair{true, n + 1}, std::pair{false, n + 1},
                                    std::pair{false, n + 2}}) {
      const Term owner{count};
      CoverageState state{};
      state.replacements = ReplacementFiles::forPage(atom);
      if (cutPresent) state.cutChain = {cut(2, t2, t1), cut(1, t1)};
      state.retentionMs = 100;
      size_t passes = 0;
      do {
        check(++passes <= 4, "snapshot terms made no progress");
        for (uint64_t i = 1; i <= count; ++i) {
          auto k = descending ? count + 1 - i : i;
          state.replacements.push_back({image(k, Term{k}), 10, k == 1 ? 110u : 109u});
        }
        // T2 excludes the late T1 image. With one deferred term this
        // needs the inherited line. With two, both the image and the
        // line must wait for the second window before choosing a witness.
        if (!cutPresent) state.replacements.push_back({image(3), 1, 110});
      } while (state.repeat(atom, owner));
      auto result = coveredFiles(atom, owner, state);
      check(passes == 4 && result.size() == 1 && result.front().range == EXPIRED &&
          result.front().endpoint == EXPIRED && result.front().replacement.file == image(1) &&
          result.front().contributors.size() == 1 && result.front().contributors.front().file == image(1),
          "wrong singleton witness across snapshot terms");
      check(state.cursor->peakWorkingRecords == 2 * n + 1 + state.cutChain.size(),
          "unbounded or unmeasured snapshot terms");
      if (cutPresent && !descending) std::cout << n + 1 << " snapshot terms, " << passes <<
          " passes, peak " << state.cursor->peakWorkingRecords << " records\n";
    }
  }
}

void repeatedEvidence() {
  using enum Retention;
  constexpr uint64_t n = MAX_PLANNING_RECORDS;
  const ListedFile atom[]{{small(1, 1), 1, 1}};
  auto query = [&](std::span<const ListedFile> page, auto supply, std::vector<File> chain = {}) {
    CoverageState state{};
    state.retentionMs = 100;
    state.cutChain = std::move(chain);
    state.replacements = ReplacementFiles::forPage(page);
    size_t passes = 0;
    do {
      check(++passes <= 2, "repeated evidence made no progress");
      supply(state.replacements, passes);
    } while (state.repeat(page, t3));
    auto proof = coveredFiles(page, t3, state);
    check(passes == 2 && state.replacements.size() <= 4 &&
        state.cursor->peakWorkingRecords >= n + page.size() &&
        state.cursor->peakWorkingRecords <= n + 12, "unbounded or unmeasured evidence repeat");
    return proof;
  };
  // All snapshots span the singleton. The last page alone proves expiry.
  auto supply = [](ReplacementFiles& r, uint64_t lastDate) {
    for (uint64_t i = 1; i <= n; ++i) r.push_back({image(i), 9, 108});
    r.push_back({image(n + 1), 10, lastDate});
  };
  for (uint64_t last : {110, 109, 0}) {
    auto proof = query(atom, [&](auto& r, size_t) { supply(r, last); });
    auto status = last == 110 ? EXPIRED : last == 109 ? KEPT : UNKNOWN;
    auto winner = last == 109 ? image(1) : image(n + 1);
    check(proof.size() == 1 && proof[0].range == status && proof[0].endpoint == status &&
        proof[0].contributors.size() == 1 && proof[0].replacement.file == winner &&
        proof[0].contributors[0].file == winner, "singleton proof lost its page clock or identity");
  }
  auto fenced = query(atom, [&](auto& r, size_t) { supply(r, 110); }, {cut(n + 1, t2)});
  check(fenced[0].range == KEPT && fenced[0].replacement.file == image(1),
      "higher cut failed to fence a streamed witness");
  // The oldest crossing would mask the second-oldest in the same slot.
  // Filtering only after reducing the candidates would lose both.
  auto eligible = query(atom, [&](auto& r, size_t) {
    for (uint64_t i = 1; i <= n; ++i) r.push_back({image(i), 10, i == 2 ? 110u : 109u});
    r.push_back({image(n + 1), 5, 110});
  }, {cut(n + 1, t2)});
  check(eligible.size() == 1 && eligible.front().range == EXPIRED &&
      eligible.front().replacement.file == image(2), "excluded witness masked a valid aged snapshot");
  auto line = query(atom, [&](auto& r, size_t) {
    supply(r, 110);
    r.push_back({image(n, t2), 80, 120});
    r.push_back({image(n + 2, t2), 80, 120});
  });
  check(line[0].range == KEPT, "unselected snapshot line lost on repeat");
  const ListedFile pair[]{{merge(1, 65), 1, 1}, {image(65), 1, 1}};
  auto crossing = query(pair, [&](auto& r, size_t) {
    for (uint64_t i = 1; i <= n + 1; ++i) r.push_back({image(i), i == 65 ? 5u : 9u, 108});
    r.push_back({merge(65, n + 1, t2), 10, 110});
  });
  check(crossing.size() == 2 && crossing[0].range == EXPIRED && crossing[1].range == KEPT &&
      crossing[0].contributors.front().file == image(65) && crossing[1].endpoint == EXPIRED &&
      crossing[1].contributors.size() == 1 && crossing[1].contributors.front().file == image(66) &&
      crossing[1].replacement.file == merge(65, n + 1, t2), "collapsed distinct effects on the same point");
  auto many = query(atom, [&](auto& r, size_t) {
    for (uint64_t i = 1; i <= n + 1; ++i) r.push_back({merge(1, i), 10, i == n ? 110u : 109u});
  });
  check(many.size() == 1 && many[0].range == EXPIRED && many[0].replacement.file == merge(1, n),
      "lost singleton witness among many merges");

  bool refused = false;
  try {
    query(atom, [&](auto& r, size_t pass) {
      if (pass == 1) supply(r, 110);
      else r.push_back({image(1), 1, 101});
    });
  } catch (const std::invalid_argument&) { refused = true; }
  check(refused, "partial replacement repeat accepted");
  CoverageState refresh{};
  refresh.retentionMs = 100;
  refresh.replacements = ReplacementFiles::forPage(atom);
  supply(refresh.replacements, 110);
  refused = false;
  try { coveredFiles(atom, t3, refresh); } catch (const std::length_error&) { refused = true; }
  check(refused && refresh.repeat(atom, t3), "used partial evidence without a second pass");
  supply(refresh.replacements, 110);
  check(!refresh.repeat(atom, t3), "unexpected third coverage pass");
  refresh.retentionMs = 0;
  refused = false;
  try { coveredFiles(atom, t3, refresh); } catch (const std::invalid_argument&) { refused = true; }
  check(refused, "changed period used a previously reduced proof");
  std::cout << n + 1 << " snapshots over one position, two passes, one physical witness\n";
}

void slicedCoverage() {
  using enum Retention;
  constexpr uint64_t n = MAX_PLANNING_RECORDS;
  const ListedFile late{small(1, n), 121, 121};
  CoverageState::Slices parts(late);
  size_t batches = 0, witnesses = 0, peak = 0;
  while (!parts.page().empty()) {
    CoverageState state{};
    state.retentionMs = 100;
    state.replacements = ReplacementFiles::forPage(parts.page());
    try {
      do {
        for (uint64_t i = 1; i <= n; ++i) state.replacements.push_back({merge(i, i), 10, 110});
        state.replacements.push_back({image(n, t2), 90, 120});
      } while (state.repeat(parts.page(), t2));
      auto proof = coveredFiles(parts.page(), t2, state);
      check(proof.size() == 1 && proof[0].range == EXPIRED, "lost aged contributor batch");
      for (const auto& item : proof[0].contributors) {
        ++witnesses;
        check(item.file == merge(witnesses, witnesses), "missing or repeated contributor");
      }
      peak = std::max(peak, state.cursor->peakWorkingRecords);
      parts.accept(proof);
      ++batches;
    } catch (const std::length_error&) {
      parts.split();
    }
  }
  auto all = parts.finish();
  check(all.obsolete == late.file && all.range == EXPIRED && all.endpoint == EXPIRED &&
      witnesses == n && batches == 2, "single wide victim could not complete");
  std::cout << witnesses << " contributors for one log in " << batches << " batches, peak " << peak << " records\n";

  // A missing contributor requires a fresh proof, even when the
  // endpoint in the second batch still has an aged witness.
  auto refresh = [&](uint64_t missing, uint64_t lastDate) {
    CoverageState::Slices retry(late);
    retry.split();
    while (!retry.page().empty()) {
      CoverageState state{};
      state.retentionMs = 100;
      state.replacements = ReplacementFiles::forPage(retry.page());
      for (uint64_t i = 1; i <= n; ++i) {
        if (i != missing)
          state.replacements.push_back({merge(i, i), 10, i == n ? lastDate : 110});
      }
      state.replacements.push_back({image(n, t2), 90, 120});
      auto proofs = coveredFiles(retry.page(), t2, state);
      retry.accept(proofs);
    }
    return retry.finish();
  };
  auto hole = refresh(n / 2, 110), young = refresh(0, 109), unknown = refresh(0, 0);
  check(hole.range == KEPT && hole.endpoint == EXPIRED, "missing middle witness authorized removal");
  check(young.range == KEPT && young.endpoint == KEPT, "last page clock borrowed by another batch");
  check(unknown.range == UNKNOWN && unknown.endpoint == UNKNOWN, "missing last page clock");

  auto combine = [&](Retention first, Retention last) {
    CoverageState::Slices pieces({small(UINT64_MAX - 1, UINT64_MAX), 1, 2});
    pieces.split();
    check(pieces.page().front().file == small(UINT64_MAX - 1, UINT64_MAX - 1), "split overflow");
    for (auto status : {first, last}) {
      auto part = pieces.page().front().file;
      Covered proof{part, {image(UINT64_MAX), 1, 2}, false, status, status};
      pieces.accept({&proof, 1});
    }
    return pieces.finish();
  };
  auto prefix = combine(KEPT, EXPIRED), tail = combine(EXPIRED, KEPT);
  check(prefix.range == KEPT && prefix.endpoint == EXPIRED && tail.range == KEPT &&
      tail.endpoint == KEPT, "sliced endpoint and range confused");
  check(combine(UNKNOWN, EXPIRED).range == UNKNOWN && combine(UNKNOWN, KEPT).range == KEPT,
      "sliced uncertainty lost");

  CoverageState::Slices many(late);
  many.split();
  many.split();
  bool refused = false;
  try { many.finish(); } catch (const std::logic_error&) { refused = true; }
  check(refused, "partial proof accepted");
  const Covered wrong{late.file, {}};
  refused = false;
  try { many.accept({&wrong, 1}); } catch (const std::invalid_argument&) { refused = true; }
  check(refused, "accepted wrong interval");
  for (auto file : {small(1, n / 4), small(n / 4 + 1, n / 2), small(n / 2 + 1, n)}) {
    check(many.page().front().file == file, "split left a gap or overlap");
    many.accept({});
  }
  check(many.finish().range == KEPT && many.finish().endpoint == KEPT, "uncovered slice expired");
  CoverageState::Slices atom({small(1, 1), 1, 2});
  refused = false;
  try { atom.split(); } catch (const std::length_error&) { refused = true; }
  check(refused, "singleton retry loop");
  refused = false;
  try { CoverageState::Slices invalid({merge(1, 2), 1, 2}); }
  catch (const std::invalid_argument&) { refused = true; }
  check(refused, "split a merge for physical coverage");
}

void retiredEndpoint() {
  using enum Retention;
  const ListedFile left{merge(1, 64), 1, 9}, right{merge(65, 128), 1, 9};
  const ListedFile late[]{{small(64, 65), 9, 9}};
  CoverageState joint{{}, {}, {}, {}, {left, right, {image(128, t2), 6, 9}}};
  joint.retentionMs = 7;
  auto both = coveredFiles(late, t2, joint);
  check(both.size() == 1 && both.front().range == EXPIRED && both.front().contributors.size() == 2,
      "young snapshot masked two aged replacements");
  const ListedFile earlier[]{left, right};
  CoverageState combined{{}, {}, {}, {}, {left, right, {merge(1, 128, t2), 2, 9}}};
  combined.retentionMs = 7;
  auto prior = coveredFiles(earlier, t2, combined);
  check(prior.size() == 1 && prior[0].obsolete == left.file && prior[0].endpoint == EXPIRED &&
      prior[0].range == KEPT && prior[0].contributors.empty(), "remerged history offered an interior point");
  const ListedFile sameEnd[]{{small(65, 65), 10, 120}, {merge(1, 65), 10, 120},
      {image(65), 10, 120}};
  CoverageState equal{{}, {}, {}, {}, {{merge(1, 65, t2), 20, 120}}};
  equal.retentionMs = 100;
  auto suppressed = coveredFiles(sameEnd, t2, equal);
  check(suppressed.size() == 1 && suppressed.front().obsolete == sameEnd[0].file &&
      suppressed.front().endpoint == EXPIRED, "equal-end merge suppressed another retained file");

  const ListedFile object{merge(1, 65), 10, 120}, snapshot{image(65, t2), 20, 120};
  const ListedFile page[]{object, snapshot};
  CoverageState state{{}, {}, {}, {}, {object, snapshot}};
  state.retentionMs = 100;
  auto proof = coveredFiles(page, t2, state);
  check(proof.size() == 1 && proof[0].obsolete == object.file && proof[0].range == EXPIRED &&
      proof[0].endpoint == EXPIRED && proof[0].contributors.front().file == snapshot.file,
      "expired merge supplied the snapshot's point");
  check(coveredFiles({&snapshot, 1}, t2, state).empty() && read({snapshot.file}).through == 65,
      "independent snapshot lost its end");
  const ListedFile old{image(65), 1, 9}, later{image(66, t2), 8, 9};
  for (auto evidence : {ReplacementFiles{old, later}, ReplacementFiles{later, old},
                        ReplacementFiles{old}, ReplacementFiles{old, {later.file, 8, 0}}}) {
    CoverageState newer{};
    newer.replacements = evidence;
    newer.retentionMs = 7;
    auto aged = coveredFiles({&object, 1}, t2, newer);
    check(aged.size() == 1 && aged[0].range == EXPIRED && aged[0].endpoint == EXPIRED &&
        aged[0].replacement.file == old.file && aged[0].replacement.lastModifiedUnixMs == 1 &&
        aged[0].replacement.pageDateUnixMs == 9 && aged[0].contributors.front().file == old.file,
        "retired endpoint named a witness that did not prove expiry");
    auto independent = coveredFiles({&old, 1}, t2, newer);
    if (evidence.size() == 1) {
      check(independent.empty(), "snapshot suppressed its own endpoint");
    } else {
      auto status = evidence[1].pageDateUnixMs ? KEPT : UNKNOWN;
      check(independent.size() == 1 && independent[0].range == status && independent[0].endpoint == status &&
          independent[0].replacement.file == later.file, "retiring merge disqualified the independent snapshot");
    }
  }
  CoverageState cuts{{}, {}, {cut(2, t2, t1), cut(1, t1)}};
  cuts.retentionMs = 100;
  coveredFiles({}, t2, cuts);
  check(cuts.cursor->peakWorkingRecords == 4, "missed temporary cut-only boundary map");
}

void boundedHistory() {
  auto add = [](ReadPlanner& planner, const File& file) {
    auto name = fileName(file);
    const std::string_view page[]{name};
    planner.add(page);
  };
  for (uint64_t count : {1'000u, 20'160u, 131'072u}) {
    auto planner = newPlanner();
    for (uint64_t i = 1; i <= count; ++i) add(*planner, small(i, i));
    add(*planner, image(count));  // last in directory order
    auto plan = std::get<ReadPlan>(planner->finish());
    check(plan.through == count && plan.logs.empty() && plan.peakBufferedRecords == 2,
        "snapshot-covered run retained individual logs");
    std::cout << count << " covered logs, peak " << plan.peakBufferedRecords << " buffered records\n";
  }

  // A snapshot and a cut may each cross a run. Preserve exact names on
  // both sides, including the first log applied from the middle.
  auto split = read({cut(7, t2), small(1, 2), small(3, 4), small(5, 6), small(7, 8),
      small(9, 10), image(3)});
  check(split.logs == std::vector{small(3, 4), small(5, 6)} && split.excluded.size() == 2 &&
      split.excluded[0].file == small(7, 8) && split.excluded[1].file == small(9, 10),
      "run crossed an exclusion or lost an overlap");
  auto last = read({small(UINT64_MAX - 1, UINT64_MAX - 1), small(UINT64_MAX, UINT64_MAX),
      image(UINT64_MAX - 1)});
  check(last.logs == std::vector{small(UINT64_MAX, UINT64_MAX)}, "run overflow at maximum position");

  auto irregular = newPlanner(), regular = newPlanner(), retained = newPlanner(), atLimit = newPlanner();
  uint64_t end = 0;
  for (uint64_t i = 1; i <= MAX_PLANNING_RECORDS; ++i) {
    const auto start = end + 1;
    end = start + i % 2;
    add(*irregular, small(start, end));
    add(*atLimit, small(start, end));
    add(*regular, small(i, i));
    if (i <= 20'160) add(*retained, small(start, end));
    if (i == 20'160) add(*retained, image(end));
  }
  auto covered = std::get<ReadPlan>(retained->finish());
  check(covered.logs.empty() && covered.peakBufferedRecords == 20'161, "wrong irregular history peak");
  std::cout << "20160 irregular covered logs, peak " << covered.peakBufferedRecords << " buffered records\n";
  check(std::get<ReadPlan>(atLimit->finish()).peakBufferedRecords == MAX_PLANNING_RECORDS,
      "input budget rejected its last record");
  add(*irregular, image(end));
  add(*regular, small(MAX_PLANNING_RECORDS + 1, MAX_PLANNING_RECORDS + 1));
  auto compact = std::get<ReadPlan>(irregular->finish());
  check(compact.through == end && compact.logs.empty(), "last snapshot refused after irregular logs");
  auto boundaries = newPlanner();
  for (uint64_t i = 1; i <= MAX_PLANNING_RECORDS + 1; ++i) add(*boundaries, cut(i, Term{i}));
  check(std::get<ReadFailure>(boundaries->finish()).reason == ReadFailure::LIMIT, "input limit ignored");
  check(std::get<ReadFailure>(regular->finish()).reason == ReadFailure::LIMIT, "expansion limit ignored");

  auto overBudget = [](auto& page, auto& state) {
    try {
      coveredFiles(page, t1, state);
      return false;
    } catch (const std::length_error&) {
      return true;
    }
  };
  CoverageState oversized{};
  std::vector<ListedFile> page(MAX_PLANNING_RECORDS + 1);
  check(overBudget(page, oversized), "coverage page budget ignored");
  page.clear();
  oversized.cutChain.resize(MAX_PLANNING_RECORDS + 1);
  check(overBudget(page, oversized), "cut index budget ignored");

  CoverageState state{};
  for (uint64_t i = 1; i <= MAX_PLANNING_RECORDS; ++i)
    state.replacements.push_back({image(i), i, i});
  check(state.replacements.size() == MAX_PLANNING_RECORDS, "lost coverage evidence");
  state.retentionMs = 0;
  page.push_back({small(1, MAX_PLANNING_RECORDS), 1, 2});
  auto exact = coveredFiles(page, t1, state);
  check(exact.size() == 1 && exact.front().contributors.size() == MAX_PLANNING_RECORDS,
      "last contributor slot refused");
  page.push_back({small(2, 2), 1, 2});
  check(overBudget(page, state), "contributor budget ignored across victims");
  for (const auto& victim : page) {
    auto retry = coveredFiles({&victim, 1}, t1, state);
    check(retry.size() == 1 && retry[0].obsolete == victim.file && retry[0].range == Retention::EXPIRED,
        "smaller contributor batch could not finish");
  }
  try {
    state.replacements.push_back({image(MAX_PLANNING_RECORDS + 1), 1, 2});
  } catch (const std::length_error&) {
    return;
  }
  check(false, "coverage evidence exceeded the scan budget");
}

void writers() {
  auto start = std::chrono::steady_clock::now();
  Model model;
  model.compact({{fileName(cut(1, t1)), ""}}, "");
  auto elapsed = std::chrono::duration<double>(std::chrono::steady_clock::now() - start);
  check(model.listings.size() == 2208, "writer enumeration changed");
  std::cout << model.listings.size() << " distinct listings in " << elapsed.count() << " s\n";
}

}  // namespace

int main() try {
  delayedSnapshotCut();
  singlePublication();
  databaseListing();
  choices();
  lines();
  checksums();
  coverage();
  retention();
  coverOrders();
  jointCoverage();
  delayedEndpoints();
  jointModel();
  writers();
  interruptedCleanup();
  largeSweep();
  compactSelection();
  repeatedPlanning();
  manySnapshotTerms();
  repeatedEvidence();
  slicedCoverage();
  retiredEndpoint();
  boundedHistory();
} catch (const std::exception& error) {
  std::cerr << error.what() << '\n';
  return 1;
}
