#include "read-rules.h"

#include <algorithm>
#include <iterator>
#include <queue>

namespace coworkerd::data {
namespace {

// Last position a lower term can reach. In particular, a snapshot at
// UINT64_MAX draws no effective line and a cut at 1 leaves nothing.
uint64_t limit(const File& boundary) {
  return boundary.kind == File::CUT ? boundary.start - 1 : boundary.end;
}

bool lowerPriority(const File& a, const File& b) {
  if (a.term != b.term || a.end != b.end) return preferLog(b, a);
  // Local tie choices for equal histories. Prefer a merge to avoid
  // repeating compaction, then the latest start for an exact join.
  if (a.kind != b.kind) return a.kind == File::SMALL_LOG;
  return a.start < b.start;
}

// Consume starts once. Even after preferring a short log of a higher
// term, a longer overlapping log may still cover the next position.
std::optional<ReadFailure> extend(ReadPlan& plan, std::vector<File>& logs) {
  std::sort(logs.begin(), logs.end(), [](const File& a, const File& b) { return a.start < b.start; });
  std::priority_queue<File, std::vector<File>, decltype(&lowerPriority)> active(lowerPriority);
  plan.through = plan.snapshot ? plan.snapshot->end : 0;
  auto next = logs.begin();
  while (plan.through < UINT64_MAX) {
    while (next != logs.end() && next->start <= plan.through + 1) active.push(*next++);
    while (!active.empty() && active.top().end <= plan.through) active.pop();
    if (active.empty()) {
      if (next != logs.end()) return ReadFailure{ReadFailure::GAP, plan.through, *next};
      // An opening cut at N is evidence of commits through N-1 even
      // if the last data file was lost.
      if (!plan.cutChain.empty() && plan.cutChain.front().start > plan.through + 1)
        return ReadFailure{ReadFailure::GAP, plan.through, plan.cutChain.front()};
      break;
    }
    plan.logs.push_back(active.top());
    plan.through = active.top().end;
    active.pop();
  }
  return std::nullopt;
}

class Planner final: public ReadPlanner {
public:
  void add(std::span<const std::string_view> names) override {
    for (auto name : names) {
      if (auto file = parseFileName(name)) files.push_back(*file);
    }
  }

  std::variant<ReadPlan, ReadFailure> finish() override {
    // Every predecessor has a lower term. A single descending pass can
    // follow the links, even when an unlinked marker lands between pages.
    std::sort(files.begin(), files.end(), [](const File& a, const File& b) { return a.term > b.term; });
    ReadPlan plan{};
    std::optional<File> boundary;
    std::vector<File> logs;
    for (auto first = files.begin(); first != files.end();) {
      auto next = first;
      std::optional<File> cut;
      auto below = boundary;
      auto draw = [&](const File& file) {
        if (!below || limit(file) < limit(*below)) below = file;
      };
      for (; next != files.end() && next->term == first->term; ++next) {
        const auto& file = *next;
        if (file.kind == File::CUT) {
          if (cut && *cut != file) return ReadFailure{ReadFailure::DUPLICATE_CUT, 0, file};
          cut = file;
        } else if (boundary && file.end > limit(*boundary)) {
          plan.excluded.push_back({file, *boundary});
        } else if (file.kind == File::SNAPSHOT) {
          if (!plan.snapshot || file.end > plan.snapshot->end) plan.snapshot = file;
          draw(file);
        } else {
          logs.push_back(file);
        }
      }
      if (cut) {
        if (boundary && cut->start > limit(*boundary)) {
          // A late cut beyond a higher snapshot cannot demand a prefix
          // that the snapshot already ruled out. Still reject duplicates.
          plan.outsideChain.push_back(*cut);
        } else if (plan.cutChain.empty() || plan.cutChain.back().previousCut == cut->term) {
          plan.cutChain.push_back(*cut);
          draw(*cut);
        } else {
          plan.outsideChain.push_back(*cut);
        }
      }
      boundary = below;  // No line applies to a file in its own term.
      first = next;
    }
    if (auto failure = extend(plan, logs)) return *failure;
    return plan;
  }

private:
  std::vector<File> files;
};

// A missing link ends a read, but a delayed create can restore that
// entire suffix before a prune page arrives. Predecessor starts must
// strictly decrease, even across a missing link (§6.5).
bool outside(const CoverageState& state, const File& file, Term owner) {
  const auto& chain = state.cutChain;
  if (!state.ownCut || chain.empty() || state.ownCut->file != chain.front() ||
      chain.front().term > owner || file.term >= chain.front().term) return false;
  if (chain.back().previousCut && file.term <= *chain.back().previousCut &&
      file.start < chain.back().start) return false;
  auto it = std::lower_bound(chain.begin(), chain.end(), file.term,
      [](const File& cut, Term term) { return cut.term > term; });
  return it == chain.end() || it->term != file.term;
}

// Once two covers have started, a longer one with an earlier timestamp
// wins every future query that the other could win. Keep the remaining
// ends in order of increasing LastModified. A missing timestamp sorts
// first so the caller must obtain evidence before using that cover.
using Covers = std::map<uint64_t, ListedFile>;
void insertCover(Covers& covers, const ListedFile& item) {
  auto end = item.file.end;
  auto it = covers.lower_bound(end);
  if (it != covers.end()) {
    if (it->second.lastModifiedUnixMs <= item.lastModifiedUnixMs) return;
    if (it->first == end) it = covers.erase(it);
  }
  while (it != covers.begin() && std::prev(it)->second.lastModifiedUnixMs >= item.lastModifiedUnixMs)
    it = covers.erase(std::prev(it));
  covers.emplace_hint(it, end, item);
}

void prepare(CoverageState& state, Term owner) {
  auto& cursor = state.cursor.emplace();
  std::map<Term, uint64_t> limits;
  const File* higher = nullptr;
  for (const auto& cut : state.cutChain) {
    if (cut.kind != File::CUT || cut.term > owner ||
        (higher && (higher->previousCut != cut.term || higher->term <= cut.term))) return;
    limits.emplace(cut.term, limit(cut));
    higher = &cut;
  }

  // A snapshot that did not win replay can still fence lower terms.
  // At each term keep the strictest line at or above it. upper_bound()
  // then gives only lines from strictly higher terms.
  for (const auto& item : state.replacements) {
    const auto& file = item.file;
    if (file.term > owner) return;
    if (file.kind == File::SNAPSHOT) {
      auto [it, inserted] = limits.emplace(file.term, file.end);
      if (!inserted) it->second = std::min(it->second, file.end);
    }
  }
  uint64_t through = UINT64_MAX;
  for (auto it = limits.rbegin(); it != limits.rend(); ++it) {
    through = std::min(through, it->second);
    it->second = through;
  }

  // All snapshots start at 1. Sweep eligible merges by start without
  // discarding the caller's evidence for rechecks across pages.
  for (size_t i = 0; i < state.replacements.size(); ++i) {
    const auto& item = state.replacements[i];
    const auto& file = item.file;
    auto line = limits.upper_bound(file.term);
    if (line != limits.end() && file.end > line->second) continue;
    if (file.kind == File::SNAPSHOT) insertCover(cursor.snapshots, item);
    if (file.kind == File::MERGED_LOG) cursor.mergeOrder.push_back(i);
  }
  std::sort(cursor.mergeOrder.begin(), cursor.mergeOrder.end(), [&](size_t a, size_t b) {
    return state.replacements[a].file.start < state.replacements[b].file.start;
  });
  cursor.valid = true;
}

const ListedFile* earliestCover(CoverageState& state, const File& file) {
  auto& cursor = *state.cursor;
  auto snapshot = file.kind == File::SNAPSHOT ? cursor.snapshots.upper_bound(file.end)
                                            : cursor.snapshots.lower_bound(file.end);
  auto best = snapshot == cursor.snapshots.end() ? nullptr : &snapshot->second;
  if (file.kind == File::SMALL_LOG) {
    while (cursor.next < cursor.mergeOrder.size()) {
      const auto& candidate = state.replacements[cursor.mergeOrder[cursor.next]];
      if (candidate.file.start > file.start) break;
      insertCover(cursor.merges, candidate);
      ++cursor.next;
    }
    auto merge = cursor.merges.lower_bound(file.end);
    if (merge != cursor.merges.end() && merge->second.file.start <= file.start &&
        (!best || merge->second.lastModifiedUnixMs < best->lastModifiedUnixMs)) best = &merge->second;
  }
  return best;
}

}  // namespace

std::unique_ptr<ReadPlanner> newPlanner() {
  return std::make_unique<Planner>();
}

std::optional<ReadFailure> verify(const ReadPlan& plan,
    const std::function<Verification(const File&)>& apply) {
  uint64_t through = 0, checksum = 0;
  auto check = [&](const File& file) -> std::optional<ReadFailure> {
    auto result = apply(file);
    if (!result.valid) return ReadFailure{ReadFailure::INVALID_FILE, through, file};
    // The codec checks the first file's initial value against the LTX pin.
    if (through && file.start == through + 1 && result.preChecksum != checksum)
      return ReadFailure{ReadFailure::PRE_CHECKSUM, through, file};
    if (result.actualAfterApply != result.postChecksum)
      return ReadFailure{ReadFailure::POST_CHECKSUM, through, file};
    through = file.end;
    checksum = result.postChecksum;
    return std::nullopt;
  };
  if (plan.snapshot) {
    if (auto failure = check(*plan.snapshot)) return failure;
  }
  for (const auto& log : plan.logs) {
    if (auto failure = check(log)) return failure;
  }
  return std::nullopt;
}

std::vector<Covered> coveredFiles(std::span<const ListedFile> page, Term owner, CoverageState& state) {
  if (!state.cursor) {
    if (state.replacements.empty()) {
      // A single publication can also supply the cover directly. Keep
      // both clocks together when its exact name is on this page.
      for (auto slot : {&state.snapshot, &state.merged}) {
        if (!*slot) continue;
        for (const auto& item : page) {
          if (item.file == (*slot)->file) *slot = item;
        }
        state.replacements.push_back(**slot);
      }
    }
    prepare(state, owner);
  }
  std::vector<Covered> result;
  if (!state.cursor->valid) return result;
  for (const auto& item : page) {
    const auto& file = item.file;
    if (file.term > owner) continue;
    if (file.kind == File::CUT && outside(state, file, owner)) {
      result.push_back({file, *state.ownCut, true});
    } else if (auto cover = earliestCover(state, file); cover && cover->file.term <= owner) {
      result.push_back({file, *cover});
    }
  }
  return result;
}

}  // namespace coworkerd::data
