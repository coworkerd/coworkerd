#include "read-rules.h"

#include <algorithm>
#include <queue>
#include <tuple>

namespace coworkerd::data {
namespace {

// Last position a lower term can reach. In particular, a snapshot at
// UINT64_MAX draws no effective line and a cut at 1 leaves nothing.
uint64_t limit(const File& boundary) {
  return boundary.kind == File::CUT ? boundary.start - 1 : boundary.end;
}

bool lowerPriority(const File& a, const File& b) {
  if (a.term != b.term || a.end != b.end) return preferLog(b, a);
  // Equal history. Pick the merge so the uploader does not merge it again.
  return std::tie(a.kind, a.start) > std::tie(b.kind, b.start);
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
        if (plan.cutChain.empty() || plan.cutChain.back().previousCut == cut->term) {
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

// A prune page may postdate the verified plan. Do not classify a
// conflicting name or a previously missing predecessor as an orphan.
bool outside(const CoverageState& state, const File& file, Term owner) {
  if (!state.ownCut || state.cutChain.empty() || state.ownCut->file != state.cutChain.front() ||
      state.ownCut->file.term > owner || file.term >= state.ownCut->file.term) return false;
  const File* higher = nullptr;
  for (const auto& cut : state.cutChain) {
    if (cut.kind != File::CUT || cut.term == file.term || cut.previousCut == file.term) return false;
    if (higher && (higher->previousCut != cut.term || higher->term <= cut.term)) return false;
    higher = &cut;
  }
  return true;
}

// A late merge can span a takeover line even when the small log
// below that line still counts. Its range alone cannot replace the log.
bool counts(const File& file, const CoverageState& state) {
  if (state.snapshot && state.snapshot->file.term > file.term && file.end > state.snapshot->file.end)
    return false;
  for (const auto& cut : state.cutChain) {
    if (cut.term > file.term && file.end >= cut.start) return false;
  }
  return true;
}

bool covers(const std::optional<ListedFile>& cover, File::Kind kind, const File& file, Term owner) {
  return cover && cover->file.kind == kind && cover->file.term <= owner &&
      cover->file.start <= file.start && cover->file.end >= file.end;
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
  // The caller seeds the selected snapshot and advances selected merges
  // alongside log/0/. Refresh evidence only for the very same name.
  // A listing can also supply merges in start order on this page.
  for (const auto& item : page) {
    for (auto slot : {&state.snapshot, &state.merged, &state.ownCut}) {
      if (*slot && (*slot)->file == item.file) *slot = item;
    }
  }
  if (state.merged && (state.merged->file.term > owner || !counts(state.merged->file, state)))
    state.merged.reset();
  auto next = page.begin();
  auto advance = [&](uint64_t start) {
    for (; next != page.end(); ++next) {
      const auto& file = next->file;
      if (file.kind != File::MERGED_LOG) continue;
      if (file.start > start) break;
      if (file.term <= owner && (!state.merged || file.end > state.merged->file.end) && counts(file, state))
        state.merged = *next;
    }
  };
  std::vector<Covered> result;
  for (const auto& item : page) {
    const auto& file = item.file;
    if (file.term > owner) continue;
    if (file.kind == File::SMALL_LOG) advance(file.start);
    if (file.kind == File::CUT && outside(state, file, owner)) {
      result.push_back({file, *state.ownCut, true});
    } else if (covers(state.snapshot, File::SNAPSHOT, file, owner) &&
        (file.kind != File::SNAPSHOT || state.snapshot->file.end > file.end)) {
      result.push_back({file, *state.snapshot});
    } else if (file.kind == File::SMALL_LOG && covers(state.merged, File::MERGED_LOG, file, owner)) {
      result.push_back({file, *state.merged});
    }
  }
  advance(UINT64_MAX);
  return result;
}

}  // namespace coworkerd::data
