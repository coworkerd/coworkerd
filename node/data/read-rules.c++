#include "read-rules.h"

#include <algorithm>
#include <iterator>
#include <queue>
#include <set>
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
  // For equal terms and ends, the latest available start gives an
  // exact join whenever one exists. Level only breaks a remaining tie.
  if (a.start != b.start) return a.start < b.start;
  return a.kind == File::SMALL_LOG && b.kind == File::MERGED_LOG;
}

size_t retained(const ReadPlan& plan) {
  return plan.cutChain.size() + plan.outsideChain.size() + plan.excluded.size() +
      plan.logs.size() + plan.snapshot.has_value();
}

// Consume starts once. Even after preferring a short log of a higher
// term, a longer overlapping log may still cover the next position.
std::optional<ReadFailure> extend(ReadPlan& plan, std::vector<File>& logs, size_t buffered) {
  std::sort(logs.begin(), logs.end(), [](const File& a, const File& b) { return a.start < b.start; });
  std::priority_queue<File, std::vector<File>, decltype(&lowerPriority)> active(lowerPriority);
  plan.through = plan.snapshot ? plan.snapshot->end : 0;
  auto next = logs.begin();
  while (plan.through < UINT64_MAX) {
    while (next != logs.end() && next->start <= plan.through + 1) active.push(*next++);
    plan.peakWorkingRecords = std::max(plan.peakWorkingRecords,
        buffered + logs.size() + active.size() + retained(plan));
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
    plan.peakWorkingRecords = std::max(plan.peakWorkingRecords,
        buffered + logs.size() + active.size() + retained(plan));
    active.pop();
  }
  return std::nullopt;
}

// Directory order puts logs before snapshots. A run preserves the exact
// names of adjacent, equal-width logs until the snapshot is known. Only
// the tail needed for replay or exclusion reports has to be expanded.
struct Run {
  File first;
  uint64_t last;
  const File* boundary = nullptr;
  bool summary = false;

  bool append(const File& file) {
    if (summary || (file.kind != File::SMALL_LOG && file.kind != File::MERGED_LOG)) return false;
    if (file.kind != first.kind || file.term != first.term || last != file.start - 1 ||
        file.end - file.start != first.end - first.start) return false;
    last = file.end;
    return true;
  }

  bool expand(ReadPlan& plan, std::vector<File>& logs) const {
    auto through = plan.snapshot ? plan.snapshot->end : 0;
    if (boundary) through = std::min(through, limit(*boundary));
    if (last <= through) return true;
    if (summary) return false;  // requires an exact log pass
    auto file = first;
    const auto width = file.end - file.start + 1;
    if (file.end <= through) {
      // last > through guarantees this step ends within the run.
      auto skip = ((through - file.end) / width + 1) * width;
      file.start += skip;
      file.end += skip;
    }
    for (;;) {
      if (logs.size() + plan.excluded.size() >= MAX_PLANNING_RECORDS) return false;
      if (boundary && file.end > limit(*boundary)) plan.excluded.push_back({file, *boundary});
      else logs.push_back(file);
      if (file.end == last) return true;
      file.start += width;
      file.end += width;
    }
  }
};

class Planner final: public ReadPlanner {
public:
  void add(std::span<const std::string_view> names) override {
    if (failure) return;
    for (auto name : names) {
      auto file = parseFileName(name);
      if (!file) continue;
      const File* line = nullptr;
      if (logsOnly) {
        if (file->kind == File::CUT || file->kind == File::SNAPSHOT)
          throw std::invalid_argument("boundary after log pass started");
        auto it = std::lower_bound(lines.begin(), lines.end(), file->term,
            [](const File& boundary, Term term) { return boundary.term > term; });
        if (it != lines.begin()) line = &*std::prev(it);
        if (plan.snapshot && file->end <= plan.snapshot->end && (!line || file->end <= limit(*line)))
          continue;  // no replay or exclusion record needed
      }
      if (!runs.empty() && runs.back().append(*file)) continue;
      if (runs.size() == MAX_PLANNING_RECORDS) {
        if (logsOnly || !summarize()) {
          failure = ReadFailure{ReadFailure::LIMIT, 0, *file};
          return;
        }
      }
      runs.push_back({*file, file->end, line});
      plan.peakBufferedRecords = std::max(plan.peakBufferedRecords, runs.size());
    }
  }

  void beginLogs() override {
    if (logsOnly || std::any_of(runs.begin(), runs.end(), [](const Run& run) {
      return run.first.kind == File::SMALL_LOG || run.first.kind == File::MERGED_LOG;
    })) throw std::invalid_argument("expected one boundary pass before logs");
    logsOnly = true;
    if (!failure) failure = resolveBoundaries();
    runs.clear();
  }

  std::variant<ReadPlan, ReadFailure> finish() override {
    if (!failure && !logsOnly) failure = resolveBoundaries();
    if (failure) return *failure;
    std::vector<File> logs;
    for (const auto& run : runs) {
      if (run.first.kind == File::SNAPSHOT || run.first.kind == File::CUT) continue;
      if (!run.expand(plan, logs)) return ReadFailure{ReadFailure::LIMIT, 0, run.first};
    }
    auto buffered = runs.size() + lines.size();
    plan.peakWorkingRecords = std::max(plan.peakWorkingRecords, buffered + logs.size() + retained(plan));
    if (auto error = extend(plan, logs, buffered)) return *error;
    return std::move(plan);
  }

private:
  // A final snapshot can prove an entire older term's logs redundant
  // even if interrupted deletion left arbitrary holes. Keep one maximum
  // per term. A summary that could affect replay OR an exclusion fails
  // closed at expansion. Use beginLogs() for a tail needing exact names.
  bool summarize() {
    std::sort(runs.begin(), runs.end(), [](const Run& a, const Run& b) {
      return a.first.term > b.first.term;
    });
    auto out = runs.begin();
    auto summary = runs.end();
    for (const auto& run : runs) {
      if (run.first.kind == File::SNAPSHOT || run.first.kind == File::CUT) {
        *out++ = run;
      } else if (summary == runs.end() || summary->first.term != run.first.term) {
        summary = out++;
        *summary = run;
        summary->summary = true;
      } else {
        summary->last = std::max(summary->last, run.last);
      }
    }
    runs.erase(out, runs.end());
    return runs.size() < MAX_PLANNING_RECORDS;
  }

  std::optional<ReadFailure> resolveBoundaries() {
    // Every predecessor has a lower term. A single descending pass can
    // follow the links, even when an unlinked marker lands between pages.
    std::sort(runs.begin(), runs.end(), [](const Run& a, const Run& b) { return a.first.term > b.first.term; });
    const File* boundary = nullptr;
    for (auto first = runs.begin(); first != runs.end();) {
      auto next = first;
      const File* cut = nullptr;
      auto below = boundary;
      auto draw = [&](const File& file) {
        if (!below || limit(file) < limit(*below)) below = &file;
      };
      for (; next != runs.end() && next->first.term == first->first.term; ++next) {
        const auto& file = next->first;
        if (file.kind == File::CUT) {
          if (cut && *cut != file) return ReadFailure{ReadFailure::DUPLICATE_CUT, 0, file};
          cut = &file;
        } else if (file.kind != File::SNAPSHOT) {
          next->boundary = boundary;
        } else if (boundary && file.end > limit(*boundary)) {
          plan.excluded.push_back({file, *boundary});
        } else {
          if (!plan.snapshot || file.end > plan.snapshot->end) plan.snapshot = file;
          draw(file);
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
      if (logsOnly && below != boundary) lines.push_back(*below);
      boundary = below;  // No line applies to a file in its own term.
      first = next;
    }
    plan.peakWorkingRecords = std::max(plan.peakBufferedRecords, runs.size() + lines.size() + retained(plan));
    return std::nullopt;
  }

  ReadPlan plan{};
  bool logsOnly = false;
  std::vector<Run> runs;
  std::vector<File> lines;
  std::optional<ReadFailure> failure;
};

// A missing link ends a read, but a delayed create can restore that
// entire suffix before a prune page arrives. Predecessor starts must
// strictly decrease, even across a missing link (§6.5).
bool outside(const CoverageState& state, const File& file, Term owner) {
  const auto& chain = state.cutChain;
  if (!state.ownCut || chain.empty() || state.ownCut->file != chain.front() ||
      chain.front().term > owner || file.term >= chain.front().term) return false;
  auto missing = chain.back().previousCut;
  if (missing && file.term <= *missing && file.start < chain.back().start) {
    // A cut below the missing term needs a position for that term
    // strictly between its own start and the last known start.
    if (file.term == *missing || chain.back().start - file.start >= 2) return false;
  }
  auto it = std::lower_bound(chain.begin(), chain.end(), file.term,
      [](const File& cut, Term term) { return cut.term > term; });
  return it == chain.end() || it->term != file.term;
}

Retention age(const ListedFile& item, uint64_t period) {
  const auto start = item.lastModifiedUnixMs, now = item.pageDateUnixMs;
  if (!start || now < start) return Retention::UNKNOWN;
  return now - start >= period ? Retention::EXPIRED : Retention::KEPT;
}

// A proof of expiry stands even when another listing page was too early
// to prove it. Without such a proof, an unknown clock prevents restore.
// Within each class use the earliest LastModified, independent of replay.
auto priority(const ListedFile& item, std::optional<uint64_t> period) {
  auto status = period ? age(item, *period) : Retention::EXPIRED;
  return std::pair{status == Retention::EXPIRED ? 0 : status == Retention::UNKNOWN ? 1 : 2,
      item.lastModifiedUnixMs};
}

// Once two covers have started, a longer one with better evidence wins
// every future query that the other could win. Keep only undominated ends.
using Covers = std::map<uint64_t, ListedFile>;
void insertCover(Covers& covers, const ListedFile& item, std::optional<uint64_t> period = {}) {
  auto end = item.file.end;
  auto it = covers.lower_bound(end);
  const auto rank = priority(item, period);
  if (it != covers.end()) {
    if (priority(it->second, period) <= rank) return;
    if (it->first == end) it = covers.erase(it);
  }
  while (it != covers.begin() && priority(std::prev(it)->second, period) >= rank)
    it = covers.erase(std::prev(it));
  covers.emplace_hint(it, end, item);
}

// Count live container entries, including the borrowed page. The scratch
// maps used in preparation and the set used for a proof do not overlap.
void measure(CoverageState& state, size_t pageSize, size_t extra) {
  auto& cursor = *state.cursor;
  auto records = pageSize + state.cutChain.size() + state.replacements.size() +
      cursor.snapshots.size() + cursor.merges.size() + cursor.positions.size() +
      cursor.crossing.size() + cursor.mergeOrder.size() + extra;
  cursor.peakWorkingRecords = std::max(cursor.peakWorkingRecords, records);
}

// Write the least preferred intervals first. Each better witness replaces
// the boundaries inside its range and restores the previous choice just
// beyond it. Each write adds at most two boundaries, so at most 2n can
// be erased over the whole pass, even for deeply nested ranges.
void indexPositions(CoverageState& state, std::vector<size_t>& eligible, size_t pageSize, size_t limits) {
  auto key = [&](size_t i) {
    const auto& item = state.replacements[i];
    const auto& file = item.file;
    return std::tuple{priority(item, state.retentionMs), file.start, file.end, file.term, file.kind};
  };
  std::sort(eligible.begin(), eligible.end(), [&](size_t a, size_t b) { return key(a) > key(b); });
  for (auto i : eligible) {
    const auto& file = state.replacements[i].file;
    auto record = [&](auto& positions, uint64_t last) {
      auto after = positions.upper_bound(last);
      auto resume = after == positions.begin() ? std::nullopt : std::prev(after)->second;
      positions.erase(positions.lower_bound(file.start), after);
      positions.emplace(file.start, i);
      if (last != UINT64_MAX) positions.try_emplace(last + 1, resume);
    };
    if (state.replacements.needsLogRanges()) record(state.cursor->positions, file.end);
    // A range must extend strictly past the target. Indexing [start,end)
    // separately prevents an older, equal-end file masking such a range.
    if (state.replacements.needsPoints() && file.start < file.end)
      record(state.cursor->crossing, file.end - 1);
    measure(state, pageSize, eligible.size() + limits);
  }
}

void prepare(CoverageState& state, Term owner, size_t pageSize) {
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

  // All snapshots start at 1. Keep the caller's evidence for rechecks.
  std::vector<size_t> eligible;
  for (size_t i = 0; i < state.replacements.size(); ++i) {
    const auto& item = state.replacements[i];
    const auto& file = item.file;
    auto line = limits.upper_bound(file.term);
    if (line != limits.end() && file.end > line->second) continue;
    if (file.kind != File::MERGED_LOG && file.kind != File::SNAPSHOT) continue;
    if (file.kind == File::SNAPSHOT) insertCover(cursor.snapshots, item, state.retentionMs);
    if (state.retentionMs) eligible.push_back(i);
    else if (file.kind == File::MERGED_LOG) cursor.mergeOrder.push_back(i);
    measure(state, pageSize, eligible.size() + limits.size());
  }
  if (state.retentionMs) indexPositions(state, eligible, pageSize, limits.size());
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

void contribute(Covered& result, const ListedFile& witness, size_t& count) {
  if (count == MAX_PLANNING_RECORDS)
    throw std::length_error("too many coverage contributors");
  ++count;
  result.contributors.push_back(witness);
}

const ListedFile* crossing(const CoverageState& state, uint64_t point) {
  const auto& index = state.cursor->crossing;
  auto after = index.upper_bound(point);
  if (after == index.begin() || !std::prev(after)->second) return nullptr;
  return &state.replacements[*std::prev(after)->second];
}

std::optional<Covered> smallLogCoverage(const CoverageState& state, const File& file, size_t& count) {
  const auto& positions = state.cursor->positions;
  auto end = positions.upper_bound(file.end);
  if (end == positions.begin() || !std::prev(end)->second) return std::nullopt;
  Covered result{file, state.replacements[*std::prev(end)->second]};
  result.endpoint = age(result.replacement, *state.retentionMs);
  result.range = Retention::EXPIRED;
  // One witness can win on both sides of a nested, older interval.
  std::set<size_t> seen;
  auto it = positions.upper_bound(file.start);
  if (it == positions.begin()) result.range = Retention::KEPT;
  else --it;
  for (; it != end; ++it) {
    if (!it->second) {
      result.range = Retention::KEPT;
      continue;
    }
    if (!seen.insert(*it->second).second) continue;
    const auto& witness = state.replacements[*it->second];
    contribute(result, witness, count);
    auto status = age(witness, *state.retentionMs);
    if (status == Retention::KEPT || result.range == Retention::EXPIRED) result.range = status;
  }
  return result;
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
  if (state.cutChain.size() > MAX_PLANNING_RECORDS || page.size() > MAX_PLANNING_RECORDS)
    throw std::length_error("coverage page or chain exceeds planning budget");
  state.replacements.checkPage(page, owner);
  if (!state.cursor) {
    if (state.replacements.empty() && state.replacements.forAllFiles()) {
      // A single publication can also supply the cover directly. Keep
      // both clocks together when its exact name is on this page.
      if (state.snapshot && state.merged)
        throw std::invalid_argument("multiple publications require a complete replacement scan");
      for (auto slot : {&state.snapshot, &state.merged}) {
        if (!*slot) continue;
        for (const auto& item : page) {
          if (item.file == (*slot)->file) *slot = item;
        }
        state.replacements.push_back(**slot);
      }
    }
    prepare(state, owner, page.size());
  }
  std::vector<Covered> result;
  if (!state.cursor->valid) {
    // An empty timed result would let restore offer an unverified end.
    if (state.retentionMs) throw std::invalid_argument("invalid coverage chain or owner");
    return result;
  }
  size_t count = 0;
  measure(state, page.size(), 0);
  for (const auto& item : page) {
    const auto& file = item.file;
    if (file.term > owner) continue;
    if (state.retentionMs && file.kind == File::SMALL_LOG) {
      if (auto proof = smallLogCoverage(state, file, count)) {
        measure(state, page.size(), result.size() + 1 + count + proof->contributors.size());
        result.push_back(std::move(*proof));
      }
      continue;
    }
    if (state.retentionMs && (file.kind == File::MERGED_LOG || file.kind == File::SNAPSHOT)) {
      const auto* target = crossing(state, file.end);
      const auto* physical = earliestCover(state, file);
      if (!target && !physical) continue;
      Covered proof{file, target ? *target : *physical};
      if (target) proof.endpoint = age(*target, *state.retentionMs);
      if (physical) {
        proof.range = age(*physical, *state.retentionMs);
        contribute(proof, *physical, count);
      }
      result.push_back(std::move(proof));
      measure(state, page.size(), result.size() + count);
      continue;
    }
    if (file.kind == File::CUT && outside(state, file, owner)) {
      result.push_back({file, *state.ownCut, true});
    } else if (auto cover = earliestCover(state, file); cover && cover->file.term <= owner) {
      result.push_back({file, *cover});
    } else continue;
    if (!state.retentionMs) {
      measure(state, page.size(), result.size());
      continue;
    }
    auto& proof = result.back();
    proof.range = proof.endpoint = proof.outsideChain ? Retention::EXPIRED
                                                     : age(proof.replacement, *state.retentionMs);
    contribute(proof, proof.replacement, count);
    measure(state, page.size(), result.size() + count);
  }
  return result;
}

}  // namespace coworkerd::data
