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

// Directory order puts logs before snapshots. A run preserves the exact
// names of adjacent equal-width logs or snapshots at consecutive ends.
struct Run {
  File first;
  uint64_t last;
  const File* boundary = nullptr;
  bool summary = false;

  bool append(const File& file) {
    if (summary || file.kind != first.kind || file.term != first.term || file.kind == File::CUT)
      return false;
    if (file.kind == File::SNAPSHOT) {
      if (last != file.end - 1) return false;
    } else if (last != file.start - 1 || file.end - file.start != first.end - first.start) {
      return false;
    }
    last = file.end;
    return true;
  }

  // Jump directly to the exact file covering a position in the run.
  File at(uint64_t position) const {
    const auto width = first.end - first.start + 1;
    const auto skip = (position - first.start) / width * width;
    auto file = first;
    file.start += skip;
    file.end += skip;
    return file;
  }

  // Only excluded files need individual reports before selection. Clip
  // the whole file that crosses the line, even if it starts below it.
  bool clip(ReadPlan& plan) {
    if (summary) {
      if (!plan.snapshot || last > plan.snapshot->end || (boundary && last > limit(*boundary)))
        return false;
      last = 0;
      return true;
    }
    if (!boundary || last <= limit(*boundary)) return true;
    auto file = at(std::max(first.start, limit(*boundary) + 1));
    const auto original = last;
    last = file.start - 1;
    for (;;) {
      if (plan.excluded.size() == MAX_PLANNING_RECORDS) return false;
      plan.excluded.push_back({file, *boundary});
      if (file.end == original) return true;
      file = at(file.end + 1);
    }
  }
};

// One event and one active name per run. Advancing past a long merge
// skips the small logs inside it without expanding them. A shorter log
// of a higher term still leaves a longer overlap available on the next step.
std::optional<ReadFailure> extend(ReadPlan& plan, std::vector<Run>& runs, size_t buffered,
    std::optional<uint64_t> omittedStart = {}) {
  using Event = std::pair<uint64_t, size_t>;
  std::priority_queue<Event, std::vector<Event>, std::greater<>> events;
  auto better = [&](size_t a, size_t b) {
    const auto& x = runs[a].first;
    const auto& y = runs[b].first;
    return x == y ? a < b : lowerPriority(y, x);
  };
  std::set<size_t, decltype(better)> active(better);
  auto measure = [&] {
    plan.peakWorkingRecords = std::max(plan.peakWorkingRecords,
        buffered + events.size() + active.size() + retained(plan));
  };
  const auto initial = plan.through;
  for (size_t i = 0; i < runs.size(); ++i) {
    auto& run = runs[i];
    if (run.first.kind == File::SNAPSHOT || run.first.kind == File::CUT) continue;
    if (!run.clip(plan)) return ReadFailure{ReadFailure::LIMIT, 0, run.first};
    if (run.last >= run.first.start && run.last > plan.through) events.emplace(run.first.start, i);
  }
  measure();
  while (plan.through < UINT64_MAX) {
    auto position = plan.through + 1;
    // At the first position the window includes the best of the overflow.
    // Stop before any later decision could depend on an omitted file.
    if (plan.through != initial && omittedStart && position >= *omittedStart) break;
    while (!events.empty() && events.top().first <= position) {
      auto i = events.top().second;
      events.pop();
      auto& run = runs[i];
      active.erase(i);  // the order depends on first, so erase before advancing
      if (run.last < position) continue;
      run.first = run.at(position);
      active.insert(i);
      if (run.first.end != UINT64_MAX) events.emplace(run.first.end + 1, i);
      measure();
    }
    if (active.empty()) {
      if (!events.empty()) return ReadFailure{ReadFailure::GAP, plan.through, runs[events.top().second].first};
      if (!plan.cutChain.empty() && plan.cutChain.front().start > position)
        return ReadFailure{ReadFailure::GAP, plan.through, plan.cutChain.front()};
      break;
    }
    const auto& winner = runs[*active.begin()].first;
    if (plan.logs.size() + plan.excluded.size() == MAX_PLANNING_RECORDS)
      return ReadFailure{ReadFailure::LIMIT, 0, winner};
    plan.logs.push_back(winner);
    plan.through = winner.end;
    measure();
  }
  return std::nullopt;
}

class Planner final: public ReadPlanner {
public:
  void add(std::span<const std::string_view> names) override {
    if (pass == COMPLETE) throw std::logic_error("completed planning pass");
    seen += names.size();
    if (failure) return;
    for (auto name : names) {
      auto file = parseFileName(name);
      if (!file) continue;
      if (pass != NORMAL) {
        collect(*file);
        if (failure) return;
        continue;
      }
      const File* line = nullptr;
      if (logsOnly) {
        if (file->kind == File::CUT || file->kind == File::SNAPSHOT)
          throw std::invalid_argument("boundary after log pass started");
        line = fence(file->term);
        if (plan.snapshot && file->end <= plan.snapshot->end && (!line || file->end <= limit(*line)))
          continue;  // no replay or exclusion record needed
      }
      if (!runs.empty() && runs.back().append(*file)) continue;
      if (runs.size() == MAX_PLANNING_RECORDS) {
        compacted = true;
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
    // Even a failed pass had live runs, lines and partial output.
    measure();
    runs.clear();
  }

  bool repeat() override {
    if (pass == NORMAL) {
      if (!compacted || (failure && failure->reason != ReadFailure::LIMIT)) return false;
      // A lossy summary may hide a needed name. Start over from the
      // capture, keeping only cuts and the lowest snapshot of each term.
      failure.reset();
      auto input = plan.peakBufferedRecords;
      auto peak = std::max(plan.peakWorkingRecords, runs.size() + lines.size() + retained(plan));
      runs.clear();
      lines.clear();
      plan = {};
      plan.peakBufferedRecords = input;
      plan.peakWorkingRecords = std::max(peak, input);
      logsOnly = true;
      expected = seen;
      seen = 0;
      pass = BOUNDARIES;
      return true;
    }
    if (failure || pass == COMPLETE) return false;
    if (expected != seen) throw std::invalid_argument("inconsistent planning pass");
    seen = 0;
    if (pass == BOUNDARIES) {
      resolveWindow();
      pass = NAMES;
    } else if (pass == NAMES) {
      if (boundaries.more) {
        higher = boundaries.entries.begin()->second.line;
        measure();  // the outgoing line and the old window are both live
      }
      if (boundaries.advance()) {
        pass = BOUNDARIES;
      } else {
        higher.reset();
        plan.through = plan.snapshot ? plan.snapshot->end : 0;
        pass = WINDOW;
      }
    } else {
      failure = extend(plan, runs, runs.size() + rejected.size(), omittedStart);
      runs.clear();
      if (!omittedStart || plan.through == UINT64_MAX) pass = COMPLETE;
      omittedStart.reset();
    }
    return !failure && pass != COMPLETE;
  }

  std::variant<ReadPlan, ReadFailure> finish() override {
    if (failure) return *failure;
    if (pass == COMPLETE) return std::move(plan);
    if (pass != NORMAL) throw std::logic_error("incomplete planning pass");
    if (!logsOnly) failure = resolveBoundaries();
    if (failure) return *failure;
    plan.through = plan.snapshot ? plan.snapshot->end : 0;
    if (auto error = extend(plan, runs, runs.size() + lines.size())) return *error;
    return std::move(plan);
  }

private:
  const File* fence(Term term) const {
    auto it = std::lower_bound(lines.begin(), lines.end(), term,
        [](const File& boundary, Term term) { return boundary.term > term; });
    return it == lines.begin() ? nullptr : &*std::prev(it);
  }

  void measure() {
    auto live = runs.size() + lines.size() + retained(plan) + rejected.size() +
        boundaries.entries.size() + higher.has_value();
    plan.peakWorkingRecords = std::max(plan.peakWorkingRecords, live);
  }

  void chooseSnapshot(const File& file) {
    if (!plan.snapshot || std::tie(file.end, file.term) > std::tie(plan.snapshot->end, plan.snapshot->term))
      plan.snapshot = file;
  }

  bool includeCut(const File& cut, const File* line) {
    // A late cut beyond a higher line cannot demand a ruled-out prefix.
    if ((line && cut.start > limit(*line)) ||
        (!plan.cutChain.empty() && plan.cutChain.back().previousCut != cut.term)) {
      plan.outsideChain.push_back(cut);
      return false;
    }
    plan.cutChain.push_back(cut);
    return true;
  }

  // The current term's files see only the incoming line. Save the
  // strictest outgoing line for terms below it, including the next window.
  void resolveWindow() {
    auto line = higher;
    for (auto it = boundaries.entries.rbegin(); it != boundaries.entries.rend(); ++it) {
      auto& mark = it->second;
      if (mark.cutStart) {
        File cut{File::CUT, mark.cutStart, mark.cutStart, it->first, mark.previous};
        if (plan.cutChain.size() + plan.outsideChain.size() == MAX_PLANNING_RECORDS) {
          failure = ReadFailure{ReadFailure::LIMIT, 0, cut};
          return;
        }
        if (includeCut(cut, line ? &*line : nullptr)) line = cut;
      }
      // As in resolveBoundaries(), a snapshot wins a tie with its
      // own cut but never replaces an equally strict higher line.
      if (mark.snapshotEnd && (!line || mark.snapshotEnd < limit(*line) ||
          (line->term == it->first && mark.snapshotEnd == limit(*line))))
        line = File{File::SNAPSHOT, 1, mark.snapshotEnd, it->first};
      mark.line = line;
    }
    measure();
  }

  void collect(const File& file) {
    if (pass == BOUNDARIES) {
      if (file.kind != File::SNAPSHOT && file.kind != File::CUT) return;
      auto mark = boundaries.slot(file.term);
      if (!mark) return;
      if (file.kind == File::CUT) {
        if (mark->cutStart && (mark->cutStart != file.start || mark->previous != file.previousCut)) {
          failure = ReadFailure{ReadFailure::DUPLICATE_CUT, 0, file};
          return;
        }
        mark->cutStart = file.start;
        mark->previous = file.previousCut;
      } else if (!mark->snapshotEnd || file.end < mark->snapshotEnd) mark->snapshotEnd = file.end;
      return;
    }
    if (file.kind == File::CUT) return;
    auto key = std::tuple{file.term, file.kind, file.start, file.end};
    if (pass == NAMES) {
      if (!boundaries.contains(file.term)) return;
      auto it = boundaries.entries.upper_bound(file.term);
      const auto& line = it == boundaries.entries.end() ? higher : it->second.line;
      if (line && file.end > limit(*line)) {
        if (plan.excluded.size() == MAX_PLANNING_RECORDS) {
          failure = ReadFailure{ReadFailure::LIMIT, 0, file};
          return;
        }
        plan.excluded.push_back({file, *line});
        if (file.kind != File::SNAPSHOT) rejected.insert(key);
      } else if (file.kind == File::SNAPSHOT) chooseSnapshot(file);
    } else if (file.kind != File::SNAPSHOT && file.end > plan.through && !rejected.contains(key)) {
      Run candidate{file, file.end, nullptr};
      if (runs.size() < MAX_PLANNING_RECORDS) {
        runs.push_back(candidate);
      } else {
        // Keep the best candidate at through+1 in the last slot, or
        // the earliest future start if none in the overflow can join.
        auto position = plan.through + 1;
        const auto& prior = runs.back().first;
        auto a = std::max(position, file.start), b = std::max(position, prior.start);
        if (a < b || (a == b && lowerPriority(prior, file))) std::swap(candidate, runs.back());
        if (!omittedStart || candidate.first.start < *omittedStart) omittedStart = candidate.first.start;
      }
    }
    measure();
  }

  // A final snapshot can prove an entire older term's logs redundant
  // even if interrupted deletion left arbitrary holes. Keep one maximum
  // per term. A summary that could affect replay OR an exclusion fails
  // closed at selection. For same-term snapshots the earliest end
  // fences lower terms and the greatest end can seed replay.
  bool summarize() {
    std::sort(runs.begin(), runs.end(), [](const Run& a, const Run& b) {
      return a.first.term > b.first.term;
    });
    auto out = runs.begin();
    auto logs = runs.end(), snapshots = runs.end();
    for (const auto& run : runs) {
      if (run.first.kind == File::CUT) {
        *out++ = run;
        continue;
      }
      auto& summary = run.first.kind == File::SNAPSHOT ? snapshots : logs;
      if (summary == runs.end() || summary->first.term != run.first.term) {
        summary = out++;
        *summary = run;
      } else {
        summary->summary = true;
        if (run.first.end < summary->first.end) summary->first = run.first;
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
        } else {
          auto newest = file;
          newest.end = next->last;
          while (boundary && newest.end > limit(*boundary) && newest.end >= file.end) {
            if (next->summary || plan.excluded.size() == MAX_PLANNING_RECORDS)
              return ReadFailure{ReadFailure::LIMIT, 0, file};
            plan.excluded.push_back({newest, *boundary});
            --newest.end;
          }
          if (newest.end < file.end) continue;
          chooseSnapshot(newest);
          draw(file);
        }
      }
      if (cut && includeCut(*cut, boundary)) draw(*cut);
      if (logsOnly && below != boundary) lines.push_back(*below);
      boundary = below;  // No line applies to a file in its own term.
      first = next;
    }
    plan.peakWorkingRecords = std::max({plan.peakWorkingRecords, plan.peakBufferedRecords,
        runs.size() + lines.size() + retained(plan)});
    return std::nullopt;
  }

  ReadPlan plan{};
  bool logsOnly = false;
  bool compacted = false;
  size_t expected = 0, seen = 0;
  enum { NORMAL, BOUNDARIES, NAMES, WINDOW, COMPLETE } pass = NORMAL;
  struct Mark {
    uint64_t cutStart = 0, snapshotEnd = 0;
    std::optional<Term> previous;
    std::optional<File> line;
  };
  read_detail::TermWindow<Mark> boundaries;
  std::optional<File> higher;
  std::set<std::tuple<Term, File::Kind, uint64_t, uint64_t>> rejected;
  std::optional<uint64_t> omittedStart;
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

// Once two covers have started, a longer one with better evidence wins
// every future query that the other could win. Keep only undominated ends.
using Covers = std::map<uint64_t, ListedFile>;
void insertCover(Covers& covers, const ListedFile& item, std::optional<uint64_t> period = {}) {
  auto end = item.file.end;
  auto it = covers.lower_bound(end);
  const auto rank = item.priority(period);
  if (it != covers.end()) {
    if (it->second.priority(period) <= rank) return;
    if (it->first == end) it = covers.erase(it);
  }
  while (it != covers.begin() && std::prev(it)->second.priority(period) >= rank)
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
    return std::tuple{item.priority(state.retentionMs), file.start, file.end, file.term, file.kind};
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
  cursor.peakWorkingRecords = pageSize + state.cutChain.size() + state.collectionPeak();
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

  measure(state, pageSize, limits.size());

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
  result.endpoint = result.replacement.age(*state.retentionMs);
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
    auto status = witness.age(*state.retentionMs);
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
  state.replacements.checkPage(page, owner, state.retentionMs);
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
      if (target) proof.endpoint = target->age(*state.retentionMs);
      if (physical) {
        proof.range = physical->age(*state.retentionMs);
        // A physically expired merge cannot itself supply its end.
        // An equal-end snapshot is evaluated separately as its own file.
        if (proof.range == Retention::EXPIRED && proof.endpoint != Retention::EXPIRED) {
          proof.endpoint = Retention::EXPIRED;
          proof.replacement = *physical;
        }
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
                                                     : proof.replacement.age(*state.retentionMs);
    contribute(proof, proof.replacement, count);
    measure(state, page.size(), result.size() + count);
  }
  return result;
}

}  // namespace coworkerd::data
