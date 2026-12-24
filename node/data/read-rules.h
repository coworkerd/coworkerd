#pragma once

#include "keys.h"

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <initializer_list>
#include <map>
#include <memory>
#include <optional>
#include <span>
#include <stdexcept>
#include <string_view>
#include <tuple>
#include <variant>
#include <vector>

// docs/durable-data-format.md §§3, 5. Pure decisions on one database.
// Tests permute listings and supply verification results by file, including
// corrupt files, missing positions, overlapping ranges and late old terms.
namespace coworkerd::data {

// Pause periodic small logs after about 23 days at one per 30 seconds
// without compaction. Leave room to open older histories, drain an owner
// and publish retained commits after a restart. The planner bounds compact
// input, selected logs plus exclusions, and replacement evidence separately.
inline constexpr std::size_t UPLOAD_PRESSURE_RECORDS = 65'536;
inline constexpr std::size_t MAX_PLANNING_RECORDS = 262'144;

namespace read_detail {
// Keep the highest distinct terms below the previous window. The caller
// feeds the same capture again for lower terms. A full window can drop
// its lowest term even if that term recurs later in this pass.
template <class Line>
struct TermWindow {
  std::map<Term, Line> entries;
  std::optional<Term> before;
  bool more = false;

  Line* slot(Term term) {
    if (before && term >= *before) return nullptr;
    auto it = entries.find(term);
    if (it != entries.end()) return &it->second;
    if (entries.size() == MAX_PLANNING_RECORDS) {
      more = true;
      if (term < entries.begin()->first) return nullptr;
      entries.erase(entries.begin());
    }
    return &entries[term];
  }

  // Include logs between lines and below the last line in the final pass.
  bool contains(Term term) const {
    return (!before || term < *before) && (!more || term >= entries.begin()->first);
  }

  bool advance() {
    if (more) before = entries.begin()->first;
    entries.clear();
    bool again = more;
    more = false;
    return again;
  }
};
}  // namespace read_detail

// An answered cut starts after the inherited prefix. A snapshot after
// renewal can replace that boundary before the first new write.
inline bool snapshotCoversCut(const File& snapshot, const File& cut, Term serving) {
  return snapshot.kind == File::SNAPSHOT && cut.kind == File::CUT && cut.start &&
      cut.term <= snapshot.term && snapshot.term <= serving && snapshot.end >= cut.start - 1;
}

struct Excluded {
  File file;
  File boundary;  // cut at start or snapshot after end, strictly higher term
};
struct ReadPlan {
  std::optional<File> snapshot;
  std::vector<File> logs;
  // In descending term order, beginning with the highest. Follow
  // previousCut until the zero pair or a missing (pruned) predecessor.
  std::vector<File> cutChain, outsideChain;
  std::vector<Excluded> excluded;
  uint64_t through;  // 0 for an empty database
  std::size_t peakBufferedRecords = 0;  // compact input records retained across add() calls
  std::size_t peakWorkingRecords = 0;  // including indexes, expansion, replay queue and output
};
struct ReadFailure {
  enum Reason { GAP, DUPLICATE_CUT, INVALID_FILE, PRE_CHECKSUM, POST_CHECKSUM, LIMIT };
  Reason reason;
  uint64_t through;
  File file;
};
struct Verification {
  bool valid;
  uint64_t preChecksum, postChecksum, actualAfterApply;
};

// Feed one complete scan in pages. Borrow names for add() only. Skip
// unknown names. Accept pages in directory order, including log names
// before snapshots. Resolve from the selected snapshot onward including
// overlapping logs. Only the linked cuts draw lines.
// Two distinct cuts of one term fail even outside the chain. Apply §3's
// higher-term lines before choosing the largest eligible snapshot and the
// preferred covering log. Keep only planning state, never raw listing pages.
// Consecutive equal-width logs share one input record. For large histories
// feed cuts and snapshots first, call beginLogs(), then feed the logs of
// the SAME captured listing. Use repeat() below to resolve irregular
// histories at capacity. The caller owns replayable storage. LIMIT
// refuses the whole plan if required evidence or output is too large.
// Never serve a partial prefix or retry a resource failure as a gap.
//
// On GAP start a fresh planner and list from the beginning. Report a gap
// only if the fresh scan also shows one (§3 rule 6). A reader without a
// term requires identical names on two complete non-overlapping scans.
// It uses a covered file only during retention, even if still listed (§10).
class ReadPlanner {
public:
  virtual ~ReadPlanner() = default;
  virtual void add(std::span<const std::string_view> relativeNames) = 0;
  virtual void beginLogs() {}  // fakes may collect both passes and resolve at finish()
  // Before finish(), while repeat() returns true, add the complete
  // captured query again (all kinds, no further beginLogs()). The
  // caller owns the capture and must abort on any incomplete pass.
  virtual bool repeat() { return false; }
  virtual std::variant<ReadPlan, ReadFailure> finish() = 0;
};
std::unique_ptr<ReadPlanner> newPlanner();
// Check the file itself, then pre only on exact joins, then post on every
// apply (including a log applied from its middle).
std::optional<ReadFailure> verify(const ReadPlan&, const std::function<Verification(const File&)>&);

// Keep both timestamps from the page that actually listed the replacement.
// Never substitute the obsolete file's page time or the node wall clock.
enum class Retention { KEPT, EXPIRED, UNKNOWN };
struct ListedFile {
  File file;
  uint64_t lastModifiedUnixMs, pageDateUnixMs;

  Retention age(uint64_t period) const {
    if (!lastModifiedUnixMs || pageDateUnixMs < lastModifiedUnixMs) return Retention::UNKNOWN;
    return pageDateUnixMs - lastModifiedUnixMs >= period ? Retention::EXPIRED : Retention::KEPT;
  }
  // Independent proof of expiry wins. Otherwise an unknown clock
  // prevents restore. Within a class prefer the earliest LastModified.
  auto priority(std::optional<uint64_t> period) const {
    auto status = period ? age(*period) : Retention::EXPIRED;
    return std::pair{status == Retention::EXPIRED ? 0 : status == Retention::UNKNOWN ? 1 : 2,
        lastModifiedUnixMs};
  }
};
struct Covered {
  File obsolete;
  // In timed queries prefer the endpoint witness here when it differs
  // from the physical replacement. Pruning must use contributors below.
  ListedFile replacement;
  // Off-chain cuts may go as soon as our own cut is present. All other
  // cuts require a covering snapshot and the normal retention checks.
  bool outsideChain = false;
  // With retentionMs set, only an EXPIRED range can be pruned, after
  // rechecking every contributor, the latest term and the lease. The
  // range and endpoint must both be KEPT for this file to offer its end.
  // A different file can still offer that point. UNKNOWN needs fresh evidence.
  Retention range = Retention::KEPT;
  Retention endpoint = Retention::KEPT;
  // Only physical replacements. An endpoint-only witness can rule out
  // a restore point without authorizing deletion, even with no contributors.
  std::vector<ListedFile> contributors;
};

// Bound evidence while the caller collects it, before building the
// index. Discard the sweep on length_error, including for a restore.
class ReplacementFiles {
public:
  ReplacementFiles() = default;
  ReplacementFiles(std::initializer_list<ListedFile> items) {
    for (const auto& item : items) push_back(item);
  }
  // For a bounded pass over a large listing, choose the victims before
  // collecting the same complete evidence. A merge can also cross the
  // end of another merge or snapshot. Keep all snapshot boundaries.
  static ReplacementFiles forPage(std::span<const ListedFile> victims) {
    ReplacementFiles result;
    result.scoped = true;
    for (const auto& item : victims) {
      const auto& file = item.file;
      result.scope.include(file.kind == File::SMALL_LOG ? file.start : file.end, file.end);
      if (file.kind == File::SMALL_LOG) result.logs.include(file.start, file.end);
      else if (file.kind != File::CUT) result.points.include(file.end, file.end);
    }
    return result;
  }
  void push_back(const ListedFile& item) {
    if (scoped && item.file.kind == File::MERGED_LOG &&
        !logs.intersects(item.file.start, item.file.end) &&
        !points.intersects(item.file.start, item.file.end - 1)) {
      if (item.file.term > skipped) skipped = item.file.term;
      return;
    }
    if (stage == COMPLETE) throw std::logic_error("replacement pass already complete");
    ++seen;
    if (stage == SELECT) return select(item);
    if (stage == LINES) return boundary(item);
    if (files.size() == MAX_PLANNING_RECORDS) {
      if (!scoped) throw std::length_error("too many replacement files");
      // The caller can feed these names again. Retain every term's
      // strictest snapshot line before discarding individual identities.
      stage = LINES;
      for (const auto& prior : files) boundary(prior);
      peak = files.size() + limits.entries.size();
      files.clear();
    }
    if (stage == LINES) boundary(item);
    else files.push_back(item);
  }
  auto begin() { return files.begin(); }
  auto end() { return files.end(); }
  auto begin() const { return files.begin(); }
  auto end() const { return files.end(); }
  bool empty() const { return files.empty(); }
  std::size_t size() const { return files.size(); }
  const ListedFile& operator[](std::size_t i) const { return files[i]; }
  bool forAllFiles() const { return !scoped; }
  bool needsLogRanges() const { return !scoped || logs.last != 0; }
  bool needsPoints() const { return !scoped || points.last != 0; }
  void checkPage(std::span<const ListedFile> page, Term owner,
      std::optional<uint64_t> retentionMs) const {
    if (stage == COMPLETE && period != retentionMs)
      throw std::invalid_argument("changed retention requires a new replacement scan");
    if (stage == LINES || stage == SELECT)
      throw std::length_error("replacement evidence needs a complete repeat pass");
    if (!scoped) return;
    if (skipped > owner) throw std::invalid_argument("replacement above owner term");
    for (const auto& item : page) {
      const auto& file = item.file;
      if (file.kind == File::CUT) {
        if (stage == COMPLETE && !scope.contains(file.end, file.end))
          throw std::invalid_argument("cut outside replacement query");
        continue;
      }
      if (file.kind == File::SMALL_LOG ? !logs.contains(file.start, file.end)
                                       : !points.contains(file.end, file.end))
        throw std::invalid_argument("victim outside replacement query");
    }
  }

private:
  std::vector<ListedFile> files;
  bool scoped = false;
  struct Range {
    uint64_t first = UINT64_MAX, last = 0;
    void include(uint64_t start, uint64_t end) {
      if (start < first) first = start;
      if (end > last) last = end;
    }
    bool intersects(uint64_t start, uint64_t end) const {
      return start <= end && start <= last && end >= first;
    }
    bool contains(uint64_t start, uint64_t end) const {
      return start >= first && end <= last;
    }
  } logs, points, scope;
  Term skipped{};

  friend struct CoverageState;
  enum { COLLECT, LINES, SELECT, COMPLETE } stage = COLLECT;
  std::size_t expected = 0, seen = 0, peak = 0;
  std::optional<uint64_t> period;
  struct Limit { uint64_t end = UINT64_MAX; };
  read_detail::TermWindow<Limit> limits;
  uint64_t higher = UINT64_MAX;
  std::map<std::tuple<File::Kind, uint64_t, uint64_t, bool>, std::size_t> slots;

  void draw(Term term, uint64_t end) {
    if (auto* line = limits.slot(term)) line->end = std::min(line->end, end);
  }
  void boundary(const ListedFile& item) {
    skipped = std::max(skipped, item.file.term);
    if (item.file.kind == File::SNAPSHOT) draw(item.file.term, item.file.end);
  }
  void select(const ListedFile& item) {
    const auto& file = item.file;
    if (!limits.contains(file.term)) return;
    const auto line = limits.entries.upper_bound(file.term);
    if (file.end > (line == limits.entries.end() ? higher : line->second.end)) return;
    if (!scope.intersects(file.start, file.end)) return;
    // Eligible ranges of the same kind have identical effects inside
    // the query when both clipped edges agree. Preserve the distinction
    // between ending at the last point and spanning it.
    auto key = std::tuple{file.kind, std::max(file.start, scope.first),
        std::min(file.end, scope.last), file.end > scope.last};
    auto it = slots.find(key);
    if (it != slots.end()) {
      auto& best = files[it->second];
      if (item.priority(period) < best.priority(period)) best = item;
      return;
    }
    if (files.size() == MAX_PLANNING_RECORDS) throw std::length_error("too many distinct query ranges");
    slots.emplace(key, files.size());
    files.push_back(item);
  }
};

// Scratch space for coveredFiles. Each merge or snapshot adds at most
// two boundaries per timed index. A null index starts a gap.
struct CoverageCursor {
  std::map<uint64_t, ListedFile> snapshots, merges;
  std::map<uint64_t, std::optional<std::size_t>> positions, crossing;
  std::vector<std::size_t> mergeOrder;
  std::size_t next = 0;
  std::size_t peakWorkingRecords = 0;  // including all indexes, page and results
  bool valid = false;
};

// One state per complete scan. Before visiting victims in directory
// order, supply the counting cut chain and all listed snapshots and
// merged logs, including those not chosen for replay. Keep no raw pages.
// Fill replacements across pages before the first call. For a single
// publication without a full scan, supply only snapshot or only merged.
// Supplying both without replacements throws invalid_argument. Reset
// cursor before changing evidence, term or period. A reduced scan
// needs a fresh state and a full feed after any such change.
struct CoverageState {
  std::optional<ListedFile> snapshot, merged;
  // Seed from the verified plan after our cut is present. An incomplete
  // scan can never establish that a cut is outside the chain.
  std::vector<File> cutChain;
  std::optional<ListedFile> ownCut;
  ReplacementFiles replacements;
  std::optional<CoverageCursor> cursor;
  std::optional<uint64_t> retentionMs;

  // After forPage(), feed the complete replacement stream in a
  // do/while (state.repeat(page, owner)) loop before coveredFiles().
  // On overflow each pair of passes resolves a descending window of
  // terms, then keeps one witness per distinct effect in the query.
  // The strictest higher line carries across windows.
  bool repeat(std::span<const ListedFile> page, Term owner) {
    auto& r = replacements;
    if (r.stage == ReplacementFiles::COLLECT || r.stage == ReplacementFiles::COMPLETE) return false;
    if (page.size() > MAX_PLANNING_RECORDS || cutChain.size() > MAX_PLANNING_RECORDS)
      throw std::length_error("coverage page or chain exceeds planning budget");
    if (r.skipped > owner) throw std::invalid_argument("replacement above owner term");
    if (!r.expected) {
      r.expected = r.seen;
      r.period = retentionMs;
    }
    if (r.expected != r.seen || r.period != retentionMs)
      throw std::invalid_argument("inconsistent replacement pass");
    r.seen = 0;
    auto& lines = r.limits.entries;
    if (r.stage == ReplacementFiles::LINES) {
      for (const auto& cut : cutChain) r.draw(cut.term, cut.start - 1);
      uint64_t through = r.higher;
      for (auto it = lines.rbegin(); it != lines.rend(); ++it) {
        through = std::min(through, it->second.end);
        it->second.end = through;
      }
      r.stage = ReplacementFiles::SELECT;
      return true;
    }
    r.peak = std::max(r.peak, r.files.size() + r.slots.size() + lines.size());
    if (!lines.empty()) r.higher = lines.begin()->second.end;
    if (r.limits.advance()) {
      r.stage = ReplacementFiles::LINES;
      return true;
    }
    r.slots.clear();
    r.stage = ReplacementFiles::COMPLETE;
    return false;
  }
  std::size_t collectionPeak() const { return replacements.peak; }

  // On capacity failure first shrink the victim page. If a single
  // small log still does not fit, bisect its logical range and replay
  // the same evidence into forPage(page()) with a fresh state each time.
  // The caller saves or confirms every batch's witnesses. Only the
  // original object can be removed, and only after finish() succeeds.
  class Slices {
  public:
    struct Result {
      File obsolete;
      Retention range, endpoint;
    };

    explicit Slices(ListedFile victim)
        : part(victim), result{victim.file, Retention::EXPIRED, Retention::KEPT} {
      if (part.file.kind != File::SMALL_LOG || !part.file.start || part.file.end < part.file.start)
        throw std::invalid_argument("only small logs can be split for coverage");
    }
    std::span<const ListedFile> page() const { return {&part, done ? 0u : 1u}; }
    void split() {
      if (done || part.file.start == part.file.end)
        throw std::length_error("coverage cannot be narrowed further");
      pending.push_back(part.file.end);
      part.file.end = part.file.start + (part.file.end - part.file.start) / 2;
    }
    void accept(std::span<const Covered> proofs) {
      if (done || proofs.size() > 1 || (!proofs.empty() && proofs.front().obsolete != part.file))
        throw std::invalid_argument("wrong coverage interval");
      auto status = proofs.empty() ? Retention::KEPT : proofs.front().range;
      if (status == Retention::KEPT || result.range == Retention::EXPIRED) result.range = status;
      if (pending.empty()) {
        result.endpoint = proofs.empty() ? Retention::KEPT : proofs.front().endpoint;
        done = true;
      } else {
        part.file.start = part.file.end + 1;
        part.file.end = pending.back();
        pending.pop_back();
      }
    }
    Result finish() const {
      if (!done) throw std::logic_error("incomplete coverage query");
      return result;
    }
  private:
    ListedFile part;
    Result result;
    std::vector<uint64_t> pending;  // at most 64 ends by bisection
    bool done = false;
  };
};
// Set retentionMs (including zero) for pruning and restore. For small
// logs combine qualifying ranges per position, including equal ends.
// A retained merge or snapshot loses its point only to a replacement
// extending strictly past it. An omitted file is kept. A call returns
// at most MAX_PLANNING_RECORDS contributor entries in total. Discard
// a failed query. Retry length_error with a smaller scope if possible.
// Invalid links or a superseded owner throw invalid_argument.
// With retentionMs unset, report only the earliest single full cover
// for structural queries, without an age decision.
std::vector<Covered> coveredFiles(std::span<const ListedFile> page, Term owner, CoverageState&);

// Supply a directory model to opening and compaction tests independently of
// the file codec. No I/O or LTX implementation is required by this interface.
class ReadRules {
public:
  virtual ~ReadRules() = default;
  virtual std::unique_ptr<ReadPlanner> newPlanner() const = 0;
  virtual std::optional<ReadFailure> verify(const ReadPlan&,
      const std::function<Verification(const File&)>&) const = 0;
  virtual std::vector<Covered> coveredFiles(std::span<const ListedFile> page, Term,
      CoverageState&) const = 0;
};

}  // namespace coworkerd::data
