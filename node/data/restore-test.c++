#include "restore.h"
#include "object-store-test-support.h"

#include <kj/debug.h>

#include <algorithm>
#include <array>
#include <deque>
#include <map>
#include <set>
#include <stdexcept>

namespace {
using namespace coworkerd;
using namespace coworkerd::data;

void check(bool ok, const char* message) {
  if (!ok) throw std::runtime_error(message);
}

const Database database{{std::string(64, 'a'), std::string(64, 'b')}, 0};
// Independent SHA-256 of BE32(512), BE32(1), BE32(1), then 512 'X' bytes.
constexpr char onePageDigest[] = "76d85d51dae338869d37a7b775deeea03c8de855763bff731c4c01c8276fd0f4";

void pageOrders() {
  const std::array<KeptFile, 4> files{{
    {{File::SNAPSHOT, 1, 3, {1, 1}}, 100, 31, onePageDigest},
    {{File::SMALL_LOG, 4, 5, {1, 1}}, 100, 51, onePageDigest},
    {{File::CUT, 6, 6, {1, 2}}, 0, 0, {}},
    {{File::MERGED_LOG, 6, 9, {1, 2}}, 200, 91, onePageDigest},
  }};
  std::array order{0, 1, 2, 3};
  do {
    const std::array ordered{files[order[0]], files[order[1]], files[order[2]], files[order[3]]};
    for (size_t split = 0; split <= ordered.size(); ++split) {
      auto at = [&](int64_t time) {
        auto page = std::span(ordered);
        auto best = restorePoint(database, page.first(split), time, std::nullopt);
        return restorePoint(database, page.subspan(split), time, best);
      };
      check(!at(99), "no file ended before the first commit");
      for (auto time : {100, 101, 199}) {
        auto point = at(time);
        check(point && point->database == database && point->through == 5 && point->checksum == 51,
            "choose the last commit at the boundary without interpolating a merged log");
      }
      auto end = at(200);
      check(end && end->through == 9 && end->checksum == 91, "include the merged file at its end time");
    }
  } while (std::next_permutation(order.begin(), order.end()));

  auto snapshot = restorePoint(database, std::span(files).first(1), 100, std::nullopt);
  check(snapshot && snapshot->through == 3 && snapshot->checksum == 31, "snapshot alone is a restore point");
  try {
    restorePoint(Database{database.object, 1}, {}, 100, snapshot);
  } catch (const std::invalid_argument&) {
    return;
  }
  throw std::runtime_error("carried a bookmark into another database");
}

// Small, independent models of the adjacent modules. The histories below
// use at most one cut and two writers.
struct Guard {
  std::set<std::string> seen;
  void advance(std::string_view token) {
    if (!seen.emplace(token).second) throw std::runtime_error("repeated token");
  }
};

struct Planner final: ReadPlanner {
  std::vector<File> files;
  void add(std::span<const std::string_view> names) override {
    for (auto name : names) if (auto file = parseFileName(name)) files.push_back(*file);
  }
  std::variant<ReadPlan, ReadFailure> finish() override {
    ReadPlan plan{};
    std::vector<File> logs, boundaries;
    for (const auto& file : files)
      if (file.kind == File::CUT || file.kind == File::SNAPSHOT) boundaries.push_back(file);
    for (const auto& f : files) {
      if (f.kind == File::CUT) {
        plan.cutChain.push_back(f);
        continue;
      }
      auto line = std::ranges::find_if(boundaries, [&](const File& other) {
        return other.term > f.term && ((other.kind == File::CUT && f.end >= other.start) ||
            (other.kind == File::SNAPSHOT && f.end > other.end));
      });
      if (line != boundaries.end()) plan.excluded.push_back({f, *line});
      else if (f.kind != File::SNAPSHOT) logs.push_back(f);
      else if (!plan.snapshot || f.end > plan.snapshot->end) plan.snapshot = f;
    }
    if (plan.snapshot) plan.through = plan.snapshot->end;
    for (;;) {
      const File* choice = nullptr;
      const File* later = nullptr;
      for (const auto& log : logs) {
        if (log.end <= plan.through) continue;
        if (log.start - 1 > plan.through) later = &log;
        else if (!choice || preferLog(log, *choice) ||
            (log.term == choice->term && log.end == choice->end && log.start > choice->start)) choice = &log;
      }
      if (!choice) {
        if (later) return ReadFailure{ReadFailure::GAP, plan.through, *later};
        return plan;
      }
      plan.logs.push_back(*choice);
      plan.through = choice->end;
    }
  }
};

struct Covers {
  enum class Age { KEPT, EXPIRED, UNKNOWN };
  struct Decision {
    File obsolete;
    Age range, endpoint;
  };

  // Model the pending interval API independently of the shared reader.
  struct Slices {
    Decision combined;
    std::vector<ListedFile> pending;
    explicit Slices(ListedFile victim)
        : combined{victim.file, Age::EXPIRED, Age::UNKNOWN}, pending{victim} {}
    std::span<const ListedFile> page() const {
      if (pending.empty()) return {};
      return {&pending.back(), 1};
    }
    void split() {
      auto left = pending.back();
      check(left.file.start < left.file.end, "unsplittable query");
      left.file.end = left.file.start + (left.file.end - left.file.start) / 2;
      pending.back().file.start = left.file.end + 1;
      pending.push_back(left);
    }
    void accept(std::span<const Decision> proofs) {
      check(proofs.empty() || (proofs.size() == 1 && proofs.front().obsolete == pending.back().file),
          "coverage used a different interval");
      auto age = proofs.empty() ? Age::KEPT : proofs.front().range;
      if (combined.range == Age::EXPIRED || age == Age::KEPT) combined.range = age;
      if (pending.back().file.end == combined.obsolete.end)
        combined.endpoint = proofs.empty() ? Age::KEPT : proofs.front().endpoint;
      pending.pop_back();
    }
    Decision finish() const {
      check(pending.empty(), "incomplete coverage");
      return combined;
    }
  };

  std::vector<File> cutChain;
  struct Replacements: std::deque<ListedFile> {
    uint64_t first = UINT64_MAX, last = 0;
    static Replacements forPage(std::span<const ListedFile> files) {
      Replacements result;
      for (const auto& item : files) {
        auto start = item.file.kind == File::SMALL_LOG ? item.file.start : item.file.end;
        result.first = std::min(result.first, start);
        result.last = std::max(result.last, item.file.end);
      }
      return result;
    }
    void push_back(ListedFile item) {
      if (item.file.kind == File::MERGED_LOG && (item.file.start > last || item.file.end < first)) return;
      if (size() == 65536) throw std::length_error("replacement budget");
      std::deque<ListedFile>::push_back(item);
    }
  } replacements;
  std::optional<uint64_t> retentionMs;
  bool repeat(std::span<const ListedFile>, Term) { return false; }
};

struct Rules {
  std::unique_ptr<ReadPlanner> newPlanner() const { return std::make_unique<Planner>(); }
  using Age = Covers::Age;
  using Decision = Covers::Decision;

  // Independent model for these short histories. Check every position
  // rather than indexing intervals as the real directory reader does.
  std::vector<Decision> coveredFiles(std::span<const ListedFile> files, Term, const Covers& state) const {
    check(state.retentionMs.has_value(), "missing retention period");
    std::vector<Decision> result;
    for (const auto& item : files) {
      const auto& f = item.file;
      auto age = [&](uint64_t position, bool endpoint = false) {
        auto answer = Age::KEPT;
        for (const auto& cover : state.replacements) {
          const auto& c = cover.file;
          if (c.start > position || c.end < position) continue;
          if (f.kind != File::SMALL_LOG) {
            if (endpoint && c.end == position) continue;
            if (!endpoint && (c.kind == File::MERGED_LOG ||
                (f.kind == File::SNAPSHOT && f.end == c.end))) continue;
          }
          auto start = cover.lastModifiedUnixMs;
          auto now = cover.pageDateUnixMs;
          // Even a zero period needs a valid clock before it proves expiry.
          if (!start || now < start) answer = Age::UNKNOWN;
          else if (now - start >= *state.retentionMs) return Age::EXPIRED;
        }
        return answer;
      };
      auto endpoint = age(f.end, true);
      auto range = age(f.end);
      if (endpoint == Age::KEPT && range == Age::KEPT) continue;
      if (f.kind == File::SMALL_LOG) {
        // One known kept position retains the file for replay. Without
        // one, an unknown position prevents proving either outcome.
        for (auto pos = f.start; pos < f.end; ++pos) {
          auto status = age(pos);
          if (status == Age::KEPT) {
            range = Age::KEPT;
            break;
          }
          if (status == Age::UNKNOWN) range = Age::UNKNOWN;
        }
      }
      result.push_back({f, range, endpoint});
    }
    return result;
  }
};

struct Store final: RestoreSource {
  // Model the adapter's private storage in memory. Count page sizes and
  // live captures independently of the source's listing responses.
  size_t live = 0, peak = 0, largest = 0;
  bool failRead = false, truncate = false;
  struct Memory final: Scratch {
    Store& store;
    std::vector<Page> pages;
    explicit Memory(Store& store): store(store) {
      ++store.live;
      store.peak = std::max(store.peak, store.live);
    }
    ~Memory() override { --store.live; }
    kj::Promise<void> append(Page page) override {
      store.largest = std::max(store.largest, page.size());
      pages.push_back(std::move(page));
      return kj::READY_NOW;
    }
    kj::Promise<Page> read(size_t index) override {
      if (store.failRead) throw std::runtime_error("scratch unavailable");
      auto page = pages.at(index);
      if (store.truncate && page.size() > 1) page.pop_back();
      return page;
    }
  };
  std::unique_ptr<Scratch> newScratch() override { return std::make_unique<Memory>(*this); }
  std::vector<ObjectListingPage> pages;
  std::map<std::string, End> metadata;
  std::optional<ListedObject> uploaded;
  std::string validator(const File& file) const {
    if (uploaded && uploaded->key == key(FileKey{database, file})) return uploaded->etag;
    return "\"v1\"";
  }
  uint64_t length(const File& file) const {
    if (uploaded && uploaded->key == key(FileKey{database, file})) return uploaded->size;
    return 640 + file.end;
  }
  std::vector<File> inspected;
  std::vector<File> replayed;
  size_t streams = 0;
  // Image-sensitive histories enumerate every valid replay chain.
  // Each character fills one 512-byte page.
  std::vector<std::pair<std::vector<File>, std::string>> images;
  bool shortImage = false;
  size_t next = 0;
  void page(std::vector<ListedFile> files, uint64_t date, std::string token = {}) {
    ObjectListingPage page;
    page.dateUnixMs = date;
    page.nextToken = std::move(token);
    for (const auto& entry : files) {
      auto f = entry.file;
      auto tag = validator(f);
      page.objects.push_back({key(FileKey{database, f}), entry.lastModifiedUnixMs,
          tag.substr(1, tag.size() - 2), length(f)});
      metadata[fileName(f)] = {int64_t(f.end * 10), f.start - 1, f.end};
    }
    std::ranges::sort(page.objects, {}, &ListedObject::key);
    pages.push_back(std::move(page));
  }
  kj::Promise<ObjectListingPage> list(std::string prefix, std::string token) override {
    check(prefix == databasePrefix(database), "wrong database prefix");
    check(token == (next ? pages[next - 1].nextToken : ""), "continuation lost");
    check(next < pages.size(), "unexpected scan");
    return pages[next++];
  }
  kj::Promise<End> inspect(FileKey key, std::string tag, uint64_t listedBytes) override {
    check(next == pages.size(), "metadata read before matching scans");
    check(key.database == database && tag == validator(key.file), "metadata identity");
    check(listedBytes == length(key.file), "wrong LIST size at inspection");
    inspected.push_back(key.file);
    return metadata.at(fileName(key.file));
  }
  kj::Promise<void> streamImage(const Database& db, std::span<const Part> parts, RestoreImageDigest& sink) override {
    check(db == database && !parts.empty(), "wrong replay database or empty chain");
    ++streams;
    replayed.clear();
    for (auto& part : parts) {
      const auto& end = metadata.at(fileName(part.file));
      check(part.etag == validator(part.file) && part.end.unixMs == end.unixMs &&
          part.end.preChecksum == end.preChecksum && part.end.postChecksum == end.postChecksum,
          "replay must use inspected validators and metadata");
      check(part.listedBytes == length(part.file), "wrong LIST size at replay");
      replayed.push_back(part.file);
    }
    std::string_view image = "X";
    if (!images.empty()) {
      auto entry = std::ranges::find_if(images, [&](const auto& item) { return item.first == replayed; });
      check(entry != images.end(), "unexpected replay chain");
      image = entry->second;
    }
    sink.begin(512, image.size());
    for (size_t i = 0; i < image.size(); ++i) {
      if (shortImage && i + 1 == image.size()) break;
      sink.page(i + 1, std::string(512, image[i]));
    }
    return kj::READY_NOW;
  }
  std::optional<RestoreRequest> lookup(kj::WaitScope& wait, std::variant<int64_t, Bookmark> request,
      uint64_t retentionMs = 100) {
    Rules rules;
    next = 0;
    inspected.clear();
    replayed.clear();
    return selectRestore<Guard, Covers>(*this, rules, database, std::move(request), retentionMs).wait(wait);
  }
};

const ListedFile first{{File::SMALL_LOG, 1, 1, {1, 1}}, 1, 0};
const ListedFile second{{File::SMALL_LOG, 2, 2, {1, 1}}, 2, 0};
const ListedFile merge{{File::MERGED_LOG, 1, 2, {1, 1}}, 10, 0};
const ListedFile older{{File::SNAPSHOT, 1, 3, {1, 2}}, 80, 0};
const ListedFile newer{{File::SNAPSHOT, 1, 4, {1, 2}}, 150, 0};

void retention(kj::WaitScope& wait) {
  auto visible = [&](uint64_t now, std::vector<ListedFile> covers) {
    Store store;
    for (int i = 0; i < 2; ++i) {
      store.page({first}, std::min<uint64_t>(now, 101), "next");
      store.page(covers, now);
    }
    return store.lookup(wait, 10).has_value();
  };
  check(visible(109, {merge, older}), "retained until expiry");
  check(!visible(110, {merge, older}), "earliest cover expires on its own page clock");
  check(!visible(151, {merge, older, newer}), "later snapshots cannot restart retention");
  check(!visible(180, {older, newer}), "removing expired merge cannot revive a log");
  check(!visible(250, {newer}), "removing expired snapshot cannot revive a log");
  check(!visible(9, {merge}), "inconsistent store clock");
  auto unknown = merge;
  unknown.lastModifiedUnixMs = 0;
  // Even subtracting zero would leave this inside the period.
  check(!visible(99, {unknown, older}), "unknown cover age");

  const ListedFile log{{File::SMALL_LOG, 1, 2, {1, 1}}, 1, 0};
  const ListedFile partial{{File::MERGED_LOG, 1, 1, {1, 1}}, 10, 0};
  Store overlap;
  for (int i = 0; i < 2; ++i) overlap.page({log, partial}, 110);
  const Bookmark end{database, 2, 2, onePageDigest};
  auto timed = overlap.lookup(wait, 20);
  auto direct = overlap.lookup(wait, end);
  check(timed && direct && timed->resolved == end && direct->resolved == end,
      "coverage of position 1 alone cannot expire the log through 2");
}

void competingMerge(kj::WaitScope& wait) {
  test::TransferStore bucket;
  const auto name = key(FileKey{database, merge.file});
  const Bookmark one{database, 1, 1, onePageDigest};
  const Bookmark two{database, 2, 2, onePageDigest};
  auto lookup = [&](const ListedObject& head, bool expired) {
    Store store;
    store.uploaded = head;
    // Both scans happen after HEAD. Neither has access to an older clock.
    for (int i = 0; i < 2; ++i) {
      store.page({first, {merge.file, head.lastModifiedUnixMs, 0}}, head.pageDateUnixMs);
    }
    for (const auto& request : std::array<std::variant<int64_t, Bookmark>, 2>{10, one}) {
      auto point = store.lookup(wait, request);
      check(expired ? !point : point && point->resolved == one, "a collision cannot revive the covered endpoint");
    }
    auto end = store.lookup(wait, two);
    check(end && end->resolved == two && store.replayed == std::vector{merge.file},
        "the original merge still supplies its own end");
  };

  bucket.nowUnixMs = 10;
  auto a = bucket.beginMultipart(name).wait(wait);
  auto b = bucket.beginMultipart(name).wait(wait);
  auto partA = bucket.uploadPart(name, a, 1, "original").wait(wait);
  auto partB = bucket.uploadPart(name, b, 1, "rival").wait(wait);
  bucket.completeMultipart(name, a, {partA}).wait(wait);
  bucket.nowUnixMs = 109;
  auto original = bucket.headObject(name).wait(wait);
  check(original && original->lastModifiedUnixMs == 10 && ObjectStore::strongETag(original->etag),
      "expected the original merge");
  lookup(*original, false);
  bucket.nowUnixMs = 110;
  lookup(bucket.headObject(name).wait(wait).value(), true);

  bucket.nowUnixMs = 120;
  auto conflict = kj::runCatchingExceptions([&] { bucket.completeMultipart(name, b, {partB}).wait(wait); });
  check(isWriteConflict(KJ_REQUIRE_NONNULL(conflict)), "second multipart completion must lose");
  auto kept = bucket.headObject(name).wait(wait);
  check(kept && kept->etag == original->etag, "merge collision changed the validator");
  check(kept->lastModifiedUnixMs == original->lastModifiedUnixMs, "merge collision reset coverage time");
  check(bucket.getRange(name, 0, kept->size, kept->etag).wait(wait).bytes == "original",
      "merge collision changed the bytes");
  lookup(*kept, true);
}

void remergedEndpoint(kj::WaitScope& wait) {
  // Section 10 expires point 2. Section 5 still retains [1,2] in
  // the absence of a covering snapshot.
  const ListedFile left{{File::MERGED_LOG, 1, 2, {1, 1}}, 1, 0};
  const ListedFile right{{File::MERGED_LOG, 3, 4, {1, 1}}, 2, 0};
  const ListedFile whole{{File::MERGED_LOG, 1, 4, {1, 1}}, 10, 0};
  const Bookmark two{database, 2, 2, onePageDigest};
  const Bookmark four{database, 4, 4, onePageDigest};
  for (uint64_t now : {109, 110}) {
    Store store;
    for (int i = 0; i < 2; ++i) store.page({left, right, whole}, now);
    for (const auto& request : std::array<std::variant<int64_t, Bookmark>, 2>{20, two}) {
      auto result = store.lookup(wait, request);
      check(now == 109 ? result && result->resolved == two : !result,
          "a remerge expires the earlier endpoint at the retention boundary");
      check(std::ranges::find(store.inspected, left.file) != store.inspected.end(),
          "endpoint expiry alone cannot retire the earlier merge");
    }
    auto last = store.lookup(wait, four);
    check(last && last->resolved == four, "the remerge still offers its own end");
  }
}

void latePartnerLog(kj::WaitScope& wait) {
  const ListedFile left{{File::MERGED_LOG, 1, 64, {1, 1}}, 10, 0};
  ListedFile right{{File::MERGED_LOG, 65, 128, {1, 1}}, 20, 0};
  const ListedFile single{{File::SMALL_LOG, 65, 65, {1, 1}}, 3, 0};
  const ListedFile late{{File::SMALL_LOG, 64, 65, {1, 1}}, 121, 0};
  auto lookup = [&](std::vector<ListedFile> small, uint64_t firstPage, uint64_t lastPage, bool available) {
    Store store;
    small.push_back(left);
    for (int i = 0; i < 2; ++i) {
      store.page(small, firstPage, "next");
      store.page({right}, lastPage);
    }
    auto point = store.lookup(wait, 650);
    Bookmark exact{database, 65, 65, onePageDigest};
    auto direct = store.lookup(wait, exact);
    check(point && point->resolved == (available ? exact : Bookmark{database, 64, 64, onePageDigest}),
        "a late partner log must not restore an expired timestamp endpoint");
    check(available ? direct && direct->resolved == exact : !direct,
        "a late partner log must not revive an expired bookmark");
  };
  lookup({single}, 119, 119, true);
  lookup({single}, 120, 120, false);
  lookup({}, 120, 120, false);
  lookup({late}, 121, 121, false);

  auto split = late;
  split.lastModifiedUnixMs = 4;
  lookup({split}, 109, 120, false);
  lookup({split}, 110, 119, true);

  // A retained merge at 65 cannot reopen 65 once [65,128] reaches retention.
  const ListedFile sameEnd{{File::MERGED_LOG, 1, 65, {1, 1}}, 15, 0};
  lookup({split, sameEnd}, 109, 119, true);
  lookup({split, sameEnd}, 109, 120, false);

  Store immediate;
  for (int i = 0; i < 2; ++i) immediate.page({single, left, right}, 20);
  auto atZero = immediate.lookup(wait, 650, 0);
  check(atZero && atZero->resolved.through == 64 && !immediate.lookup(wait, Bookmark{database, 65, 65, onePageDigest}, 0),
      "zero retention still selects the timed coverage query");

  // [64] still needs the small log. We cannot establish the age at 65.
  right.lastModifiedUnixMs = 0;
  lookup({split}, 109, 119, false);
}

void delayedFile(kj::WaitScope& wait) {
  const ListedFile cut{{File::CUT, 129, 129, {1, 2}}, 8, 0};
  const ListedFile all{{File::MERGED_LOG, 1, 128, {1, 2}}, 20, 0};
  auto lookup = [&](std::vector<ListedFile> files, uint64_t now, bool available) {
    Store store;
    for (int i = 0; i < 2; ++i) store.page(files, now);
    Bookmark exact{database, 65, 65, onePageDigest};
    auto point = store.lookup(wait, 650);
    auto direct = store.lookup(wait, exact);
    check(available ? point && point->resolved == exact : !point, "wrong timestamp after replacement");
    check(available ? direct && direct->resolved == exact : !direct, "wrong bookmark after replacement");
    Bookmark end{database, 128, 128, onePageDigest};
    auto latest = store.lookup(wait, end);
    auto timed = store.lookup(wait, 1280);
    check(latest && timed && latest->resolved == end && timed->resolved == end,
        "the covering merge still supplies its end");
  };
  std::vector<ListedFile> before{cut, all, {{File::SMALL_LOG, 1, 3, {1, 1}}, 1, 0}};
  for (uint64_t n = 4; n <= 65; ++n) before.push_back({{File::SMALL_LOG, n, n, {1, 1}}, 2, 0});
  before.push_back({{File::SMALL_LOG, 66, 128, {1, 1}}, 3, 0});
  lookup(before, 119, true);
  lookup(before, 120, false);
  lookup({cut, all}, 120, false);
  for (auto type : {File::SNAPSHOT, File::MERGED_LOG}) {
    const ListedFile late{{type, 1, 65, {1, 1}}, 121, 0};
    lookup({cut, all, late}, 121, false);
    // At 65 the covering merge needs the prefix for replay, but its
    // start still expires 65. At 66 it no longer spans that point.
    lookup({late, {{File::MERGED_LOG, 65, 128, {1, 1}}, 20, 0}}, 121, false);
    lookup({late, {{File::MERGED_LOG, 66, 128, {1, 1}}, 20, 0}}, 121, true);
  }
}

void replayOnly(kj::WaitScope& wait) {
  // The small log still supplies position 1. Its end has aged out under
  // [2,4]. The merge [3,3] survives but cannot supply position 3 either.
  const ListedFile bridge{{File::SMALL_LOG, 1, 2, {1, 1}}, 1, 0};
  const ListedFile covering{{File::MERGED_LOG, 2, 4, {1, 1}}, 10, 0};
  const ListedFile third{{File::MERGED_LOG, 3, 3, {1, 1}}, 5, 0};
  Store store;
  for (int i = 0; i < 2; ++i) store.page({bridge, covering, third}, 110);
  check(!store.lookup(wait, 20) && !store.lookup(wait, Bookmark{database, 2, 2, onePageDigest}),
      "an intermediate log cannot supply its expired end");
  const Bookmark inside{database, 3, 3, onePageDigest};
  check(!store.lookup(wait, 30) && !store.lookup(wait, inside), "a merge cannot reopen an expired position");
  Bookmark exact{database, 4, 4, onePageDigest};
  auto point = store.lookup(wait, 40);
  auto direct = store.lookup(wait, exact);
  check(point && direct && point->resolved == exact && direct->resolved == exact,
      "a retained intermediate log can reach a later merge");

  // A covering merge that starts at 2 cannot supply position 1.
  // With no small logs, each of these files is the only possible prefix.
  for (auto type : {File::MERGED_LOG, File::SNAPSHOT}) {
    const ListedFile prefix{{type, 1, 2, {1, 1}}, 111, 0};
    Store kept;
    for (int i = 0; i < 2; ++i) kept.page({prefix, covering}, 111);
    check(!kept.lookup(wait, 20) && !kept.lookup(wait, Bookmark{database, 2, 2, onePageDigest}),
        "the prefix cannot reopen an expired position");
    auto end = kept.lookup(wait, exact);
    check(end && end->resolved == exact, "expiring a position must preserve the replay prefix");
  }

  // A whole-second listing date can precede the merge's modification
  // time within that second. The merge cannot retire the snapshot.
  const ListedFile snapshot{{File::SNAPSHOT, 1, 2, {1, 1}}, 1, 0};
  const ListedFile recent{{File::MERGED_LOG, 2, 4, {1, 1}}, 10050, 0};
  Store uncertain;
  for (int i = 0; i < 2; ++i) uncertain.page({snapshot, recent}, 10000);
  check(!uncertain.lookup(wait, 20) && !uncertain.lookup(wait, Bookmark{database, 2, 2, onePageDigest}),
      "an uncertain endpoint cannot supply a restore point");
  auto timed = uncertain.lookup(wait, 40);
  auto byId = uncertain.lookup(wait, exact);
  check(timed && byId && timed->resolved == exact && byId->resolved == exact,
      "an uncertain endpoint must preserve the snapshot for replay through 4");

  // Once [1] also expires the entire small log must disappear from replay.
  const ListedFile prefix{{File::MERGED_LOG, 1, 1, {1, 1}}, 10, 0};
  Store expired;
  for (int i = 0; i < 2; ++i) expired.page({bridge, prefix, covering, third}, 110);
  check(!expired.lookup(wait, inside), "a fully expired log cannot bridge a gap");
  check(std::ranges::find(expired.inspected, bridge.file) == expired.inspected.end(),
      "a lookup through 3 must not inspect the expired bridge");
  auto latest = expired.lookup(wait, exact);
  check(latest && latest->resolved == exact, "replay through the replacement prefix");
  check(std::ranges::find(expired.inspected, bridge.file) == expired.inspected.end(),
      "a fully expired log must not be read");
}

void requests(kj::WaitScope& wait) {
  Store store;
  for (int i = 0; i < 2; ++i) store.page({first, second, merge, older}, 85);
  auto point = store.lookup(wait, 20);
  Bookmark exact{database, 2, 2, onePageDigest};
  check(point && point->resolved == exact && std::get<int64_t>(point->requested) == 20 &&
      point->sourceNamespaceId == database.object.namespaceId, "timestamp intent");
  auto direct = store.lookup(wait, exact);
  check(direct && direct->resolved == exact && std::get<Bookmark>(direct->requested) == exact, "bookmark intent");
  check(!store.lookup(wait, Bookmark{database, 2, 99, onePageDigest}), "mismatched checksum");
  auto reused = exact;
  reused.database.object.namespaceId = std::string(64, 'c');
  check(!store.lookup(wait, reused) && store.next == 0, "foreign source after name reuse");
  check(!store.lookup(wait, Bookmark{database, 4, 4, onePageDigest}), "unavailable bookmark");
  auto wrongObject = exact;
  wrongObject.database.object.objectId = std::string(64, 'd');
  check(!store.lookup(wait, wrongObject) && store.next == 0, "wrong object in the same namespace");
  check(!store.lookup(wait, Bookmark{database, 0, 0, onePageDigest}), "no position before the first commit");

  // A fresh lookup takes no secrets key or human-readable database name.
  // Only the registered source and its retained history identify the point.
  Store reopened;
  for (int i = 0; i < 2; ++i) reopened.page({merge}, 200);
  auto again = reopened.lookup(wait, exact);
  check(again && again->resolved == exact, "same bookmark after old files are pruned");

  Store gap;
  for (int i = 0; i < 2; ++i) gap.page({second, older}, 81);
  check(!gap.lookup(wait, 20), "gap before the first retained log");
  auto fromSnapshot = gap.lookup(wait, 30);
  check(fromSnapshot && fromSnapshot->resolved.through == 3, "a snapshot bridges the gap");
  Store broken;
  for (int i = 0; i < 2; ++i) broken.page({first, second}, 100);
  broken.metadata.at(fileName(second.file)).preChecksum = 999;
  check(!broken.lookup(wait, 20), "pre-apply checksum on an exact join");
}

// One old upload can arrive anywhere during a takeover. The successor's
// writes follow its cut, its merge follows the writes, and pruning can
// remove either small file first after the merge has aged.
void writerOrders(kj::WaitScope& wait) {
  const ListedFile cut{{File::CUT, 2, 2, {1, 2}}, 3, 0};
  const ListedFile fresh{{File::SMALL_LOG, 2, 2, {1, 2}}, 4, 0};
  const ListedFile combined{{File::MERGED_LOG, 1, 3, {1, 2}}, 5, 0};
  enum Event { LATE, CUT, WRITE, MERGE, EXPIRE, PRUNE_FIRST, PRUNE_SECOND };
  std::array events{LATE, CUT, WRITE, MERGE, EXPIRE, PRUNE_FIRST, PRUNE_SECOND};
  size_t histories = 0;
  do {
    auto before = [&](Event a, Event b) {
      return std::ranges::find(events, a) < std::ranges::find(events, b);
    };
    if (!before(CUT, WRITE) || !before(WRITE, MERGE) || !before(MERGE, EXPIRE) ||
        !before(EXPIRE, PRUNE_FIRST) || !before(EXPIRE, PRUNE_SECOND)) continue;
    ++histories;
    std::set<Event> seen;
    for (auto event : events) {
      seen.insert(event);
      std::vector<ListedFile> files;
      if (!seen.contains(PRUNE_FIRST)) files.push_back(first);
      if (seen.contains(LATE)) files.push_back(second);
      if (seen.contains(CUT)) files.push_back(cut);
      if (seen.contains(WRITE) && !seen.contains(PRUNE_SECOND)) files.push_back(fresh);
      if (seen.contains(MERGE)) files.push_back(combined);
      Store store;
      for (int scan = 0; scan < 2; ++scan) store.page(files, seen.contains(EXPIRE) ? 105 : 104);
      store.metadata[fileName(fresh.file)] = {25, 1, 202};
      for (int time : {9, 10, 11, 19, 20, 21, 24, 25, 26, 29, 30, 31}) {
        std::optional<Bookmark> expected;
        if (!seen.contains(EXPIRE)) {
          if (time >= 10) expected = Bookmark{database, 1, 1, onePageDigest};
          if (time >= 20 && seen.contains(LATE) && !seen.contains(CUT)) expected = Bookmark{database, 2, 2, onePageDigest};
          if (time >= 25 && seen.contains(WRITE)) expected = Bookmark{database, 2, 202, onePageDigest};
        }
        if (time >= 30 && seen.contains(MERGE)) expected = Bookmark{database, 3, 3, onePageDigest};
        auto result = store.lookup(wait, time);
        check(bool(result) == bool(expected) && (!result || result->resolved == *expected),
            "wrong endpoint across takeover, late upload or pruning");
        if (expected) {
          auto direct = store.lookup(wait, *expected);
          check(direct && direct->resolved == *expected, "bookmark and timestamp disagree");
        }
      }
    }
  } while (std::next_permutation(events.begin(), events.end()));
  check(histories == 14, "missed a writer order");
}

void timestampGap(kj::WaitScope& wait) {
  const ListedFile third{{File::SMALL_LOG, 3, 3, {1, 1}}, 3, 0};
  Store store;
  for (int i = 0; i < 2; ++i) store.page({first, second, third}, 31);
  store.metadata.at(fileName(second.file)).unixMs = 30;
  store.metadata.at(fileName(third.file)).unixMs = 20;
  auto start = store.lookup(wait, 10);
  check(start && start->resolved.through == 1, "include the log at the exact time");
  check(!store.lookup(wait, 20) && store.streams == 1, "cannot fall back across a filtered gap");
  auto end = store.lookup(wait, 30);
  check(end && end->resolved.through == 3 && store.streams == 2 &&
      store.replayed == std::vector{first.file, second.file, third.file}, "replay by commit, not by time");

  // Reduced history omitting T1's cut and the link to it. T2 cuts at 3
  // and supplies the third log. Change only the snapshot's term. A delayed
  // T1 snapshot cannot bridge the filtered second log.
  const ListedFile cut{{File::CUT, 3, 3, {1, 2}}, 4, 0};
  const ListedFile last{{File::SMALL_LOG, 3, 3, {1, 2}}, 5, 0};
  const Bookmark expected{database, 3, 3, onePageDigest};
  for (bool eligible : {true, false}) {
    const ListedFile snapshot{{File::SNAPSHOT, 1, 3, eligible ? last.file.term : first.file.term}, 6, 0};
    Store history;
    for (int i = 0; i < 2; ++i) history.page({first, second, cut, last, snapshot}, 31);
    history.metadata.at(fileName(second.file)).unixMs = 30;
    history.metadata.at(fileName(last.file)).unixMs = 20;
    history.metadata.at(fileName(snapshot.file)).unixMs = 20;
    auto atGap = history.lookup(wait, 20);
    if (eligible) {
      check(atGap && atGap->resolved == expected && history.replayed == std::vector{snapshot.file},
          "an eligible snapshot through 3 must bridge the filtered gap");
    } else {
      check(!atGap && history.streams == 0 &&
          std::ranges::find(history.inspected, snapshot.file) == history.inspected.end(),
          "an excluded snapshot cannot bridge the filtered gap");
      auto complete = history.lookup(wait, 30);
      check(complete && complete->resolved == expected &&
          history.replayed == std::vector{first.file, second.file, last.file},
          "the cut must preserve the current log and both earlier positions");
    }
  }
}

// Independent vectors for three 512-byte pages filled with H,A,B and
// H,B,A. XOR of the LTX page checksums is the same for both images.
constexpr uint64_t aggregate = 0x8dfd500013266fffull;
const Bookmark original{database, 3, aggregate,
    "ea6401b825a6b27f88f57b8db55e64068d0c4a2126a2a3182640f91ece599452"};
const Bookmark changed{database, 3, aggregate,
    "1a825f77c2cbdc7f060bcbe921e93f02f7cf720935a61dbcd3d7ce0cb07a967a"};

void checkLateLog(kj::WaitScope& wait, const ListedFile& current, uint64_t date, uint64_t period) {
  // T1's delayed log arrives after T2's cut is pruned. Commit 3 leaves
  // the exchanged pages alone, so the aggregate alone cannot distinguish them.
  const ListedFile late{{File::SMALL_LOG, 1, 2, {1, 1}}, 10060, 0};
  const ListedFile third{{File::SMALL_LOG, 3, 3, {1, 2}}, 10070, 0};
  Store store;
  for (int i = 0; i < 2; ++i) store.page({late, current, third}, date);
  store.metadata.at(fileName(late.file)) = {10, 0, aggregate};
  store.metadata.at(fileName(current.file)) = {30, 0, aggregate};
  store.metadata.at(fileName(third.file)) = {20, aggregate, aggregate};
  store.images = {{{late.file, third.file}, "HAB"}, {{current.file, third.file}, "HBA"}};
  check(!store.lookup(wait, 25, period) && store.replayed.empty(),
      "an uncertain or expired prefix cannot revive the late log");
  check(std::ranges::find(store.inspected, late.file) == store.inspected.end(),
      "do not inspect the unproven prefix");
  auto point = store.lookup(wait, 30, period);
  check(point && point->resolved == changed && store.replayed == std::vector{current.file, third.file},
      "the current snapshot must still reach commit 3");
}

void lateUnconfirmedLog(kj::WaitScope& wait) {
  const File snapshot{File::SNAPSHOT, 1, 2, {1, 2}};
  for (uint64_t period : {0, 100}) checkLateLog(wait, {snapshot, 10050, 0}, 10000, period);

  // Sections 8 and 12. T2's first completion is uncertain. After an
  // unknown upload and an absent object, the retry creates the snapshot.
  // Model the store's create-only rule for a delayed competing completion.
  const File cut{File::CUT, 1, 1, {1, 2}};
  const File covered{File::SMALL_LOG, 1, 2, {1, 2}};
  std::map<std::string, ListedFile> directory;
  auto create = [&](File file, uint64_t modified) {
    directory.try_emplace(fileName(file), ListedFile{file, modified, 0});
  };
  create(cut, 9900);
  create(covered, 9910);
  create(snapshot, 9940);
  // At 10040 the snapshot has aged through the full 100 ms period.
  directory.erase(fileName(cut));
  directory.erase(fileName(covered));
  create(snapshot, 10050);
  check(directory.size() == 1 && directory.begin()->second.file == snapshot,
      "only the snapshot remains before the late log arrives");
  checkLateLog(wait, directory.begin()->second, 10080, 100);
}

void imageIdentity(kj::WaitScope& wait) {
  const ListedFile t1{{File::SNAPSHOT, 1, 3, {1, 1}}, 1, 0};
  const ListedFile cut{{File::CUT, 2, 2, {1, 2}}, 10, 0};
  const ListedFile t2{{File::SNAPSHOT, 1, 3, {1, 2}}, 20, 0};
  const ListedFile tail{{File::SMALL_LOG, 3, 3, {1, 2}}, 130, 0};
  auto listing = [&](Store& source, std::vector<ListedFile> files, uint64_t now) {
    source.pages.clear();
    source.images = {{{t1.file}, "HAB"}, {{t2.file}, "HBA"}, {{merge.file, tail.file}, "HBA"}};
    for (int i = 0; i < 2; ++i) source.page(files, now);
    for (const auto& item : files)
      if (item.file.end == 3) source.metadata.at(fileName(item.file)).postChecksum = aggregate;
  };
  // Only the reservation crosses this boundary. A retry must never
  // derive a replacement digest from a fresh timestamp lookup.
  auto reserved = [&]() {
    Store before;
    listing(before, {t1}, 5);
    auto initial = before.lookup(wait, 30);
    check(initial && initial->resolved == original && before.streams == 1 &&
        before.replayed == std::vector{t1.file}, "timestamp must bind the ordered image exactly once");
    auto target = database;
    target.object.namespaceId = std::string(64, 'c');
    return RestoreIO::Reservation{target, initial->resolved};
  }();
  Store source;
  listing(source, {t1, cut, t2}, 21);
  auto replacement = source.lookup(wait, 30);
  check(replacement && replacement->resolved == changed && source.streams == 1 &&
      source.replayed == std::vector{t2.file},
      "higher cut changes the selected image");
  listing(source, {t1, t2}, 120);
  check(!source.lookup(wait, reserved.resolved) && source.streams == 2 && source.replayed == std::vector{t2.file},
      "swapped pages cannot satisfy the reserved bookmark after cut pruning");
  auto exact = source.lookup(wait, changed);
  check(exact && exact->resolved == changed && std::get<Bookmark>(exact->requested) == changed &&
      source.streams == 3 && source.replayed == std::vector{t2.file},
      "the actual replacement bookmark must match");

  // Independent equivalent packing, not a pruning step. Section 5 keeps
  // the last snapshot. Here a prefix and tail produce the same image.
  listing(source, {merge, tail}, 131);
  auto repacked = source.lookup(wait, exact->resolved);
  check(repacked && repacked->resolved == changed && source.streams == 4 &&
      source.replayed == std::vector{merge.file, tail.file}, "equivalent repacking must preserve the digest");
  auto missing = changed;
  missing.imageSha256.clear();
  check(!source.lookup(wait, missing) && source.next == 0 && source.replayed.empty(),
      "missing bookmark image identity");
  source.shortImage = true;
  try {
    source.lookup(wait, 30);
  } catch (const kj::Exception& e) {
    check(std::string_view(e.getDescription().cStr()).find("incomplete restore image") != std::string_view::npos &&
        source.live == 0 && source.replayed == std::vector{merge.file, tail.file},
        "incomplete stream must fail and release scratch");
    return;
  }
  throw std::runtime_error("accepted a truncated image");
}

void imagePages() {
  auto reject = [](auto run) {
    RestoreImageDigest digest;
    try {
      run(digest);
    } catch (const std::invalid_argument&) {
      return;
    }
    throw std::runtime_error("accepted invalid restore image");
  };
  const std::string bytes(512, 'X');
  reject([](auto& d) { d.finish(); });
  reject([](auto& d) { d.begin(513, 1); });
  reject([&](auto& d) { d.begin(512, 2); d.page(2, bytes); });
  reject([&](auto& d) { d.begin(512, 2); d.page(1, bytes); d.page(1, bytes); });
  reject([&](auto& d) { d.begin(512, 1); d.page(1, "short"); });
  reject([&](auto& d) { d.begin(512, 0); d.page(1, bytes); });
  RestoreImageDigest empty;
  empty.begin(512, 0);
  check(empty.finish() == "446bfbd9ec163187d37929dc2e44cc86f8403d574c2d841c9a5e4f3b5a0c20e3",
      "even an empty database binds the page size and count");
}

void snapshotTie(kj::WaitScope& wait) {
  // T1's upload completes after T2 cut at 2, replaced the history
  // through 3, published its snapshot and pruned the covered cut.
  const ListedFile late{{File::SNAPSHOT, 1, 3, {1, 1}}, 121, 0};
  const ListedFile current{{File::SNAPSHOT, 1, 3, {1, 2}}, 20, 0};
  const Bookmark oldPoint{database, 3, 13, onePageDigest}, winner{database, 3, 23, onePageDigest};
  Store store;
  for (int i = 0; i < 2; ++i) {
    store.page({late}, 121, "next");
    store.page({current}, 121);
  }
  store.metadata.at(fileName(late.file)) = {30, 0, oldPoint.checksum};
  store.metadata.at(fileName(current.file)) = {40, 0, winner.checksum};
  auto verify = [&](auto lookup) {
    check(!lookup(30), "filtering by time revived the lower-term snapshot");
    check(!lookup(oldPoint), "a lower-term bookmark cannot reopen the old history");
    auto timed = lookup(40);
    auto direct = lookup(winner);
    check(timed && direct && timed->resolved == winner && direct->resolved == winner,
        "the higher term must win an equal snapshot end");
  };
  verify([&](auto target) { return store.lookup(wait, target); });

  // LIST is key-ordered. Exercise both input orders at the resolver
  // boundary with two retained snapshots and no other evidence.
  Store retained;
  retained.metadata = store.metadata;
  std::array order{late, current};
  for (int i = 0; i < 2; ++i) {
    verify([&](std::variant<int64_t, Bookmark> target) {
      restore_detail::Capture capture{retained.newScratch()};
      for (auto& item : order)
        capture.pending.push_back({{fileName(item.file), item.lastModifiedUnixMs, "v1",
            retained.length(item.file), 121}, item.file});
      capture.flush().wait(wait);
      Rules rules;
      return restore_detail::resolve(retained, rules.newPlanner(), rules.newPlanner(), database, target,
          std::move(capture), [](auto, const auto&) -> kj::Promise<std::optional<restore_detail::RetentionFilter>> {
        co_return restore_detail::RetentionFilter{};
      }).wait(wait);
    });
    std::reverse(order.begin(), order.end());
  }

  // The winner can be on the next scratch page and in a new generation.
  Store split;
  std::vector<ListedFile> page;
  for (uint64_t n = 1; n <= restore_detail::PAGE_SIZE; ++n)
    page.push_back({{File::SNAPSHOT, 1, 3, {1, n}}, 121, 0});
  const ListedFile last{{File::SNAPSHOT, 1, 3, {2, 1}}, 20, 0};
  for (int i = 0; i < 2; ++i) {
    split.page(page, 121, "next");
    split.page({last}, 121);
  }
  split.metadata.at(fileName(last.file)) = {40, 0, winner.checksum};
  verify([&](auto target) { return split.lookup(wait, target); });
  check(split.inspected == std::vector{last.file}, "inspected a losing snapshot across pages");

  // A losing snapshot still proves expiry for an earlier log.
  Store aged;
  for (int i = 0; i < 2; ++i)
    aged.page({first, {late.file, 10, 0}, {current.file, 100, 0}}, 110);
  check(!aged.lookup(wait, 10) && !aged.lookup(wait, Bookmark{database, 1, 1, onePageDigest}),
      "choosing a snapshot must not restart retention");
}

void boundaries(kj::WaitScope& wait) {
  const ListedFile fence{{File::SNAPSHOT, 1, 1, {1, 2}}, 3, 0};
  Store store;
  for (int i = 0; i < 2; ++i) store.page({first, second, fence}, 10);
  store.metadata[fileName(fence.file)].unixMs = 30;
  auto early = store.lookup(wait, 20);
  check(early && early->resolved.through == 1, "later snapshot excludes old branch before time filtering");
  check(!store.lookup(wait, Bookmark{database, 2, 2, onePageDigest}), "bookmark on the excluded branch");

  Store overlap;
  const ListedFile tail{{File::MERGED_LOG, 2, 4, {1, 2}}, 100, 0};
  for (int i = 0; i < 2; ++i) overlap.page({older, tail}, 105);
  overlap.metadata.at(fileName(tail.file)).preChecksum = 999;
  auto joined = overlap.lookup(wait, 40);
  check(joined && joined->resolved.through == 4, "overlap does not require an exact pre-checksum");
  check(!overlap.lookup(wait, Bookmark{database, 2, 2, onePageDigest}), "no bookmark inside a merged file");

  // An exact join wins a term and end tie at either level. A failed
  // pre-check ends the lookup even though the overlap remains usable.
  for (auto kind : {File::SMALL_LOG, File::MERGED_LOG}) {
    const ListedFile exactTail{{kind, 4, 4, {1, 2}}, 101, 0};
    Store tied;
    for (int i = 0; i < 2; ++i) tied.page({older, tail, exactTail}, 105);
    const Bookmark four{database, 4, 4, onePageDigest};
    const std::array<std::variant<int64_t, Bookmark>, 2> targets{40, four};
    for (const auto& target : targets) {
      auto result = tied.lookup(wait, target);
      check(result && result->resolved == four && tied.replayed == std::vector{older.file, exactTail.file},
          "the exact join must win regardless of merge level");
    }
    tied.metadata.at(fileName(exactTail.file)).preChecksum = 999;
    for (const auto& target : targets)
      check(!tied.lookup(wait, target) && tied.replayed.empty(), "failed exact join cannot fall back to overlap");
  }

  Store missing;
  for (int i = 0; i < 2; ++i) missing.page({second}, 100);
  check(!missing.lookup(wait, 20) && missing.next == 2 && missing.inspected.empty(),
      "stable gap must fail before reading data");
  Store absent;
  for (int i = 0; i < 2; ++i) absent.page({}, 100);
  check(!absent.lookup(wait, 20) && absent.next == 2, "empty history needs two scans");

  Store changed;
  changed.page({first}, 10);
  changed.pages.back().objects[0].lastModifiedUnixMs = 2;
  changed.page({first}, 11);
  changed.page({first}, 12);
  check(changed.lookup(wait, 10).has_value(), "recheck changed modification time");
}

// Ask for two complete passes after the boundary and log groups.
struct RepeatingPlanner {
  std::vector<std::string> names;
  int passes = 0;
  Store* interrupt = nullptr;
  void add(std::span<const std::string_view> batch) {
    for (auto name : batch) names.emplace_back(name);
  }
  void beginLogs() {
    check(!passes && names == std::vector{fileName(older.file), fileName(newer.file)}, "boundary group");
  }
  bool repeat() {
    auto small = fileName(first.file), combined = fileName(merge.file);
    auto a = fileName(older.file), b = fileName(newer.file);
    check(names == (passes ? std::vector{small, combined, a, b} : std::vector{a, b, small, combined}),
        "pass changed replay filtering");
    names.clear();
    if (interrupt) interrupt->truncate = true;
    return ++passes < 3;
  }
};

struct RepeatingCoverage {
  struct Batch: std::vector<ListedFile> {
    static Batch forPage(std::span<const ListedFile>) { return {}; }
  } replacements;
  std::optional<uint64_t> retentionMs;
  std::vector<File> cutChain;
  int passes = 0;
  bool repeat(std::span<const ListedFile> victims, Term owner) {
    check(owner == older.file.term && retentionMs == 100 && victims.front().file == first.file,
        "coverage query changed between passes");
    check(replacements.size() == 2 && replacements[0].file == older.file && replacements[1].file == merge.file &&
        replacements[0].pageDateUnixMs == 115 && replacements[1].pageDateUnixMs == 110,
        "replacement pass lost an exclusion or a page clock");
    if (victims.size() > 1) throw std::length_error("narrow the replacement query");
    replacements.clear();
    return ++passes < 3;
  }
};
struct RepeatingRules {
  std::vector<int> coveredFiles(std::span<const ListedFile>, Term, const RepeatingCoverage& state) const {
    check(state.passes == 3, "coverage finished early");
    return {state.passes};
  }
};

void repeatedPasses(kj::WaitScope& wait) {
  Store store;
  store.page({first, second, merge}, 110, "next");
  store.page({older, newer}, 115);
  restore_detail::Capture capture{store.newScratch()};
  std::string last;
  auto prefix = databasePrefix(database);
  for (auto& page : store.pages) restore_detail::appendPage(capture, page, prefix, last).wait(wait);
  capture.pending.at(0).replayOnly = capture.pending.at(1).replayOnly = true;
  capture.flush().wait(wait);
  restore_detail::Evidence evidence{capture};
  RepeatingPlanner planner;
  restore_detail::feedPlanner(planner, capture, &evidence, 2).wait(wait);
  check(planner.passes == 3, "planner finished early");
  evidence.excluded.insert(fileName(newer.file));
  const std::array files{first, second};
  RepeatingRules rules;
  int completed = 0;
  auto query = [&](size_t n) {
    return restore_detail::queryCoverage<RepeatingCoverage>(rules, std::span(files).first(n), evidence, 100,
        [&](const auto& proofs) { completed += proofs.at(0); }).wait(wait);
  };
  check(!query(2) && completed == 0 && query(1) && completed == 3, "finish only a successful coverage pass");

  RepeatingPlanner interrupted;
  interrupted.interrupt = &store;
  try {
    restore_detail::feedPlanner(interrupted, capture, nullptr, 2).wait(wait);
  } catch (const kj::Exception& e) {
    check(std::string_view(e.getDescription().cStr()).find("incomplete restore scratch page") != std::string_view::npos
        && interrupted.passes == 1, "expected a short read on the first extra pass");
    return;
  }
  throw std::runtime_error("ignored truncated repeated pass");
}

void largeHistory(kj::WaitScope& wait) {
  enum History { ADJACENT, INTERRUPTED, DISTANT, WIDE };
  for (auto history : {ADJACENT, INTERRUPTED, DISTANT, WIDE}) {
    bool interrupted = history == INTERRUPTED;
    Store store;
    const uint64_t last = interrupted ? 131072 : 65536;
    const ListedFile snapshot{{File::SNAPSHOT, 1, last, {1, 1}}, 10, 0};
    // The page split changes between complete scans, including the
    // final snapshot. Interrupted cleanup removed every even log.
    for (size_t width : {997, 1000}) {
      // Together these two victims span all 65,536 merges plus a
      // snapshot. Each alone needs just one merge and the snapshot.
      if (history == DISTANT) {
        const ListedFile far{{File::SMALL_LOG, last, last, {1, 1}}, 1, 0};
        store.page({first, far}, 120, "merges");
      } else if (history == WIDE) {
        // One late file alone needs more than a batch of replacements.
        const ListedFile late{{File::SMALL_LOG, 1, last, {1, 1}}, 119, 0};
        store.page({late}, 120, "merges");
      }
      std::vector<ListedFile> page;
      for (uint64_t pos = 1; pos <= last; pos += interrupted ? 2 : 1) {
        auto kind = interrupted ? File::SMALL_LOG : File::MERGED_LOG;
        page.push_back({{kind, pos, pos, {1, 1}}, 1, 0});
        if (page.size() == width) {
          store.page(page, 120, std::to_string(pos));
          page.clear();
        }
      }
      page.push_back(snapshot);
      store.page(page, 120);
    }
    Bookmark expected{database, last, last, onePageDigest};
    for (bool direct : {false, true}) {
      auto result = direct ? store.lookup(wait, expected) : store.lookup(wait, int64_t(last * 10));
      check(result && result->resolved == expected, "missing snapshot over a large history");
      check(store.inspected == std::vector{snapshot.file}, "read a fully expired log");
      check(store.next == store.pages.size() && store.live == 0 && store.peak == 2 && store.largest == 1000,
          "restore must release captures and bound its batches");
    }
  }
}

void scratchFailure(kj::WaitScope& wait, bool truncate) {
  // Both captures lose the same suffix. Comparing only the rows
  // returned by scratch would accept the partial history through 1.
  Store store;
  store.page({first, second}, 10);
  store.page({first, second}, 11);
  store.truncate = truncate;
  store.failRead = !truncate;
  auto expected = truncate ? "incomplete restore scratch page" : "scratch unavailable";
  try {
    store.lookup(wait, 10);
  } catch (const kj::Exception& e) {
    check(std::string_view(e.getDescription().cStr()).find(expected) != std::string_view::npos &&
        store.live == 0 && store.inspected.empty(), "partial lookup after failed scratch read");
    return;
  }
  throw std::runtime_error("scratch failure ignored");
}

// Force the contributor limit independently of the input evidence budget.
struct TightRules {
  Rules rules;
  size_t limit;
  mutable size_t overflows = 0;
  auto newPlanner() const { return rules.newPlanner(); }
  template <class State>
  auto coveredFiles(std::span<const ListedFile> files, Term term, State& state) const {
    if (files.size() > limit) {
      ++overflows;
      throw std::length_error("contributor budget");
    }
    return rules.coveredFiles(files, term, state);
  }
};

void narrowQuery(kj::WaitScope& wait) {
  Store store;
  for (int i = 0; i < 2; ++i) store.page({first, second, merge}, 110);
  TightRules rules{{}, 1};
  auto lookup = [&] {
    store.next = 0;
    store.inspected.clear();
    return selectRestore<Guard, Covers>(store, rules, database, 20, 100).wait(wait);
  };
  auto point = lookup();
  check(point && point->resolved.through == 2 && rules.overflows == 2 &&
      store.inspected == std::vector{merge.file}, "narrow the query without losing the replacement");
  rules.limit = 0;
  try {
    lookup();
  } catch (const kj::Exception& e) {
    check(std::string_view(e.getDescription().cStr()).find("contributor budget") != std::string_view::npos &&
        store.live == 0 && store.inspected.empty(), "query must stop on an indivisible resource failure");
    return;
  }
  throw std::runtime_error("single-file overflow ignored");
}

void sameEndSnapshot(kj::WaitScope& wait) {
  const ListedFile snapshot{{File::SNAPSHOT, 1, 2, {1, 1}}, 10, 0};
  Store store;
  for (int i = 0; i < 2; ++i) store.page({first, second, merge, snapshot}, 110);
  Bookmark exact{database, 2, 2, onePageDigest};
  for (bool direct : {false, true}) {
    auto point = direct ? store.lookup(wait, exact) : store.lookup(wait, 20);
    check(point && point->resolved == exact && store.inspected == std::vector{snapshot.file},
        "the snapshot retires the equal-end merge but can supply that point itself");
  }
}

// Force each logical position into a separate query. Simulate a final
// overflow after earlier intervals have already returned valid evidence.
struct SliceRules {
  Rules rules;
  mutable std::vector<uint64_t> positions;
  bool failLast = false;
  auto newPlanner() const { return rules.newPlanner(); }
  template <class State>
  auto coveredFiles(std::span<const ListedFile> files, Term term, State& state) const {
    const auto& f = files.front().file;
    if (f.kind == File::SMALL_LOG) {
      if (files.size() > 1 || f.start < f.end) throw std::length_error("split required");
      if (failLast && f.end == 4) throw std::length_error("last interval unavailable");
      positions.push_back(f.end);
    }
    return rules.coveredFiles(files, term, state);
  }
};

void splitProof(kj::WaitScope& wait) {
  const ListedFile late{{File::SMALL_LOG, 1, 4, {1, 1}}, 109, 0};
  const ListedFile tail{{File::MERGED_LOG, 4, 5, {1, 1}}, 10, 0};
  SliceRules rules;
  auto lookup = [&](Store& store, int64_t time) {
    rules.positions.clear();
    store.next = 0;
    store.inspected.clear();
    return selectRestore<Guard, Covers>(store, rules, database, time, 100).wait(wait);
  };
  Store prefix;
  for (int i = 0; i < 2; ++i) prefix.page({late, merge}, 110);
  auto point = lookup(prefix, 40);
  check(point && point->resolved.through == 4 && rules.positions == std::vector<uint64_t>{1, 2, 3, 4} &&
      std::ranges::count(prefix.inspected, late.file) == 1, "only the final interval decides the endpoint");

  Store suffix;
  for (int i = 0; i < 2; ++i) suffix.page({late, tail}, 110);
  check(!lookup(suffix, 40), "the final interval must rule out an expired point");
  auto head = lookup(suffix, 50);
  check(head && head->resolved.through == 5 && std::ranges::count(suffix.inspected, late.file) == 1,
      "a kept interval preserves the original replay file");

  rules.failLast = true;
  try {
    lookup(prefix, 40);
  } catch (const kj::Exception& e) {
    check(std::string_view(e.getDescription().cStr()).find("last interval unavailable") != std::string_view::npos &&
        rules.positions == std::vector<uint64_t>{1, 2, 3} && prefix.live == 0 && prefix.inspected.empty(),
        "a failed final interval must stop the lookup before inspection");
    return;
  }
  throw std::runtime_error("accepted incomplete interval proof");
}

void scans(kj::WaitScope& wait) {
  Store shorter;
  shorter.page({first}, 10, "more");
  shorter.page({second}, 11);
  shorter.page({first}, 12);
  shorter.page({first}, 13);
  auto end = shorter.lookup(wait, 20);
  check(end && end->resolved.through == 1 && shorter.next == 4,
      "a shorter scan cannot agree with a prefix of the previous one");

  Store clock;
  clock.page({first, merge}, 109);
  clock.page({first}, 109, "last");
  clock.page({merge}, 110);
  check(!clock.lookup(wait, 10), "use the replacement clock from the second complete scan");

  const ListedFile cut{{File::CUT, 2, 2, {1, 2}}, 3, 0};
  Store store;
  store.page({first}, 10, "a");
  store.page({second}, 11);
  store.page({cut}, 12, "a");
  store.page({first, second}, 13);
  store.page({cut, first, second}, 14);
  auto point = store.lookup(wait, 20);
  check(point && point->resolved.through == 1 && store.inspected == std::vector{first.file},
      "late cut invalidates the old owner's log");

  // The name set must stabilize even when a name has no current meaning.
  Store unknown;
  for (auto name : {"x", "y", "y"}) {
    unknown.page({first}, 10);
    unknown.pages.back().objects.push_back({databasePrefix(database) + name, 2, "v1"});
  }
  check(unknown.lookup(wait, 10).has_value() && unknown.next == 3, "changed name on equal-sized scans");

  Store changed;
  changed.page({first}, 10);
  changed.pages.back().objects[0].etag = "old";
  changed.page({first}, 11);
  changed.page({first}, 12);
  check(changed.lookup(wait, 10).has_value(), "recheck changed validator");

  for (auto bad : {"", "W/\"weak\"", "a\"b"}) {
    Store invalid;
    for (int i = 0; i < 2; ++i) {
      invalid.page({first}, 10);
      invalid.pages.back().objects[0].etag = bad;
    }
    auto error = kj::runCatchingExceptions([&] { invalid.lookup(wait, 10); });
    check(error != kj::none && isStorageFailure(KJ_ASSERT_NONNULL(error)) &&
        invalid.inspected.empty() && !invalid.streams, "invalid LIST validator reached restore");
  }

  for (bool omitted : {true, false}) {
    Store invalid;
    for (int i = 0; i < 2; ++i) invalid.page({first}, 10);
    if (omitted) invalid.pages.back().objects.front().size = 0;
    else ++invalid.pages.front().objects.front().size;
    auto error = kj::runCatchingExceptions([&] { invalid.lookup(wait, 10); });
    check(error != kj::none && isStorageFailure(KJ_ASSERT_NONNULL(error)) &&
        invalid.inspected.empty() && !invalid.streams, "invalid LIST length reached restore");
  }

  Store cyclic;
  cyclic.page({}, 10, "a");
  cyclic.page({}, 11, "b");
  cyclic.page({}, 12, "a");
  try {
    cyclic.lookup(wait, 20);
  } catch (const kj::Exception& e) {
    check(std::string_view(e.getDescription().cStr()).find("repeated token") != std::string_view::npos,
        "guard failed for another reason");
    return;
  }
  throw std::runtime_error("repeated token accepted");
}
}  // namespace

int main() {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  pageOrders();
  lateUnconfirmedLog(wait);
  competingMerge(wait);
  remergedEndpoint(wait);
  latePartnerLog(wait);
  delayedFile(wait);
  replayOnly(wait);
  retention(wait);
  requests(wait);
  narrowQuery(wait);
  sameEndSnapshot(wait);
  splitProof(wait);
  scratchFailure(wait, false);
  scratchFailure(wait, true);
  repeatedPasses(wait);
  largeHistory(wait);
  scans(wait);
  writerOrders(wait);
  timestampGap(wait);
  imageIdentity(wait);
  imagePages();
  snapshotTie(wait);
  boundaries(wait);
}
