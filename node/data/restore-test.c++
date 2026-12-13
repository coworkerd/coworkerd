#include "restore.h"

#include <algorithm>
#include <array>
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

void pageOrders() {
  const std::array<KeptFile, 4> files{{
    {{File::SNAPSHOT, 1, 3, {1, 1}}, 100, 31},
    {{File::SMALL_LOG, 4, 5, {1, 1}}, 100, 51},
    {{File::CUT, 6, 6, {1, 2}}, 0, 0},
    {{File::MERGED_LOG, 6, 9, {1, 2}}, 200, 91},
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
    std::vector<File> logs;
    for (const auto& f : files) {
      if (f.kind == File::CUT) {
        plan.cutChain.push_back(f);
        continue;
      }
      auto line = std::ranges::find_if(files, [&](const File& other) {
        return other.term > f.term && ((other.kind == File::CUT && f.end >= other.start) ||
            (other.kind == File::SNAPSHOT && f.end > other.end));
      });
      if (line != files.end()) plan.excluded.push_back({f, *line});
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
        else if (!choice || preferLog(log, *choice)) choice = &log;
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

struct Covers: CoverageState {
  std::vector<ListedFile> replacements;
};

struct Rules final: ReadRules {
  std::unique_ptr<ReadPlanner> newPlanner() const override { return std::make_unique<Planner>(); }
  std::optional<ReadFailure> verify(const ReadPlan&,
      const std::function<Verification(const File&)>&) const override {
    throw std::runtime_error("selection must not apply pages to a database");
  }
  std::vector<Covered> coveredFiles(std::span<const ListedFile> files, Term, CoverageState& state) const override {
    const auto& covers = static_cast<Covers&>(state).replacements;
    std::vector<Covered> result;
    for (const auto& item : files) {
      const auto& f = item.file;
      const ListedFile* first = nullptr;
      for (const auto& cover : covers) {
        const auto& c = cover.file;
        if (c.kind == File::MERGED_LOG && f.kind != File::SMALL_LOG) continue;
        if (c.start > f.start || c.end < f.end || (f.kind == File::SNAPSHOT && f.end == c.end)) continue;
        if (!first || cover.lastModifiedUnixMs < first->lastModifiedUnixMs) first = &cover;
      }
      if (first) result.push_back({f, *first});
    }
    return result;
  }
};

struct Store final: RestoreSource {
  std::vector<ObjectListingPage> pages;
  std::map<std::string, End> metadata;
  std::vector<File> inspected;
  size_t next = 0;
  void page(std::vector<ListedFile> files, uint64_t date, std::string token = {}) {
    ObjectListingPage page;
    page.dateUnixMs = date;
    page.nextToken = std::move(token);
    for (const auto& entry : files) {
      auto f = entry.file;
      page.objects.push_back({key(FileKey{database, f}), entry.lastModifiedUnixMs, "\"v1\""});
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
  kj::Promise<End> inspect(FileKey key, std::string tag) override {
    check(next == pages.size(), "metadata read before matching scans");
    check(key.database == database && tag == "\"v1\"", "metadata identity");
    inspected.push_back(key.file);
    return metadata.at(fileName(key.file));
  }
  std::optional<RestoreRequest> lookup(kj::WaitScope& wait, std::variant<int64_t, Bookmark> request) {
    Rules rules;
    next = 0;
    inspected.clear();
    return selectRestore<Guard, Covers>(*this, rules, database, std::move(request), 100).wait(wait);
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
      store.page({first}, 101, "next");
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
  check(!visible(109, {unknown, older}), "unknown cover age");
  auto partial = merge;
  partial.file.start = 2;
  check(visible(110, {partial}), "a partial cover cannot expire a log");
}

void requests(kj::WaitScope& wait) {
  Store store;
  for (int i = 0; i < 2; ++i) store.page({first, second, merge, older}, 85);
  auto point = store.lookup(wait, 20);
  Bookmark exact{database, 2, 2};
  check(point && point->resolved == exact && std::get<int64_t>(point->requested) == 20 &&
      point->sourceNamespaceId == database.object.namespaceId, "timestamp intent");
  auto direct = store.lookup(wait, exact);
  check(direct && direct->resolved == exact && std::get<Bookmark>(direct->requested) == exact, "bookmark intent");
  check(!store.lookup(wait, Bookmark{database, 2, 99}), "mismatched checksum");
  auto reused = exact;
  reused.database.object.namespaceId = std::string(64, 'c');
  check(!store.lookup(wait, reused) && store.next == 0, "foreign source after name reuse");
  check(!store.lookup(wait, Bookmark{database, 4, 4}), "unavailable bookmark");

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

void scans(kj::WaitScope& wait) {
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

  Store changed;
  changed.page({first}, 10);
  changed.pages.back().objects[0].etag = "\"old\"";
  changed.page({first}, 11);
  changed.page({first}, 12);
  check(changed.lookup(wait, 10).has_value(), "recheck changed validator");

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
  retention(wait);
  requests(wait);
  scans(wait);
}
