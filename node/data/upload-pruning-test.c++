#include "upload-pruning.h"

#include <kj/debug.h>

#include <algorithm>
#include <array>
#include <map>

namespace {
using namespace coworkerd;
using namespace coworkerd::data;

const Database db{{std::string(64, 'a'), std::string(64, 'b')}, 0};
constexpr Term t1{1, 1}, t2{1, 2}, t3{1, 3};
constexpr File first{File::SMALL_LOG, 1, 1, t1};
constexpr File second{File::SMALL_LOG, 2, 2, t1};
constexpr File merged{File::MERGED_LOG, 1, 2, t2};
constexpr File snapshot{File::SNAPSHOT, 1, 2, t2};
constexpr uint64_t week = 7 * 24 * 60 * 60 * 1000ull;

template <typename F>
void rejects(F run) {
  KJ_REQUIRE(kj::runCatchingExceptions(run) != kj::none);
}

struct Fixture final: UploadStore, UploadSource, ReadRules {
  Database database = db;
  Term owner = t2;
  bool leased = true, current = true, cut = true, deleted = false;
  bool marked = false, markLost = false, conflict = false, probeFailed = false;
  bool longer = false, lookupFailed = false;
  uint64_t retention = 0, modified = 1000000001, date = 1000001000, headDate = 1000001000;
  unsigned lists = 0, lookups = 0, forbidden = 0;
  std::map<std::string, std::string> objects;
  std::vector<std::string> events;
  std::function<void()> afterLatest, changed;
  kj::Promise<void>* holdMark = nullptr;

  PruningContext context() { return {database, owner, retention, *this, *this, *this, deleted}; }
  std::string name(File file) const { return key(FileKey{database, file}); }
  ListedObject item(std::string name) const { return {name, modified, "\"v\"", 1, date}; }
  kj::Promise<void> prune(std::vector<ListedObject> page, CoverageState& carry) {
    return pruneUploads(context(), std::move(page), carry);
  }

  bool cutAnswered(const Database& d, Term t) const override { return cut && d == database && t == owner; }
  bool leaseValid(Term t) const override { return leased && t == owner; }
  kj::Promise<bool> latest(Term t) override {
    KJ_REQUIRE(t == owner);
    events.push_back("latest");
    if (afterLatest) afterLatest();
    return current;
  }
  void mutate(std::string action) {
    if (!leased) ++forbidden;
    KJ_REQUIRE(leased);
    events.push_back(std::move(action));
  }
  kj::Promise<ObjectListingPage> list(Database d, std::string token) override {
    KJ_REQUIRE(d == database);
    ++lists;
    ObjectListingPage page;
    auto it = objects.upper_bound(token);
    if (it != objects.end()) {
      page.objects.push_back(item(it->first));
      if (std::next(it) != objects.end()) page.nextToken = it->first;
    }
    page.dateUnixMs = date;
    co_return page;
  }
  kj::Promise<std::optional<ListedObject>> replacement(FileKey file) override {
    ++lookups;
    if (lookupFailed) failStorage("listing unavailable");
    if (!objects.contains(key(file))) co_return std::nullopt;
    co_return item(key(file) + (longer ? ".longer" : ""));
  }
  kj::Promise<std::optional<ListedObject>> probe(FileKey file) override {
    events.push_back("probe " + fileName(file.file));
    if (!objects.contains(key(file))) co_return std::nullopt;
    auto result = item(key(file));
    result.lastModifiedUnixMs -= result.lastModifiedUnixMs % 1000;
    result.pageDateUnixMs = headDate;
    co_return result;
  }
  kj::Promise<void> remove(FileKey file) override {
    mutate("delete " + fileName(file.file));
    objects.erase(key(file));
    if (changed) changed();
    co_return;
  }

  kj::Promise<CreateResult> markFacetDeleted(FacetKey mark) override {
    KJ_REQUIRE(mark.database == database && mark.deleted && database.number);
    mutate("mark");
    if (conflict) co_return CreateResult{false, 409};
    if (marked) co_return CreateResult{false, 412};
    marked = true;
    if (holdMark) co_await kj::mv(*std::exchange(holdMark, nullptr));
    if (markLost) {
      auto error = storageFailure(kj::Exception::Type::DISCONNECTED, kj::str("lost mark reply"));
      markWriteOutcomeUnknown(error);
      kj::throwFatalException(kj::mv(error));
    }
    co_return CreateResult{true, 200};
  }
  kj::Promise<bool> facetDeleted(FacetKey mark) override {
    KJ_REQUIRE(mark.database == database && mark.deleted);
    events.push_back("confirm");
    if (probeFailed) failStorage("probe unavailable");
    return marked;
  }
  kj::Promise<void> removeFacetObject(Database d, std::string name) override {
    mutate("remove");
    KJ_REQUIRE(d == database && marked && deleted && name.starts_with(databasePrefix(d)));
    objects.erase(name);
    co_return;
  }

  // Offer even some impermissible pairs to exercise the deletion gate.
  std::vector<Covered> coveredFiles(std::span<const ListedFile> page, Term t,
      CoverageState& carry) const override {
    KJ_REQUIRE(page.size() <= 1000 && t == owner);
    std::vector<Covered> pairs;
    for (const auto& entry : page) {
      const auto& file = entry.file;
      if (file.kind == File::CUT && carry.ownCut &&
          std::find(carry.cutChain.begin(), carry.cutChain.end(), file) == carry.cutChain.end())
        pairs.push_back({file, *carry.ownCut, true});
      else if (carry.snapshot && carry.snapshot->file != file)
        pairs.push_back({file, *carry.snapshot});
      else if (carry.merged && carry.merged->file != file)
        pairs.push_back({file, *carry.merged});
      if (file.kind == File::SNAPSHOT && (!carry.snapshot || carry.snapshot->file == file))
        carry.snapshot = entry;
    }
    return pairs;
  }

  // No log publishing, kernel image, multipart work or read planning.
  std::unique_ptr<ReadPlanner> newPlanner() const override { KJ_UNREACHABLE; }
  std::optional<ReadFailure> verify(const ReadPlan&, const std::function<Verification(const File&)>&) const override {
    KJ_UNREACHABLE;
  }
  uint64_t monotonicMs() const override { KJ_UNREACHABLE; }
  kj::Promise<void> ensureHint(AlarmHint) override { KJ_UNREACHABLE; }
  bool prefixInBucket(const Database&, Term, uint64_t) const override { KJ_UNREACHABLE; }
  void commits(const FileKey&, const std::function<void(const Commit&)>&) override { KJ_UNREACHABLE; }
  std::optional<std::string> localLog(const FileKey&) override { KJ_UNREACHABLE; }
  void cacheLog(const FileKey&, std::string) override { KJ_UNREACHABLE; }
  void evictLog(const FileKey&) override { KJ_UNREACHABLE; }
  uint64_t chainChecksum(const Database&, uint64_t) override { KJ_UNREACHABLE; }
  void snapshot(const Database&, const std::function<void(const ltx::Header&, const ltx::Pages&)>&) override {
    KJ_UNREACHABLE;
  }
  void published(const FileKey&) override { KJ_UNREACHABLE; }
  bool abandoned(const MultipartCandidate&) const override { KJ_UNREACHABLE; }
  kj::Promise<std::string> range(FileKey, uint64_t, uint64_t, std::string) override { KJ_UNREACHABLE; }
  kj::Promise<CreateResult> createSmallLog(FileKey, std::string) override { KJ_UNREACHABLE; }
  kj::Promise<std::string> begin(FileKey) override { KJ_UNREACHABLE; }
  kj::Promise<std::string> part(FileKey, std::string, uint32_t, std::string) override { KJ_UNREACHABLE; }
  kj::Promise<void> complete(FileKey, std::string, std::vector<std::string>) override { KJ_UNREACHABLE; }
  kj::Promise<bool> abort(FileKey, std::string) override { KJ_UNREACHABLE; }
  kj::Promise<MultipartCandidates> multipart(Database, std::string, std::string) override { KJ_UNREACHABLE; }
};

void covers(kj::WaitScope& wait) {
  Fixture f;
  auto& objects = f.objects;
  CoverageState carry{{}, ListedFile{merged}};
  const File oldSnapshot{File::SNAPSHOT, 1, 1, t1};
  const File cut{File::CUT, 2, 2, t1};
  objects[f.name(merged)] = "ab";
  auto check = [&](File file, bool keep) {
    auto key = f.name(file);
    objects[key] = "victim";
    f.prune({f.item(key)}, carry).wait(wait);
    KJ_REQUIRE(objects.contains(key) == keep);
  };
  check(first, false);
  check({File::MERGED_LOG, 1, 1, t1}, true);
  check(cut, true);
  check(oldSnapshot, true);
  check({File::SMALL_LOG, 1, 3, t1}, true);
  File suffix{File::MERGED_LOG, 2, 2, t2};
  objects[f.name(suffix)] = "b";
  carry = {{}, ListedFile{suffix}};
  check(first, true);
  carry = {ListedFile{snapshot}};
  objects[f.name(snapshot)] = "ab";
  check({File::SMALL_LOG, 1, 1, t3}, true);
  check(merged, false);
  check(cut, false);
  check(oldSnapshot, false);
  check({File::SNAPSHOT, 1, 2, t1}, true);
  check({File::SMALL_LOG, 2, 3, t1}, true);
  auto foreign = key(FileKey{{db.object, 3}, first});
  auto unknown = databasePrefix(db) + "log/2/unknown";
  f.events.clear();
  f.prune({f.item(unknown), f.item(foreign)}, carry).wait(wait);
  KJ_REQUIRE(f.events.empty());
}

void retentionAndOrder(kj::WaitScope& wait) {
  Fixture f;
  f.retention = week;
  f.objects[f.name(first)] = f.objects[f.name(second)] = "log";
  f.objects[f.name(merged)] = "replacement";
  auto scan = [&] {
    f.events.clear();
    CoverageState carry{{}, ListedFile{merged}};
    auto old = f.item(f.name(first));
    old.lastModifiedUnixMs = 1;
    old.pageDateUnixMs = UINT64_MAX;
    f.prune({old, f.item(f.name(second))}, carry).wait(wait);
  };
  auto kept = [&] {
    auto count = f.lookups;
    scan();
    KJ_REQUIRE(f.lookups == count + 1 && f.events.empty() && f.objects.size() == 3);
  };
  f.modified = 0;
  kept();
  f.modified = 1000000001;
  f.date = 0;
  kept();
  f.date = f.modified - 1;
  kept();
  f.date = f.modified + week - 1;
  f.headDate = f.date;  // HEAD rounds the modification time down by 1 ms.
  kept();
  ++f.date;
  f.headDate = f.modified;
  f.longer = true;
  kept();
  f.longer = false;
  f.lookupFailed = true;
  rejects(scan);
  f.lookupFailed = false;
  f.cut = false;
  rejects(scan);
  f.cut = true;
  f.current = false;
  scan();
  KJ_REQUIRE(f.events.size() == 2 && f.events.back() == "latest" && f.objects.size() == 3);
  f.current = true;
  f.afterLatest = [&] { f.leased = false; };
  rejects(scan);
  KJ_REQUIRE(f.objects.size() == 3 && !f.forbidden);
  f.leased = true;
  f.afterLatest = [&] { f.cut = false; };
  rejects(scan);
  KJ_REQUIRE(f.objects.size() == 3);
  f.cut = true;
  f.afterLatest = {};
  scan();
  const auto probe = "probe " + fileName(merged);
  const std::vector<std::string> expected{probe, "latest", "delete " + fileName(first),
      probe, "latest", "delete " + fileName(second)};
  KJ_REQUIRE(f.events == expected && f.objects.size() == 1);
}

void acrossPages(kj::WaitScope& wait) {
  Fixture f;
  f.retention = week;
  for (auto file : {first, second, snapshot}) f.objects[f.name(file)] = "data";
  CoverageState carry{ListedFile{snapshot}};
  auto sweep = [&] {
    for (auto file : {first, second}) f.prune({f.item(f.name(file))}, carry).wait(wait);
  };
  f.date = f.modified + week - 1;
  sweep();
  KJ_REQUIRE(f.objects.size() == 3 && f.lookups == 1);
  KJ_REQUIRE(carry.snapshot->lastModifiedUnixMs == f.modified && carry.snapshot->pageDateUnixMs == f.date);
  // On the next sweep the cover's own page is already available.
  carry = {};
  ++f.date;
  f.prune({f.item(f.name(snapshot))}, carry).wait(wait);
  f.date = f.modified;
  f.lookupFailed = true;
  f.objects.erase(f.name(snapshot));
  sweep();
  KJ_REQUIRE(f.objects.size() == 2 && f.events.size() == 2);
  f.objects[f.name(snapshot)] = "data";
  sweep();
  KJ_REQUIRE(f.lookups == 1 && f.objects.size() == 1 && f.objects.contains(f.name(snapshot)));
}

void facets(kj::WaitScope& wait) {
  Fixture fresh;
  fresh.database.number = 1;
  fresh.objects[fresh.name(first)] = "data";
  removeFacet(fresh.context()).wait(wait);
  const std::vector<std::string> direct{"mark", "latest", "remove"};
  KJ_REQUIRE(fresh.deleted && fresh.objects.empty() && fresh.events == direct);

  Fixture f;
  auto remove = [&] { removeFacet(f.context()).wait(wait); };
  rejects(remove);
  KJ_REQUIRE(!f.lists && f.events.empty());
  f.database.number = 12;
  f.retention = UINT64_MAX;
  auto future = databasePrefix(f.database) + "future/a b+%2F";
  f.objects[future] = f.objects[f.name(first)] = "data";
  f.leased = false;
  rejects(remove);
  KJ_REQUIRE(f.events.empty() && f.forbidden == 0);
  f.leased = true;
  f.conflict = true;
  rejects(remove);
  KJ_REQUIRE(!f.deleted && !f.lists && f.objects.size() == 2);
  f.conflict = false;
  f.markLost = f.probeFailed = true;
  auto gate = kj::newPromiseAndFulfiller<void>();
  f.holdMark = &gate.promise;
  auto deleting = removeFacet(f.context()).eagerlyEvaluate(nullptr);
  KJ_REQUIRE(!deleting.poll(wait) && f.marked && !f.deleted && !f.lists);
  gate.fulfiller->fulfill();
  rejects([&] { deleting.wait(wait); });
  KJ_REQUIRE(!f.deleted && !f.lists);
  f.probeFailed = false;
  f.current = false;
  rejects(remove);
  KJ_REQUIRE(f.deleted && f.objects.size() == 2);
  f.current = true;
  f.afterLatest = [&] { f.leased = false; };
  rejects(remove);
  KJ_REQUIRE(f.objects.size() == 2 && !f.forbidden);
  f.leased = true;
  f.afterLatest = {};
  f.events.clear();
  auto late = kj::newPromiseAndFulfiller<void>();
  auto completion = late.promise.then([&] { f.objects[f.name(snapshot)] = "late"; }).eagerlyEvaluate(nullptr);
  remove();
  const std::vector<std::string> expected{"mark", "confirm", "latest", "remove", "latest", "remove"};
  KJ_REQUIRE(f.events == expected && f.objects.empty() && f.marked);
  late.fulfiller->fulfill();
  completion.wait(wait);
  KJ_REQUIRE(f.objects.size() == 1);
  remove();
  KJ_REQUIRE(f.objects.empty() && f.marked);
  const auto registry = key(FacetKey{f.database, false});
  f.objects[registry] = "registered";
  f.events.clear();
  rejects(remove);
  KJ_REQUIRE(f.objects.contains(registry) && f.events.size() == 2);
}

// Independent tiny reader. Every commit changes the same page. Each
// image or range stores its last page value, a, b, c or d. A stale range
// reaching past the cut deliberately has a different value.
struct Replay {
  std::vector<File> chain;
  uint64_t through = 0;
};

Replay replay(const Fixture& f) {
  Replay result;
  std::map<Term, File> cuts;
  std::vector<File> files;
  for (const auto& [name, value] : f.objects) {
    auto file = parseFileName(std::string_view(name).substr(databasePrefix(db).size()));
    if (!file) continue;
    if (file->kind == File::CUT) {
      KJ_REQUIRE(cuts.emplace(file->term, *file).second);
    } else {
      files.push_back(*file);
    }
  }
  if (!cuts.empty()) {
    auto cursor = std::prev(cuts.end());
    for (;;) {
      result.chain.push_back(cursor->second);
      auto prior = cursor->second.previousCut;
      if (!prior) break;
      cursor = cuts.find(*prior);
      if (cursor == cuts.end()) break;
    }
  }
  auto counts = [&](const File& file) {
    for (auto& cut : result.chain)
      if (cut.term > file.term && file.end >= cut.start) return false;
    for (auto& other : files)
      if (other.kind == File::SNAPSHOT && other.term > file.term && file.end > other.end) return false;
    return true;
  };
  auto apply = [&](const File& file) {
    KJ_REQUIRE(f.objects.at(f.name(file)) == std::string(1, char('a' + file.end - 1)));
    result.through = file.end;
  };
  for (const auto& file : files) {
    if (file.kind == File::SNAPSHOT && counts(file) && file.end > result.through) apply(file);
  }
  for (;;) {
    std::optional<File> best;
    bool later = false;
    for (auto& file : files) {
      if (file.kind == File::SNAPSHOT || !counts(file) || file.end <= result.through) continue;
      later = true;
      if (file.start <= result.through + 1 && (!best || file.term > best->term ||
          (file.term == best->term && file.end > best->end))) best = file;
    }
    if (!best) {
      KJ_REQUIRE(!later);
      return result;
    }
    apply(*best);
  }
}

void delayedCuts(kj::WaitScope& wait) {
  for (bool delayed : {true, false}) {
    Fixture f;
    f.owner = t3;
    f.retention = week;
    const uint64_t a = delayed ? 1 : 3, b = delayed ? 1 : 2, c = delayed ? 2 : 4;
    const File predecessor{File::CUT, a, a, t1}, outside{File::CUT, b, b, t2};
    const File own{File::CUT, c, c, t3, t1};
    auto& objects = f.objects;
    objects[f.name(predecessor)] = {};
    if (delayed) {
      KJ_REQUIRE(replay(f).through == 0);
      objects[f.name(first)] = "a";
      KJ_REQUIRE(replay(f).through == 1);
    }
    objects[f.name(own)] = {};
    if (!delayed) objects[f.name(outside)] = {};
    const std::vector<File> expected{own, predecessor};
    auto opened = replay(f);
    KJ_REQUIRE(opened.chain == expected);
    CoverageState carry{{}, {}, opened.chain, ListedFile{own}};
    std::string token;
    do {
      auto page = f.list(db, token).wait(wait);
      if (delayed && token.empty()) {
        KJ_REQUIRE(page.objects.front().key == f.name(predecessor));
        objects[f.name(outside)] = {};
        KJ_REQUIRE(replay(f).through == 1);
      }
      f.prune(std::move(page.objects), carry).wait(wait);
      token = std::move(page.nextToken);
      KJ_REQUIRE(replay(f).through == (delayed ? 1 : 0));
    } while (!token.empty());
    const std::vector<std::string> events{"probe " + fileName(own), "latest", "delete " + fileName(outside)};
    KJ_REQUIRE(f.events == events && !f.lookups && replay(f).chain == expected);
    KJ_REQUIRE(!objects.contains(f.name(outside)) && objects.contains(f.name(own)) && objects.contains(f.name(predecessor)));

    objects[f.name(outside)] = {};
    objects.erase(f.name(own));
    f.prune({f.item(f.name(outside))}, carry).wait(wait);
    KJ_REQUIRE(objects.contains(f.name(outside)));
    objects[f.name(own)] = {};
    f.current = false;
    f.prune({f.item(f.name(outside))}, carry).wait(wait);
    KJ_REQUIRE(objects.contains(f.name(outside)));
    f.current = true;
    auto conflicting = own;
    ++conflicting.start;
    ++conflicting.end;
    objects[f.name(conflicting)] = {};
    f.prune({f.item(f.name(conflicting))}, carry).wait(wait);
    KJ_REQUIRE(objects.contains(f.name(conflicting)));
    objects.erase(f.name(conflicting));
    File wrongPredecessor{File::CUT, a, a, {1, 4}};
    carry.cutChain = {own, wrongPredecessor};
    f.prune({f.item(f.name(outside))}, carry).wait(wait);
    KJ_REQUIRE(objects.contains(f.name(outside)));
    carry.cutChain.clear();
    f.prune({f.item(f.name(outside))}, carry).wait(wait);
    KJ_REQUIRE(objects.contains(f.name(outside)));
    // A previously missing link returned since the scan. Its term is
    // explicitly named, so absence from that earlier vector proves nothing.
    carry.cutChain = {own};
    f.prune({f.item(f.name(predecessor))}, carry).wait(wait);
    KJ_REQUIRE(objects.contains(f.name(predecessor)));
  }
}

void histories(kj::WaitScope& wait) {
  // The delayed DELETE of first was sent after its merge. A partner can
  // recreate first. A late old log must never overwrite the committed page.
  std::array<int, 6> order{0, 1, 2, 3, 4, 5};
  do {
    if (std::find(order.begin(), order.end(), 4) < std::find(order.begin(), order.end(), 3)) continue;
    Fixture f;
    const File cut{File::CUT, 3, 3, t2};
    const File oldMerge{File::MERGED_LOG, 1, 2, t1}, late{File::SMALL_LOG, 2, 4, t1};
    const File third{File::SMALL_LOG, 3, 3, t2}, fourth{File::SMALL_LOG, 4, 4, t2};
    const File snap{File::SNAPSHOT, 1, 3, t2};
    auto& objects = f.objects;
    objects[f.name(first)] = "a";
    objects[f.name(oldMerge)] = "b";
    objects[f.name(third)] = "c";
    objects[f.name(cut)] = {};
    bool fourthPresent = false, swept = false;
    bool partnerPresent = false;
    auto check = [&] { KJ_REQUIRE(replay(f).through == (fourthPresent ? 4 : 3)); };
    f.changed = check;
    check();
    for (int event : order) {
      switch (event) {
        case 0:
          objects[f.name(first)] = "a";
          partnerPresent = swept;
          break;
        case 1:
          objects.erase(f.name(first));
          partnerPresent = false;
          break;
        case 2: objects[f.name(late)] = "x"; break;
        case 3: objects[f.name(snap)] = "c"; break;
        case 4: {
          CoverageState carry{ListedFile{snap}, {}, {cut}, ListedFile{cut}};
          std::string token;
          do {
            auto page = f.list(db, token).wait(wait);
            f.prune(std::move(page.objects), carry).wait(wait);
            token = std::move(page.nextToken);
          } while (!token.empty());
          swept = true;
          break;
        }
        case 5:
          objects[f.name(fourth)] = "d";
          fourthPresent = true;
          break;
      }
      check();
    }
    KJ_REQUIRE(objects.contains(f.name(first)) == partnerPresent && objects.contains(f.name(late)));
    KJ_REQUIRE(!objects.contains(f.name(oldMerge)) && !objects.contains(f.name(cut)));
  } while (std::next_permutation(order.begin(), order.end()));
}

}  // namespace

int main() {
  auto io = kj::setupAsyncIo();
  covers(io.waitScope);
  retentionAndOrder(io.waitScope);
  acrossPages(io.waitScope);
  facets(io.waitScope);
  delayedCuts(io.waitScope);
  histories(io.waitScope);
}
