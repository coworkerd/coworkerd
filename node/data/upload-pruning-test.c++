#include "upload-pruning.h"

#include <kj/debug.h>

#include <algorithm>
#include <array>
#include <map>
#include <set>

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

template <typename F>
void storageError(F run, bool uncertain = false) {
  auto error = kj::runCatchingExceptions(run);
  auto& failure = KJ_REQUIRE_NONNULL(error);
  KJ_REQUIRE(isStorageFailure(failure) && isWriteOutcomeUnknown(failure) == uncertain);
}

struct Fixture final: UploadStore, UploadSource, ReadRules {
  enum Fault { NONE, HEAD, LATEST, DELETE_FILE, LIST, DELETE_FACET } fault = NONE;
  bool allOutside = false, extraCandidate = false, lateMark = false;
  PruningProgress* progress = nullptr;
  Database database = db;
  Term owner = t2;
  bool leased = true, current = true, cut = true, deleted = false;
  bool paused = false, loseIntent = false, delayIntent = false, intentProbeFailed = false;
  std::set<std::string> intents;
  kj::Promise<void>* holdIntent = nullptr;
  bool marked = false, markLost = false, conflict = false, probeFailed = false;
  bool longer = false, lookupFailed = false;
  uint64_t retention = 0, modified = 1000000001, date = 1000001000, headDate = 1000001000;
  std::string etag = "v";
  unsigned lists = 0, lookups = 0, forbidden = 0;
  std::map<std::string, std::string> objects;
  std::vector<std::string> events;
  std::function<void()> afterLatest, afterProbe, onRemove, changed;
  kj::Promise<void>* holdMark = nullptr;

  PruningContext context() { return {database, owner, retention, *this, *this, *this, paused, deleted, progress}; }
  std::string name(File file) const { return key(FileKey{database, file}); }
  ListedObject item(std::string name) const { return {name, modified, etag, 1, date}; }
  kj::Promise<void> prune(std::vector<ListedObject> page, CoverageState& carry) {
    return pruneUploads(context(), std::move(page), carry);
  }

  bool cutAnswered(const Database& d, Term t) const override { return cut && d == database && t == owner; }
  bool leaseValid(Term t) const override { return leased && t == owner; }
  kj::Promise<bool> latest(Term t) override {
    KJ_REQUIRE(t == owner);
    events.push_back("latest");
    if (fault == LATEST) failStorage("term unavailable");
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
    if (fault == LIST) failStorage("listing unavailable");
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
    if (afterProbe) afterProbe();
    if (fault == HEAD) failStorage("HEAD unavailable");
    if (!objects.contains(key(file))) co_return std::nullopt;
    auto result = item(key(file));
    result.lastModifiedUnixMs -= result.lastModifiedUnixMs % 1000;
    result.etag = "\"" + etag + "\"";
    result.pageDateUnixMs = headDate;
    co_return result;
  }
  kj::Promise<void> remove(FileKey file) override {
    if (fault == DELETE_FILE) failStorage("delete failed");
    mutate("delete " + fileName(file.file));
    if (onRemove) onRemove();
    objects.erase(key(file));
    if (changed) changed();
    co_return;
  }

  kj::Promise<CreateResult> markFacetIntent(FacetIntentKey intent) override {
    KJ_REQUIRE(paused && database.number && intent.database == database && intent.term == owner);
    mutate("request");
    if (holdIntent) co_await kj::mv(*std::exchange(holdIntent, nullptr));
    if (!delayIntent && !intents.insert(key(intent)).second) co_return CreateResult{false, 412};
    if (loseIntent) {
      auto error = storageFailure(kj::Exception::Type::DISCONNECTED, kj::str("lost request reply"));
      markWriteOutcomeUnknown(error);
      kj::throwFatalException(kj::mv(error));
    }
    co_return CreateResult{true, 200};
  }
  kj::Promise<bool> facetIntentPresent(FacetIntentKey intent) override {
    events.push_back("confirm request");
    if (intentProbeFailed) failStorage("request probe unavailable");
    return intents.contains(key(intent));
  }
  kj::Promise<void> removeFacetIntent(FacetIntentKey intent) override {
    mutate("remove request");
    intents.erase(key(intent));
    co_return;
  }
  kj::Promise<CreateResult> markFacetDeleted(FacetKey mark) override {
    KJ_REQUIRE(mark.database == database && mark.deleted && database.number);
    mutate("mark");
    if (conflict) co_return CreateResult{false, 409};
    if (marked) co_return CreateResult{false, 412};
    if (!lateMark) marked = true;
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
    if (fault == DELETE_FACET) failStorage("facet delete failed");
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
          (allOutside || std::find(carry.cutChain.begin(), carry.cutChain.end(), file) == carry.cutChain.end()))
        pairs.push_back({file, *carry.ownCut, true});
      else if (carry.snapshot && carry.snapshot->file != file)
        pairs.push_back({file, *carry.snapshot});
      else if (carry.merged && carry.merged->file != file)
        pairs.push_back({file, *carry.merged});
      if (file.kind == File::SNAPSHOT && (!carry.snapshot || carry.snapshot->file == file))
        carry.snapshot = entry;
    }
    if (extraCandidate) pairs.push_back(pairs.front());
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
  PruningProgress progress;
  f.progress = &progress;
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
  progress = {};
  carry = {};
  ++f.date;
  f.prune({f.item(f.name(snapshot))}, carry).wait(wait);
  f.date = f.modified;
  f.lookupFailed = true;
  f.objects.erase(f.name(snapshot));
  sweep();
  KJ_REQUIRE(f.objects.size() == 2 && f.events.size() == 1);
  f.objects[f.name(snapshot)] = "data";
  f.modified += 2000;
  f.etag = "new";
  sweep();  // Still deferred until a fresh sweep.
  KJ_REQUIRE(f.objects.size() == 3 && f.events.size() == 1 && f.lookups == 1);
  f.lookupFailed = false;
  progress = {};
  f.date = f.modified + week - 1;
  sweep();
  KJ_REQUIRE(f.lookups == 2 && f.objects.size() == 3);
  progress = {};
  ++f.date;
  sweep();
  KJ_REQUIRE(f.lookups == 3 && f.objects.size() == 1 && f.objects.contains(f.name(snapshot)));
}

void versionChange(kj::WaitScope& wait) {
  for (int change : {0, 1, 2, 3, 4}) {
    Fixture f;
    PruningProgress progress;
    f.progress = &progress;
    f.retention = week;
    for (auto file : {first, second, snapshot}) f.objects[f.name(file)] = "data";
    f.date = f.modified + week;
    CoverageState carry{};
    f.prune({f.item(f.name(snapshot))}, carry).wait(wait);
    f.prune({f.item(f.name(first))}, carry).wait(wait);
    KJ_REQUIRE(!f.objects.contains(f.name(first)) && !f.lookups);
    f.events.clear();
    if (change == 0) f.modified += 2000;  // Only the timestamp changed.
    if (change == 1) f.etag = "different";  // Same time, new validator.
    if (change == 2) {
      ++f.modified;  // Within one HEAD second, visible on a later LIST.
      f.prune({f.item(f.name(snapshot))}, carry).wait(wait);
    }
    if (change == 3) {
      f.etag = "different";
      f.lookupFailed = true;
    }
    if (change == 4) f.etag.clear();
    auto again = [&] { f.prune({f.item(f.name(second))}, carry).wait(wait); };
    if (change == 3) storageError(again);
    else again();
    KJ_REQUIRE(f.lookups == 1 && f.objects.contains(f.name(second)) == (change != 1));
    if (change != 1) {
      again();
      KJ_REQUIRE(f.lookups == 1 && f.objects.contains(f.name(second)));
    }
  }
}

void facets(kj::WaitScope& wait) {
  Fixture fresh;
  fresh.database.number = 1;
  fresh.objects[fresh.name(first)] = "data";
  fresh.objects[databasePrefix(fresh.database)] = "";
  removeFacet(fresh.context()).wait(wait);
  const std::vector<std::string> direct{"request", "latest", "mark", "latest", "remove", "latest", "remove"};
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
  storageError([&] { deleting.wait(wait); }, true);
  KJ_REQUIRE(!f.deleted && !f.lists);
  f.probeFailed = false;
  f.current = false;
  rejects(remove);
  KJ_REQUIRE(!f.deleted && f.paused && f.objects.size() == 2);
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
  const std::vector<std::string> expected{"request", "confirm request", "latest", "mark", "confirm",
      "latest", "remove", "latest", "remove"};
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
  KJ_REQUIRE(f.objects.contains(registry) && f.events.empty());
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

void facetOrders(kj::WaitScope& wait) {
  for (bool failProbe : {true, false}) {
    for (bool request : {true, false}) {
      Fixture f;
      f.database.number = 10;
      f.objects[f.name(first)] = "a";
      const auto intent = key(FacetIntentKey{f.database, f.owner});
      f.loseIntent = f.delayIntent = request;
      f.intentProbeFailed = failProbe;
      f.markLost = f.lateMark = !request;
      f.probeFailed = failProbe;
      storageError([&] { removeFacet(f.context()).wait(wait); }, true);
      KJ_REQUIRE(f.paused && !f.deleted && !f.marked && f.objects.size() == 1 && !f.lists);
      if (request) f.intents.insert(intent);
      else f.marked = true;
      CoverageState carry{ListedFile{snapshot}};
      rejects([&] { f.prune({f.item(f.name(first))}, carry).wait(wait); });
      f.intentProbeFailed = f.probeFailed = f.loseIntent = f.delayIntent = f.markLost = f.lateMark = false;
      removeFacet(f.context()).wait(wait);
      KJ_REQUIRE(f.deleted && f.marked && f.objects.empty());
    }
  }
  for (bool conflict : {true, false}) {
    Fixture f;
    f.database.number = 10;
    f.conflict = f.marked = conflict;
    f.markLost = !conflict;
    f.loseIntent = true;
    f.objects[f.name(first)] = "a";
    removeFacet(f.context()).wait(wait);
    const std::vector<std::string> expected{"request", "confirm request", "latest", "mark", "confirm",
        "latest", "remove"};
    KJ_REQUIRE(f.events == expected && f.deleted && f.objects.empty());
  }

  // The successor did not see the request. Its cut and confirmed write
  // both precede the delayed create, even when the cut is later compacted.
  for (bool compacted : {false, true}) {
    Fixture f;
    f.database.number = 10;
    f.owner = t1;
    auto gate = kj::newPromiseAndFulfiller<void>();
    f.holdIntent = &gate.promise;
    auto attempt = removeFacet(f.context()).eagerlyEvaluate(nullptr);
    KJ_REQUIRE(!attempt.poll(wait) && f.paused && f.intents.empty() && f.events.size() == 1);
    f.current = false;
    const File cut{File::CUT, 1, 1, t2}, log{File::SMALL_LOG, 1, 1, t2};
    const File image{File::SNAPSHOT, 1, 1, t2};
    f.objects[f.name(cut)] = {};
    f.objects[f.name(log)] = "a";
    gate.fulfiller->fulfill();
    rejects([&] { attempt.wait(wait); });
    KJ_REQUIRE(!f.marked && f.events.back() == "latest" && f.intents.size() == 1 && !f.lists);
    f.owner = t2;
    f.current = true;
    f.paused = false;
    auto old = FacetIntentKey{f.database, t1};
    auto own = FacetIntentKey{f.database, t2};
    f.intents.insert(key(own));
    auto remove = [&](File proof) { removeExcludedFacetIntent(f.context(), old, proof).wait(wait); };
    f.events.clear();
    rejects([&] { remove(log); });
    rejects([&] { remove({File::CUT, 1, 1, t1}); });
    rejects([&] { remove({File::CUT, 1, 1, t3}); });
    auto foreign = old;
    ++foreign.database.number;
    rejects([&] { removeExcludedFacetIntent(f.context(), foreign, cut).wait(wait); });
    KJ_REQUIRE(f.events.empty());
    if (compacted) {
      f.objects[f.name(image)] = "a";
      f.objects.erase(f.name(cut));
      storageError([&] { remove(cut); });
    }
    const auto boundary = compacted ? image : cut;
    f.current = false;
    rejects([&] { remove(boundary); });
    f.current = true;
    f.afterLatest = [&] { f.leased = false; };
    rejects([&] { remove(boundary); });
    f.afterLatest = {};
    f.leased = true;
    KJ_REQUIRE(f.intents.size() == 2 && !f.forbidden);
    f.events.clear();
    auto before = f.objects;
    remove(boundary);
    const std::vector<std::string> expected{"probe " + fileName(boundary), "latest", "remove request"};
    KJ_REQUIRE(f.events == expected && !f.marked && f.objects == before &&
        f.intents.size() == 1 && f.intents.contains(key(own)));
  }

  // In the reverse order the known earlier request has no higher cut.
  // The successor finishes deletion in its own term before any cleanup.
  Fixture f;
  f.database.number = 4;
  f.cut = false;
  f.intents.insert(key(FacetIntentKey{f.database, t1}));
  f.objects[f.name(first)] = "a";
  auto mark = kj::newPromiseAndFulfiller<void>();
  f.holdMark = &mark.promise;
  auto result = removeFacet(f.context()).eagerlyEvaluate(nullptr);
  KJ_REQUIRE(!result.poll(wait) && !f.deleted && f.intents.size() == 2 &&
      f.intents.contains(key(FacetIntentKey{f.database, t2})) && f.objects.size() == 1 && !f.lists);
  mark.fulfiller->fulfill();
  result.wait(wait);
  KJ_REQUIRE(f.deleted && f.marked && f.objects.empty());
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

void restoredLinks(kj::WaitScope& wait) {
  Fixture f;
  f.owner = t3;
  f.retention = week;
  const File low{File::CUT, 1, 1, t1}, middle{File::CUT, 2, 2, t2, t1}, own{File::CUT, 3, 3, t3, t2};
  f.objects[f.name(own)] = {};
  CoverageState carry{{}, {}, {own}, ListedFile{own}};
  f.prune({f.item(f.name(own))}, carry).wait(wait);
  // Both missing ancestors are restored by late retries before the next page.
  f.objects[f.name(low)] = f.objects[f.name(middle)] = {};
  f.prune({f.item(f.name(low)), f.item(f.name(middle))}, carry).wait(wait);
  const std::vector<File> chain{own, middle, low};
  KJ_REQUIRE(f.events.empty() && replay(f).chain == chain);

  // A linked cut follows the same age gate as other covered history.
  const File cover{File::SNAPSHOT, 1, 3, t3};
  f.objects[f.name(cover)] = "c";
  f.date = f.modified + week - 1;
  carry = {ListedFile{cover, f.modified, f.date}, {}, chain, ListedFile{own}};
  f.prune({f.item(f.name(low))}, carry).wait(wait);
  KJ_REQUIRE(f.objects.contains(f.name(low)));
  ++f.date;
  ++carry.snapshot->pageDateUnixMs;
  f.prune({f.item(f.name(low))}, carry).wait(wait);
  KJ_REQUIRE(!f.objects.contains(f.name(low)));
}

void manyCuts(kj::WaitScope& wait) {
  Fixture f;
  f.owner = {1, 20000};
  f.allOutside = true;
  CoverageState carry{};
  for (uint64_t i = 10000; i; --i) {
    File cut{File::CUT, i, i, {1, 2 * i}};
    if (i > 1) cut.previousCut = Term{1, 2 * i - 2};
    carry.cutChain.push_back(cut);
  }
  carry.ownCut = ListedFile{carry.cutChain.front()};
  f.objects[f.name(carry.ownCut->file)] = {};
  PruningProgress progress;
  f.progress = &progress;
  for (uint64_t start = 1; start <= 10000; start += 1000) {
    std::vector<ListedObject> page;
    for (uint64_t i = start; i < start + 1000; ++i)
      page.push_back(f.item(f.name({File::CUT, i, i, {1, i * 2 - 1}})));
    f.prune(std::move(page), carry).wait(wait);
  }
  KJ_REQUIRE(f.events.size() == 30000 && progress.cutComparisons <= 150000);
}

void blockedCovers(kj::WaitScope& wait) {
  Fixture f;
  const File cut{File::CUT, 2, 2, t2}, later{File::SMALL_LOG, 2, 2, t2};
  const File stale{File::SNAPSHOT, 1, 2, t1};
  const File future{File::SNAPSHOT, 1, 2, {2, 1}}, higher{File::SMALL_LOG, 1, 1, {2, 1}};
  CoverageState carry{ListedFile{stale}, {}, {cut}, ListedFile{cut}};
  for (auto file : {cut, later, stale, future, higher}) f.objects[f.name(file)] = "x";
  f.prune({f.item(f.name(later))}, carry).wait(wait);
  carry.snapshot = ListedFile{future};
  f.prune({f.item(f.name(later))}, carry).wait(wait);
  carry.snapshot = ListedFile{snapshot};
  f.objects[f.name(snapshot)] = "b";
  f.prune({f.item(f.name(higher))}, carry).wait(wait);
  KJ_REQUIRE(f.events.empty() && f.objects.size() == 6);
  f.database.number = 10;
  f.deleted = true;
  rejects([&] { f.prune({f.item(f.name(first))}, carry).wait(wait); });
  KJ_REQUIRE(f.events.empty());
}

void pageBound(kj::WaitScope& wait) {
  Fixture f;
  File cover{File::SNAPSHOT, 1, 1000, t2};
  f.objects[f.name(cover)] = "cover";
  CoverageState carry{ListedFile{cover}};
  std::vector<ListedObject> page;
  for (uint64_t i = 1; i <= 1000; ++i) {
    auto name = f.name({File::SMALL_LOG, i, i, t1});
    f.objects[name] = "log";
    page.push_back(f.item(name));
  }
  f.extraCandidate = true;
  rejects([&] { f.prune(page, carry).wait(wait); });
  KJ_REQUIRE(f.events.empty());
  f.extraCandidate = false;
  f.prune(std::move(page), carry).wait(wait);
  KJ_REQUIRE(f.events.size() == 3000 && f.objects.size() == 1);

  Fixture g;
  g.retention = week;
  g.date = 0;
  g.objects[g.name(cover)] = "cover";
  carry = {ListedFile{cover}};
  PruningProgress progress;
  g.progress = &progress;
  for (uint64_t i = 1; i <= 100; ++i)
    g.prune({g.item(g.name({File::SMALL_LOG, i, i, t1}))}, carry).wait(wait);
  KJ_REQUIRE(g.lookups == 1 && g.events.empty());
}

void interruptedSweep(kj::WaitScope& wait) {
  for (auto fault : {Fixture::HEAD, Fixture::LATEST, Fixture::DELETE_FILE}) {
    Fixture f;
    f.fault = fault;
    CoverageState carry{ListedFile{snapshot}};
    for (auto file : {snapshot, first, second}) f.objects[f.name(file)] = "x";
    storageError([&] { f.prune({f.item(f.name(first)), f.item(f.name(second))}, carry).wait(wait); });
    KJ_REQUIRE(f.objects.size() == 3 && f.events.size() == (fault == Fixture::HEAD ? 1 : 2));
  }
  for (auto fault : {Fixture::LIST, Fixture::DELETE_FACET}) {
    Fixture f;
    f.database.number = 3;
    f.fault = fault;
    f.objects[f.name(first)] = f.objects[f.name(second)] = "x";
    storageError([&] { removeFacet(f.context()).wait(wait); });
    KJ_REQUIRE(f.objects.size() == 2 && f.lists == 1);
  }
  // Execute the partner create, old DELETE and epoch change inside the
  // sweep, at the probe, confirmation, or dispatched DELETE boundary.
  std::array<int, 3> order{0, 1, 2};
  do {
    Fixture f;
    f.objects[f.name(first)] = "a";
    f.objects[f.name(snapshot)] = "b";
    auto interleave = [&](int operation) {
      if (operation == 0) f.objects[f.name(first)] = "a";
      if (operation == 1) f.objects.erase(f.name(first));
      if (operation == 2) f.current = false;
      KJ_REQUIRE(replay(f).through == 2);
    };
    f.afterProbe = [&] { interleave(order[0]); };
    f.afterLatest = [&] { interleave(order[1]); };
    f.onRemove = [&] { interleave(order[2]); };
    CoverageState carry{ListedFile{snapshot}};
    f.prune({f.item(f.name(first))}, carry).wait(wait);
    KJ_REQUIRE(f.events.size() == (order[2] == 2 ? 3 : 2));
    KJ_REQUIRE(replay(f).through == 2);
  } while (std::next_permutation(order.begin(), order.end()));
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
  versionChange(io.waitScope);
  facets(io.waitScope);
  facetOrders(io.waitScope);
  delayedCuts(io.waitScope);
  restoredLinks(io.waitScope);
  manyCuts(io.waitScope);
  blockedCovers(io.waitScope);
  pageBound(io.waitScope);
  interruptedSweep(io.waitScope);
  histories(io.waitScope);
}
