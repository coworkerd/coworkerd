#include "upload-pruning.h"
#include "object-store-test-support.h"

#include <kj/debug.h>

#include <algorithm>
#include <array>
#include <map>
#include <set>

namespace {
using namespace coworkerd;
using namespace coworkerd::data;

const Database db{{std::string(64, 'a'), std::string(64, 'b')}, 0};
constexpr Term t1{1}, t2{2}, t3{3};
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

struct Fixture final: UploadStore, UploadSource, ReadRules, FacetOpenStore {
  Fixture() { cleanup.recordOnly = false; }
  enum Fault { NONE, HEAD, LATEST, DELETE_FILE, LIST, DELETE_FACET, CYCLE } fault = NONE;
  std::optional<File> forced;
  bool offerSegments = false, omitProof = false;
  Retention offeredRange = Retention::EXPIRED;
  bool allOutside = false, extraCandidate = false, lateMark = false;
  PruningProgress* progress = nullptr;
  Database database = db;
  Term owner = t2;
  bool leased = true, current = true, cut = true, deleted = false;
  bool delayMarkApplication = false;
  bool paused = false, loseIntent = false, delayIntent = false, intentProbeFailed = false;
  std::set<std::string> intents;
  // One slot for this numbered database, separate from the opener.
  Term firstTerm = t1;
  std::optional<FacetIntentKey> localDecision;
  std::optional<FacetIntentKey>* decision = &localDecision;
  std::function<void()> beforeRequest;
  unsigned requestPages = 0;
  bool cycleRequests = false, groupedRequests = false;
  kj::Promise<void>* holdIntent = nullptr;
  bool marked = false, markLost = false, conflict = false, probeFailed = false;
  bool longer = false, lookupFailed = false;
  uint64_t retention = 0, modified = 1000000001, date = 1000001000, headDate = 1000001000;
  std::string etag = "v";
  std::map<std::string, uint64_t> times, dates;
  std::map<std::string, std::string> tags;
  unsigned lists = 0, lookups = 0, forbidden = 0;
  std::map<std::string, std::string> objects;
  std::vector<std::string> events;
  std::function<void()> afterLatest, afterProbe, onRemove, changed;
  kj::Promise<void>* holdMark = nullptr;
  kj::Promise<void>* holdLatest = nullptr;
  test::TransferStore* transfers = nullptr;

  PruningContext context() { return {database, owner, retention, *this, *this, *this, paused, deleted, progress}; }
  std::string name(File file) const { return key(FileKey{database, file}); }
  ListedObject item(std::string name) const {
    auto it = times.find(name);
    return {name, it == times.end() ? modified : it->second,
        tags.contains(name) ? tags.at(name) : etag, 1, dates.contains(name) ? dates.at(name) : date};
  }
  kj::Promise<void> prune(std::vector<ListedObject> page, CoverageState& carry) {
    return pruneUploads(context(), std::move(page), carry);
  }

  bool cutAnswered(const Database& d, Term t) const override { return cut && d == database && t == owner; }
  bool leaseValid(Term t) const override { return leased && t == owner; }
  kj::Promise<bool> latest(Term t) override {
    events.push_back("latest");
    if (t != owner) co_return false;
    if (fault == LATEST) failStorage("term unavailable");
    if (holdLatest) co_await kj::mv(*std::exchange(holdLatest, nullptr));
    if (afterLatest) afterLatest();
    co_return current;
  }
  void mutate(std::string action) {
    if (!leased) ++forbidden;
    KJ_REQUIRE(leased);
    events.push_back(std::move(action));
  }
  kj::Promise<ObjectListingPage> list(Database d, std::string token) override {
    KJ_REQUIRE(d == database);
    if (requestPages) events.push_back("directory");
    ++lists;
    ObjectListingPage page;
    if (fault == LIST) failStorage("listing unavailable");
    if (fault == CYCLE) {
      KJ_REQUIRE(lists < 5, "unbounded scan");
      page.nextToken = lists % 2 ? "A" : "B";
      co_return page;
    }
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
    if (transfers) co_return co_await transfers->headObject(key(file));
    if (!objects.contains(key(file))) co_return std::nullopt;
    auto result = item(key(file));
    result.lastModifiedUnixMs -= result.lastModifiedUnixMs % 1000;
    result.etag = "\"" + result.etag + "\"";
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

  FacetOwnership facetOwnership(const Database& d) override {
    KJ_REQUIRE(d == database && !cut);
    return {firstTerm, *decision};
  }
  kj::Promise<ObjectListingPage> listFacetIntents(Database d, std::string token) override {
    KJ_REQUIRE(d == database && d.number);
    ++requestPages;
    events.push_back("requests");
    ObjectListingPage page;
    if (groupedRequests) page.commonPrefixes.push_back(facetIntentPrefix(d));
    if (cycleRequests) {
      KJ_REQUIRE(requestPages < 5, "unbounded request scan");
      page.nextToken = requestPages % 2 ? "A" : "B";
    } else if (auto it = intents.upper_bound(token); it != intents.end()) {
      page.objects.push_back(item(*it));
      if (std::next(it) != intents.end()) page.nextToken = *it;
    }
    co_return page;
  }
  kj::Promise<CreateResult> markFacetIntent(FacetIntentKey intent) override {
    KJ_REQUIRE(paused && database.number && intent.database == database && intent.term == owner);
    if (beforeRequest) beforeRequest();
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
    // When application itself is held, the precondition observes the
    // object at release. A held reply instead follows a completed create.
    if (delayMarkApplication && holdMark) co_await kj::mv(*std::exchange(holdMark, nullptr));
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
    KJ_REQUIRE(page.size() <= 1000 && t == owner && carry.retentionMs == retention);
    std::vector<Covered> pairs;
    if (offerSegments) {
      for (auto& old : page) {
        Covered c{old.file, carry.replacements[1], false, offeredRange, Retention::EXPIRED};
        if (!omitProof) c.contributors.assign(carry.replacements.begin(), carry.replacements.end());
        pairs.push_back(std::move(c));
      }
      return pairs;
    }
    auto offer = [&](Covered pair) {
      pair.contributors.push_back(pair.replacement);
      pair.range = !pair.outsideChain &&
          (!pair.replacement.lastModifiedUnixMs || !pair.replacement.pageDateUnixMs)
          ? Retention::UNKNOWN : Retention::EXPIRED;
      pair.endpoint = pair.range;
      pairs.push_back(std::move(pair));
    };
    if (forced) {
      for (const auto& old : page) offer({old.file, ListedFile{*forced, modified, date}});
      return pairs;
    }
    if (!carry.replacements.empty()) {
      // The fixture offers every full cover of this single history in
      // arbitrary order, independently of the snapshot used for replay.
      for (const auto& old : page) {
        const ListedFile* best = nullptr;
        for (const auto& cover : carry.replacements) {
          if (old.file.kind != File::SMALL_LOG && cover.file.kind != File::SNAPSHOT) continue;
          if (cover.file.start > old.file.start || cover.file.end < old.file.end ||
              (old.file.kind == File::SNAPSHOT && old.file.end == cover.file.end)) continue;
          if (!best || cover.lastModifiedUnixMs < best->lastModifiedUnixMs) best = &cover;
        }
        if (best) offer({old.file, *best});
      }
      return pairs;
    }
    for (const auto& entry : page) {
      const auto& file = entry.file;
      if (file.kind == File::CUT && carry.ownCut &&
          (allOutside || std::find(carry.cutChain.begin(), carry.cutChain.end(), file) == carry.cutChain.end()))
        offer({file, *carry.ownCut, true});
      else if (carry.snapshot && carry.snapshot->file != file)
        offer({file, *carry.snapshot});
      else if (carry.merged && carry.merged->file != file)
        offer({file, *carry.merged});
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
  uint32_t chainPageSize(const Database&, uint64_t) override { KJ_UNREACHABLE; }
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
  auto unknown = databasePrefix(db) + "log2-unknown";
  // The same small log was prunable directly under the database. Its nested copy is opaque.
  const auto archived = databasePrefix(db) + "archive/" + fileName(first);
  objects[archived] = "archived";
  f.events.clear();
  f.prune({f.item(unknown), f.item(foreign), f.item(archived)}, carry).wait(wait);
  KJ_REQUIRE(f.events.empty() && objects.at(archived) == "archived");
}

void reportLifetime(kj::WaitScope& wait) {
  unsigned reports = 0;
  auto pass = [&](Fixture& f) {
    f.events.clear();
    f.cleanup.prune = [&](const FileKey& victim, const File* witness) {
      KJ_REQUIRE(victim.file == first);
      if (!witness) ++reports;
    };
    f.objects[f.name(first)] = "a";
    f.objects[f.name(merged)] = "ab";
    CoverageState carry{{}, ListedFile{merged}};
    f.prune({f.item(f.name(first))}, carry).wait(wait);
  };
  Fixture original;
  original.cleanup.recordOnly = true;
  original.current = false;
  pass(original);
  KJ_REQUIRE(!reports);
  original.current = true;
  pass(original);
  KJ_REQUIRE(reports == 1 && original.objects.contains(original.name(first)));

  auto lookups = original.lookups;
  pass(original);
  KJ_REQUIRE(reports == 1 && original.events.empty() && original.lookups == lookups);

  Fixture reopened;
  reopened.cleanup.recordOnly = true;
  pass(reopened);
  KJ_REQUIRE(reports == 2);
  pass(reopened);
  KJ_REQUIRE(reports == 2 && reopened.events.empty());
  reopened.cleanup.recordOnly = false;
  pass(reopened);
  KJ_REQUIRE(!reopened.objects.contains(reopened.name(first)));

  Fixture successor;
  successor.owner = t3;
  successor.cleanup.recordOnly = true;
  pass(successor);
  KJ_REQUIRE(reports == 3);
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
  KJ_REQUIRE(f.lookups == 5 && f.objects.size() == 1 && f.objects.contains(f.name(snapshot)));
}

void successiveCovers(kj::WaitScope& wait) {
  Fixture f;
  f.retention = week;
  const File newest{File::SNAPSHOT, 1, 3, t2};
  for (auto file : {first, merged, snapshot, newest}) f.objects[f.name(file)] = "data";
  f.times[f.name(merged)] = f.modified;
  f.times[f.name(snapshot)] = f.modified + 2000;
  f.times[f.name(newest)] = f.modified + 4000;
  auto scan = [&](File victim, bool expired, File witness) {
    f.events.clear();
    PruningProgress progress;
    f.progress = &progress;
    CoverageState carry{ListedFile{newest}};
    for (auto cover : {newest, snapshot, merged}) {
      auto name = f.name(cover);
      if (!f.objects.contains(name)) continue;
      auto item = f.item(name);
      carry.replacements.push_back({cover, item.lastModifiedUnixMs, item.pageDateUnixMs});
      progress.versions.emplace(name, item);
    }
    auto before = f.lookups;
    f.prune({f.item(f.name(victim))}, carry).wait(wait);
    KJ_REQUIRE(f.objects.contains(f.name(victim)) != expired && f.lookups == before + expired);
    if (expired) {
      const std::vector<std::string> expected{"probe " + fileName(witness), "latest", "delete " + fileName(victim)};
      KJ_REQUIRE(f.events == expected);
    } else {
      KJ_REQUIRE(f.events.empty());
    }
    // A delayed partner retry keeps exactly this small log listed.
    if (victim == first) f.objects[f.name(first)] = "data";
  };
  f.date = f.modified + week - 1;
  scan(first, false, merged);
  ++f.date;
  scan(first, true, merged);
  scan(merged, false, snapshot);
  f.date += 1999;
  scan(merged, false, snapshot);
  ++f.date;
  scan(merged, true, snapshot);
  scan(first, true, snapshot);
  f.date += 1999;
  scan(snapshot, false, newest);
  ++f.date;
  scan(snapshot, true, newest);
  scan(first, true, newest);
  scan(newest, false, newest);

  // The old merge is re-created after the scan. Its age is no longer
  // sufficient, but another eligible snapshot has already aged through.
  auto older = f.name(merged);
  auto earlier = f.name(snapshot);
  f.objects[older] = f.objects[earlier] = "data";
  CoverageState carry{ListedFile{newest}};
  PruningProgress progress;
  f.progress = &progress;
  for (auto cover : {merged, snapshot, newest}) {
    auto item = f.item(f.name(cover));
    carry.replacements.push_back({cover, item.lastModifiedUnixMs, item.pageDateUnixMs});
    progress.versions.emplace(item.key, item);
  }
  f.lookups = 0;
  f.times[older] = f.date;
  f.events.clear();
  f.prune({f.item(f.name(first))}, carry).wait(wait);
  const std::vector<std::string> expected{"probe " + fileName(merged), "probe " + fileName(snapshot),
      "latest", "delete " + fileName(first)};
  KJ_REQUIRE(f.lookups == 1 && f.events == expected && !f.objects.contains(f.name(first)));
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
    KJ_REQUIRE(!f.objects.contains(f.name(first)) && f.lookups == 1);
    f.lookups = 0;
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

void segmentedCoverage(kj::WaitScope& wait) {
  // A partner creates [64,65] after two independent merges. The fake
  // planner deliberately offers invalid and stale sets of witnesses too.
  enum Case { BOTH, NO_RETENTION, LEFT_SNAPSHOT, OVERLAP, GAP, LEFT_YOUNG, RIGHT_YOUNG,
    NO_CLOCK, LEFT_GONE, RIGHT_GONE, NEW_TIME, NEW_ETAG, SAME_SECOND, CROSSES_CUT,
    HIGHER_TERM, LOST_LEASE, LOST_TERM, MERGE_VICTIM, SNAPSHOT_VICTIM, KEPT_RANGE, UNKNOWN_RANGE, NO_PROOF, ZERO_CHANGED };
  for (auto c : {BOTH, NO_RETENTION, LEFT_SNAPSHOT, OVERLAP, GAP, LEFT_YOUNG, RIGHT_YOUNG,
        NO_CLOCK, LEFT_GONE, RIGHT_GONE, NEW_TIME, NEW_ETAG, SAME_SECOND, CROSSES_CUT,
        HIGHER_TERM, LOST_LEASE, LOST_TERM, MERGE_VICTIM, SNAPSHOT_VICTIM, KEPT_RANGE, UNKNOWN_RANGE, NO_PROOF, ZERO_CHANGED}) {
    Fixture f;
    PruningProgress progress;
    f.progress = &progress;
    f.retention = c == NO_RETENTION || c == ZERO_CHANGED ? 0 : week;
    const File victim = c == MERGE_VICTIM ? File{File::MERGED_LOG, 64, 65, t2} :
        c == SNAPSHOT_VICTIM ? File{File::SNAPSHOT, 1, 65, t2} : File{File::SMALL_LOG, 64, c == GAP ? 66u : 65u, t2};
    const File a{c == LEFT_SNAPSHOT || c == SNAPSHOT_VICTIM ? File::SNAPSHOT : File::MERGED_LOG,
        1, 64, t2};
    const File b{File::MERGED_LOG, c == GAP ? 66u : (c == OVERLAP || c == NO_PROOF) ? 64u : 65u, 128,
        c == CROSSES_CUT ? t1 : c == HIGHER_TERM ? t3 : t2};
    const auto left = f.name(a), right = f.name(b), old = f.name(victim);
    f.objects[left] = f.objects[right] = f.objects[old] = "data";
    f.times[left] = 1000000000;
    f.times[right] = 1000020000;
    f.dates[left] = f.times[left] + week + (c == RIGHT_YOUNG ? 50000 : 2000);
    f.dates[right] = f.times[right] + week + (c == SAME_SECOND ? 0 : 2000);
    if (c == LEFT_YOUNG) f.dates[left] = f.times[left] + week - 1;
    if (c == RIGHT_YOUNG) f.dates[right] = f.times[right] + week - 1;
    if (c == NO_CLOCK) f.dates[left] = 0;
    f.headDate = UINT64_MAX;
    f.tags[left] = "left";
    f.tags[right] = "right";
    CoverageState carry{};
    if (c == CROSSES_CUT) carry.cutChain.push_back({File::CUT, 65, 65, t2});
    for (const auto& file : {a, b}) {
      auto ref = f.item(f.name(file));
      carry.replacements.push_back({file, ref.lastModifiedUnixMs, ref.pageDateUnixMs});
      if (f.retention && ref.pageDateUnixMs) progress.versions.emplace(ref.key, ref);
    }
    if (!f.retention) f.prune({f.item(left), f.item(right)}, carry).wait(wait);
    f.offerSegments = true;
    if (c == KEPT_RANGE) f.offeredRange = Retention::KEPT;
    if (c == UNKNOWN_RANGE) f.offeredRange = Retention::UNKNOWN;
    f.omitProof = c == NO_PROOF;
    if (c == LEFT_GONE) f.objects.erase(left);
    if (c == RIGHT_GONE) f.objects.erase(right);
    if (c == NEW_TIME) f.times[right] += 3000;
    if (c == ZERO_CHANGED) f.tags[right] = "changed";
    if (c == NEW_ETAG) {
      f.tags[right] = "changed";
      f.longer = true;  // the exact listing sees only a similarly named key
    }
    if (c == SAME_SECOND) f.times[right] += 900;
    if (c == LOST_LEASE) f.afterLatest = [&] { f.leased = false; };
    if (c == LOST_TERM) f.current = false;
    auto run = [&] { f.prune({f.item(old)}, carry).wait(wait); };
    if (c == LOST_LEASE) rejects(run);
    else run();
    bool removed = c == BOTH || c == NO_RETENTION || c == LEFT_SNAPSHOT || c == OVERLAP;
    KJ_REQUIRE(f.objects.contains(old) != removed && !f.forbidden, static_cast<int>(c));
    if (removed || c == LOST_TERM || c == LOST_LEASE) {
      std::vector<std::string> expected{"probe " + fileName(a), "probe " + fileName(b), "latest"};
      if (removed) expected.push_back("delete " + fileName(victim));
      KJ_REQUIRE(f.events == expected, static_cast<int>(c));
    } else {
      KJ_REQUIRE(std::find(f.events.begin(), f.events.end(), "latest") == f.events.end());
    }
    if (c == KEPT_RANGE || c == NO_PROOF) { KJ_REQUIRE(f.events.empty()); }
    if (c == NEW_ETAG || c == SAME_SECOND || c == NEW_TIME) { KJ_REQUIRE(f.lookups == 1); }
  }
}

void zeroRetentionVersions(kj::WaitScope& wait) {
  for (auto change : {0, 1, 2}) {
    Fixture f;
    auto log = f.name(first), merge = f.name(merged), snap = f.name(snapshot);
    f.objects[log] = f.objects[merge] = f.objects[snap] = "a";
    f.times[snap] = f.modified + 1000;
    f.date = f.modified + 10000;
    // Independent page, with no caller-supplied version map. The older
    // merge witnesses the small log. A previously authorized delete of
    // that merge can land after LIST, followed by a delayed create.
    auto page = std::vector{f.item(log), f.item(merge), f.item(snap)};
    CoverageState carry{};
    carry.replacements.push_back({merged, f.modified, f.date});
    carry.replacements.push_back({snapshot, f.times[snap], f.date});
    if (change) {
      f.objects.erase(merge);
      f.objects.emplace(merge, "a");
      if (change == 1) f.times[merge] = f.modified + 2000;
      else f.tags[merge] = "new";
    }
    f.prune(std::move(page), carry).wait(wait);
    KJ_REQUIRE(f.objects.contains(log) == (change != 0) && f.objects.contains(snap));
    KJ_REQUIRE(!f.events.empty() && f.events.front() == "probe " + fileName(merged));
    KJ_REQUIRE(!f.lookups);
  }
}

void wideLog(kj::WaitScope& wait) {
  // Use one record per query to force two levels of subdivision. Every
  // replay sees the original capture, even when the store has changed.
  enum Case { ALL, REPORT, REPORT_GAP, PREFLIGHT, TOO_MANY, GAP, FIRST_GONE, LAST_GONE, NEW_VERSION,
    YOUNG, LOST_TERM, LOST_LEASE, LOST_CUT, BROKEN_CHAIN };
  for (auto c : {ALL, REPORT, REPORT_GAP, PREFLIGHT, TOO_MANY, GAP, FIRST_GONE, LAST_GONE, NEW_VERSION,
        YOUNG, LOST_TERM, LOST_LEASE, LOST_CUT, BROKEN_CHAIN}) {
    Fixture f;
    PruningProgress progress;
    CoverageState boundaries;
    if (c == BROKEN_CHAIN) boundaries.cutChain.push_back(merged);
    if (c != PREFLIGHT && c != TOO_MANY) f.progress = &progress;
    f.retention = week;
    const File old{File::SMALL_LOG, 45, 48, t1};
    f.objects[f.name(old)] = "original";
    std::vector<uint64_t> witnesses;
    unsigned reported = 0;
    if (c == REPORT || c == REPORT_GAP) {
      f.cleanup.recordOnly = true;
      f.cleanup.prune = [&](const FileKey& victim, const File* cover) {
        KJ_REQUIRE(victim.file == old && !reported);
        if (cover) witnesses.push_back(cover->end);
        else ++reported;
      };
    }
    std::vector<ListedFile> capture;
    std::vector<std::string> expected;
    for (uint64_t i = old.start; i <= old.end; ++i) {
      if ((c == GAP && i == 46) || (c == REPORT_GAP && i == 48)) continue;
      File cover{File::MERGED_LOG, i, i, t2};
      auto name = f.name(cover);
      f.objects[name] = "replacement";
      f.dates[name] = f.modified + week + 2000;
      if (c == YOUNG && i == 46) f.dates[name] = f.modified + week - 1;
      capture.push_back({cover, f.modified, f.dates[name]});
      progress.versions.emplace(name, f.item(name));
      expected.push_back("probe " + fileName(cover));
      if ((c == FIRST_GONE && i == 45) || (c == LAST_GONE && i == 48)) f.objects.erase(name);
      if (c == NEW_VERSION && i == 47) f.times[name] = f.modified + 1000;
    }
    if (c == LOST_TERM) f.current = false;
    if (c == LOST_LEASE) f.afterLatest = [&] { f.leased = false; };
    if (c == LOST_CUT) f.afterLatest = [&] { f.cut = false; };
    unsigned passes = 0;
    auto replay = [&](CoverageState& state, std::span<const ListedFile> page) {
      KJ_REQUIRE(page.size() == 1 && !state.cursor && state.retentionMs == f.retention);
      state.replacements = ReplacementFiles::forPage(page);
      auto& selected = state.replacements;
      KJ_REQUIRE(++passes <= 7 && !selected.forAllFiles());
      for (const auto& cover : capture) selected.push_back(cover);
      return kj::Promise<bool>(selected.size() <= 1 && c != TOO_MANY);
    };
    auto run = [&] { pruneWideLog(f.context(), {old}, boundaries, replay).wait(wait); };
    if (c == LOST_LEASE || c == LOST_CUT) rejects(run);
    else if (c == TOO_MANY) {
      auto error = kj::runCatchingExceptions(run);
      auto& failure = KJ_REQUIRE_NONNULL(error);
      KJ_REQUIRE(isStorageFailure(failure) && failure.getType() == kj::Exception::Type::OVERLOADED);
    } else run();
    KJ_REQUIRE(f.objects.contains(f.name(old)) == (c != ALL) && !f.forbidden, static_cast<int>(c));
    if (c == REPORT || c == REPORT_GAP) {
      // With 48 missing, [47,48] fits in a single query but has no
      // complete proof. Only the first half supplies witnesses.
      const std::vector<uint64_t> full{45, 46, 47, 48}, partial{45, 46};
      KJ_REQUIRE(witnesses == (c == REPORT ? full : partial) && reported == (c == REPORT ? 1u : 0u));
    }
    if (c == ALL || c == REPORT || c == LOST_TERM || c == LOST_LEASE || c == LOST_CUT) {
      expected.push_back("latest");
      if (c == ALL) expected.push_back("delete " + fileName(old));
      KJ_REQUIRE(f.events == expected && passes == 7);
      if (c == REPORT) {
        run();
        KJ_REQUIRE(f.events == expected && passes == 7 && reported == 1);
      }
    } else if (c == PREFLIGHT || c == TOO_MANY) {
      KJ_REQUIRE(f.events.empty() && !f.lookups && passes == (c == PREFLIGHT ? 7u : 3u));
    } else {
      KJ_REQUIRE(std::find(f.events.begin(), f.events.end(), "latest") == f.events.end());
    }
  }
}

void reducedEvidence(kj::WaitScope& wait) {
  Fixture f;
  f.retention = week;
  const File cover{File::SNAPSHOT, 1, 1, t2};
  f.objects[f.name(first)] = f.objects[f.name(cover)] = "data";
  f.date = f.modified + week + 10000;
  for (bool change : {true, false}) {
    PruningProgress progress;
    f.progress = &progress;
    progress.versions.emplace(f.name(cover), f.item(f.name(cover)));
    const ListedFile victim{first};
    const std::span page(&victim, 1);
    CoverageState state;
    state.retentionMs = week;
    state.replacements = ReplacementFiles::forPage(page);
    do {
      state.replacements.push_back({cover, f.modified, f.date});
      for (uint64_t i = 2; i <= MAX_PLANNING_RECORDS + 1; ++i)
        state.replacements.push_back({{File::SNAPSHOT, 1, i, t2}, f.date, f.date});
    } while (state.repeat(page, t2));
    KJ_REQUIRE(state.collectionPeak() > MAX_PLANNING_RECORDS && state.replacements.size() == 2);
    // Still old enough, but alternative identities were discarded
    // under different evidence. Wait for the next complete capture.
    if (change) f.modified += 3000;
    f.prune({f.item(f.name(first))}, state).wait(wait);
    KJ_REQUIRE(f.objects.contains(f.name(first)) == change && f.lookups == 1);
    if (change) { KJ_REQUIRE(f.events.size() == 1 && !progress.versions.at(f.name(cover))); }
  }
}

void refusedCompletion(kj::WaitScope& wait) {
  Fixture f;
  test::TransferStore store;
  f.transfers = &store;
  f.retention = week;
  f.objects[f.name(first)] = "a";
  const auto name = f.name(merged);
  auto winner = store.beginMultipart(name).wait(wait);
  auto loser = store.beginMultipart(name).wait(wait);
  auto one = store.uploadPart(name, winner, 1, "covered").wait(wait);
  auto two = store.uploadPart(name, loser, 1, "later").wait(wait);
  store.completeMultipart(name, winner, {one}).wait(wait);
  auto created = store.nowUnixMs;
  store.nowUnixMs += week + 2000;
  auto original = store.headObject(name).wait(wait).value();
  PruningProgress progress;
  progress.versions.emplace(name, original);
  f.progress = &progress;
  CoverageState carry{{}, ListedFile{merged, created, store.nowUnixMs}};
  // Freeze between the last probe of the cover and the victim DELETE.
  auto gate = kj::newPromiseAndFulfiller<void>();
  f.holdLatest = &gate.promise;
  auto sweep = f.prune({f.item(f.name(first))}, carry).eagerlyEvaluate(nullptr);
  const std::vector<std::string> expected{"probe " + fileName(merged), "latest"};
  KJ_REQUIRE(!sweep.poll(wait) && f.events == expected && !f.holdLatest);
  auto failure = kj::runCatchingExceptions([&] { store.completeMultipart(name, loser, {two}).wait(wait); });
  KJ_REQUIRE(isWriteConflict(KJ_REQUIRE_NONNULL(failure)));
  auto after = store.headObject(name).wait(wait).value();
  KJ_REQUIRE(after.lastModifiedUnixMs == created && after.etag == original.etag);
  KJ_REQUIRE(store.getRange(name, 0, original.size, original.etag).wait(wait).bytes == "covered");
  KJ_REQUIRE(f.objects.contains(f.name(first)));
  gate.fulfiller->fulfill();
  sweep.wait(wait);
  KJ_REQUIRE(f.events.size() == 3 && !f.objects.contains(f.name(first)));
}

void freshPublication(kj::WaitScope& wait) {
  enum Clock { KNOWN, ABSENT, NO_DATE, BACKWARDS };
  for (auto clock : {KNOWN, ABSENT, NO_DATE, BACKWARDS}) {
    Fixture f;
    PruningProgress progress;
    f.progress = &progress;
    for (auto file : {first, second, merged}) f.objects[f.name(file)] = "x";
    CoverageState carry{{}, ListedFile{merged}};
    if (clock != ABSENT) {
      auto ref = f.item(f.name(merged));
      if (clock == NO_DATE) ref.pageDateUnixMs = 0;
      if (clock == BACKWARDS) ref.pageDateUnixMs = ref.lastModifiedUnixMs - 1;
      progress.versions.emplace(ref.key, ref);
    }
    f.prune({f.item(f.name(first)), f.item(f.name(second))}, carry).wait(wait);
    KJ_REQUIRE(f.lookups == (clock != KNOWN) && f.objects.size() == 1 && f.objects.contains(f.name(merged)));
  }
  Fixture f;
  f.date = 0;
  PruningProgress progress;
  f.progress = &progress;
  CoverageState carry{{}, ListedFile{merged}};
  for (auto file : {first, second, merged}) f.objects[f.name(file)] = "x";
  for (auto file : {first, second}) f.prune({f.item(f.name(file))}, carry).wait(wait);
  KJ_REQUIRE(f.objects.size() == 3 && f.lookups == 1 && f.events.empty());
}

void sameSecond(kj::WaitScope& wait) {
  Fixture f;
  f.retention = week;
  f.modified = 1000000000;
  f.date = f.modified + week;
  for (auto file : {snapshot, first, second}) f.objects[f.name(file)] = "data";
  PruningProgress progress;
  f.progress = &progress;
  CoverageState carry{ListedFile{snapshot, f.modified, f.date}};
  auto listed = f.item(f.name(snapshot));
  progress.versions.emplace(listed.key, listed);
  // No intervening LIST. Neither the validator nor HEAD's time changes.
  f.modified += 900;
  f.prune({f.item(f.name(first)), f.item(f.name(second))}, carry).wait(wait);
  KJ_REQUIRE(f.lookups == 1 && f.objects.size() == 3 && f.events.size() == 1);
  progress = {};
  f.date += 899;
  f.prune({f.item(f.name(first))}, carry).wait(wait);
  KJ_REQUIRE(f.objects.size() == 3 && f.lookups == 2);
  progress = {};
  ++f.date;
  f.prune({f.item(f.name(first))}, carry).wait(wait);
  KJ_REQUIRE(!f.objects.contains(f.name(first)) && f.lookups == 4);
  progress = {};
  f.date += 99;
  progress.versions.emplace(listed.key, f.item(listed.key));
  f.prune({f.item(f.name(second))}, carry).wait(wait);
  KJ_REQUIRE(!f.objects.contains(f.name(second)) && f.lookups == 4);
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
    auto parsed = parseKey(name);
    auto entry = parsed ? std::get_if<FileKey>(&*parsed) : nullptr;
    if (!entry || entry->database != f.database) continue;
    auto file = &entry->file;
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
    if (compacted) {
      f.objects[f.name(image)] = "a";
      f.objects.erase(f.name(cut));
    }
    // Neither the existing cut nor its covering snapshot permits
    // removal before a permanent mark for this exact number.
    auto before = f.objects;
    f.events.clear();
    removeMarkedFacetIntent(f.context(), old).wait(wait);
    KJ_REQUIRE(f.events.size() == 1 && f.events.front() == "confirm");
    KJ_REQUIRE(!f.marked && f.objects == before && f.intents.contains(key(old)) &&
        f.intents.contains(key(own)) && replay(f).through == 1);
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

// Exercise the real gate with a controlled cut sender and service.
// Admission and the frozen cut name are separate from marker cleanup.
struct Opening {
  Fixture& f;
  std::optional<File> sent;
  kj::Promise<void>* holdCut = nullptr;
  unsigned sends = 0, serves = 0, writes = 0;
  kj::Promise<bool> open(bool loseCut = false) {
    f.paused = true;
    if (!sent) {
      auto decision = co_await resolveFacetBeforeCut(f, f.database, f.owner);
      if (decision == FacetOpening::DELETED) {
        f.deleted = true;
        co_return false;
      }
      auto history = replay(f);
      auto start = history.through + 1;
      sent = File{File::CUT, start, start, f.owner};
      for (const auto& prior : history.chain) {
        if (prior.start < start) {
          sent->previousCut = prior.term;
          break;
        }
      }
    }
    ++sends;
    if (holdCut) co_await kj::mv(*std::exchange(holdCut, nullptr));
    f.objects.emplace(f.name(*sent), "");
    KJ_REQUIRE(f.leaseValid(sent->term));
    if (loseCut) failStorage("lost cut reply");
    f.cut = true;
    f.paused = false;
    ++serves;
    co_return true;
  }
  void write(std::function<void()> beforeUpload = {}) {
    KJ_REQUIRE(f.cut && !f.paused && !f.deleted && serves);
    ++writes;
    if (beforeUpload) beforeUpload();
    f.objects[f.name({File::SMALL_LOG, 1, 1, f.owner})] = "a";
  }
};

// Hold T1's PUT after its latest-term check, before the mark is visible.
// T2 must still see the request and seal the number before admission.
void outstandingMark(kj::WaitScope& wait) {
  Fixture f;
  f.database.number = 5;
  f.owner = t1;
  f.objects[f.name(first)] = "a";
  f.delayMarkApplication = true;
  auto delayed = kj::newPromiseAndFulfiller<void>();
  f.holdMark = &delayed.promise;
  auto firstOwner = removeFacet(f.context()).eagerlyEvaluate(nullptr);
  const std::vector<std::string> ordered{"request", "latest", "mark"};
  KJ_REQUIRE(!firstOwner.poll(wait) && f.events == ordered && !f.marked && !f.deleted && !f.lists);

  f.owner = t2;
  f.cut = f.paused = false;
  auto old = FacetIntentKey{f.database, t1};
  KJ_REQUIRE(f.intents.contains(key(old)) && !f.marked);
  // T2's pre-cut scan found the request. A proposed cut cannot
  // authorize cleanup and the ordinary sweep cannot touch the data.
  const File proposed{File::CUT, 1, 1, t2};
  auto before = f.objects;
  CoverageState carry{ListedFile{snapshot}};
  auto sweep = [&] { f.prune({f.item(f.name(first))}, carry).wait(wait); };
  removeMarkedFacetIntent(f.context(), old).wait(wait);
  rejects(sweep);
  auto probing = ordered;
  probing.push_back("confirm");
  KJ_REQUIRE(f.events == probing && f.intents.contains(key(old)) && f.objects == before);
  auto own = kj::newPromiseAndFulfiller<void>();
  f.holdMark = &own.promise;
  Opening opening{f};
  auto successor = opening.open().eagerlyEvaluate(nullptr);
  const std::vector<std::string> sealing{"request", "latest", "mark", "confirm", "requests", "confirm",
      "directory", "request", "latest", "mark"};
  KJ_REQUIRE(!successor.poll(wait) && f.paused && !f.marked && f.events == sealing &&
      f.intents.contains(key(FacetIntentKey{f.database, t2})));
  rejects([&] { opening.write(); });
  rejects(sweep);
  KJ_REQUIRE(!f.cut && !f.deleted && f.objects == before && !f.objects.contains(f.name(proposed)));
  own.fulfiller->fulfill();
  KJ_REQUIRE(!successor.wait(wait) && f.deleted && f.marked && f.objects == before);
  rejects([&] { opening.write(); });
  removeMarkedFacetIntent(f.context(), old).wait(wait);
  KJ_REQUIRE(!f.intents.contains(key(old)) && !f.cut);
  removeFacet(f.context()).wait(wait);
  KJ_REQUIRE(f.objects.empty());
  auto count = f.events.size();
  delayed.fulfiller->fulfill();
  rejects([&] { firstOwner.wait(wait); });
  KJ_REQUIRE(f.events.size() == count + 1 && f.events.back() == "confirm" &&
      f.marked && f.deleted && !f.forbidden);
  auto lists = f.lists;
  KJ_REQUIRE(!opening.open().wait(wait) && f.lists == lists);
  KJ_REQUIRE(!opening.sent && !opening.sends && !opening.serves && !opening.writes);
}

void lateRequest(kj::WaitScope& wait) {
  for (bool compacted : {false, true}) {
    Fixture f;
    f.database.number = 8;
    f.owner = t1;
    auto gate = kj::newPromiseAndFulfiller<void>();
    f.holdIntent = &gate.promise;
    auto old = removeFacet(f.context()).eagerlyEvaluate(nullptr);
    KJ_REQUIRE(!old.poll(wait) && f.intents.empty());
    f.owner = t2;
    f.cut = false;
    Opening opening{f};
    storageError([&] { opening.open(true).wait(wait); });
    KJ_REQUIRE(opening.sent.has_value() && opening.sends == 1 && !opening.serves && !f.marked);
    auto chosen = *opening.sent;
    gate.fulfiller->fulfill();
    rejects([&] { old.wait(wait); });
    KJ_REQUIRE(f.intents.contains(key(FacetIntentKey{f.database, t1})) && !f.marked);
    KJ_REQUIRE(opening.open().wait(wait) && opening.sent == chosen && opening.sends == 2 &&
        f.requestPages == 1 && opening.serves == 1);
    opening.write();
    auto boundary = chosen;
    if (compacted) {
      boundary = File{File::SNAPSHOT, 1, 1, t2};
      f.objects[f.name(boundary)] = "a";
      f.objects.erase(f.name(chosen));
    }
    // A subsequent opener also sees the late request. Only the
    // already-stored cut or its covering snapshot can exclude it.
    f.owner = t3;
    f.cut = false;
    f.paused = true;
    KJ_REQUIRE(resolveFacetBeforeCut(f, f.database, t3).wait(wait) == FacetOpening::MAY_CHOOSE_CUT);
    f.paused = false;
    auto before = f.objects;
    removeMarkedFacetIntent(f.context(), {f.database, t1}).wait(wait);
    KJ_REQUIRE(f.intents.contains(key(FacetIntentKey{f.database, t1})) &&
        f.objects == before && replay(f).through == 1 &&
        opening.writes == 1 && !f.marked);
  }
}

void markedRequestCleanup(kj::WaitScope& wait) {
  Fixture f;
  f.database.number = 5;
  f.cut = false;
  f.marked = f.paused = f.deleted = true;
  const FacetIntentKey previous{f.database, t1}, own{f.database, t2}, higher{f.database, t3};
  const FacetIntentKey neighbor{{db.object, 6}, t1};
  const auto registry = key(FacetKey{f.database, false});
  f.objects[registry] = "registered";
  f.intents = {key(previous), key(own), key(higher), key(neighbor)};
  auto remove = [&](const FacetIntentKey& request) { removeMarkedFacetIntent(f.context(), request).wait(wait); };
  f.database.number = 0;
  rejects([&] { remove({f.database, t1}); });
  f.database = previous.database;
  rejects([&] { remove(neighbor); });
  rejects([&] { remove(higher); });
  f.leased = false;
  rejects([&] { remove(own); });
  KJ_REQUIRE(f.events.empty());
  f.leased = true;
  f.probeFailed = true;
  storageError([&] { remove(previous); });
  f.probeFailed = false;
  f.current = false;
  rejects([&] { remove(own); });
  f.current = true;
  f.afterLatest = [&] { f.leased = false; };
  rejects([&] { remove(previous); });
  KJ_REQUIRE(!f.forbidden && f.intents.size() == 4);
  f.leased = true;
  f.afterLatest = {};
  f.events.clear();
  remove(previous);
  KJ_REQUIRE(f.intents.size() == 3 && !f.intents.contains(key(previous)));
  remove(own);
  f.intents.insert(key(previous));  // another delayed create
  remove(previous);
  const std::vector<std::string> expected{"confirm", "latest", "remove request",
      "confirm", "latest", "remove request", "confirm", "latest", "remove request"};
  KJ_REQUIRE(f.events == expected && f.marked && f.objects.at(registry) == "registered" &&
      f.intents.size() == 2 && f.intents.contains(key(higher)) && f.intents.contains(key(neighbor)));
}

void delayedCutAfterDeletionChoice(kj::WaitScope& wait) {
  enum Retry { LOST, FAILED_PROBE, CANCELLED, PARTNER_CHANGE, REACQUIRE };
  for (auto retry : {LOST, FAILED_PROBE, CANCELLED, PARTNER_CHANGE, REACQUIRE}) {
    Fixture f;
    f.owner = t1;
    f.database.number = 5;
    auto request = kj::newPromiseAndFulfiller<void>();
    f.holdIntent = &request.promise;
    auto t1Delete = removeFacet(f.context()).eagerlyEvaluate(nullptr);
    KJ_REQUIRE(!t1Delete.poll(wait) && f.intents.empty());
    f.owner = t2;
    f.cut = false;
    Opening secondOwner{f};
    auto cut = kj::newPromiseAndFulfiller<void>();
    secondOwner.holdCut = &cut.promise;
    auto t2Open = secondOwner.open().eagerlyEvaluate(nullptr);
    KJ_REQUIRE(!t2Open.poll(wait) && secondOwner.sends == 1 && f.objects.empty());
    request.fulfiller->fulfill();
    rejects([&] { t1Delete.wait(wait); });
    KJ_REQUIRE(f.intents.contains(key(FacetIntentKey{f.database, t1})) && !f.marked);

    f.firstTerm = f.owner = t3;
    std::optional<FacetIntentKey> decision;
    f.decision = &decision;
    const FacetIntentKey chosen{f.database, t3};
    f.beforeRequest = [&] { KJ_REQUIRE(decision == chosen); };
    Opening thirdOwner{f};
    const auto late = key(chosen);
    auto deliverCut = [&] {
      cut.fulfiller->fulfill();
      rejects([&] { t2Open.wait(wait); });
      KJ_REQUIRE(f.objects.contains(f.name(*secondOwner.sent)) && !secondOwner.serves);
    };
    if (retry == REACQUIRE) {
      auto held = kj::newPromiseAndFulfiller<void>();
      f.holdIntent = &held.promise;
      auto pending = thirdOwner.open().eagerlyEvaluate(nullptr);
      KJ_REQUIRE(!pending.poll(wait) && decision == chosen && !f.intents.contains(late));
      deliverCut();
      // A loses the shard. B sees only T1's request, excluded by T2.
      f.leased = f.current = false;
      Fixture b;
      constexpr Term t4{4}, t5{5};
      b.firstTerm = b.owner = t4;
      b.database = f.database;
      b.cut = false;
      b.objects = f.objects;
      b.intents = f.intents;
      Opening fourthOwner{b};
      KJ_REQUIRE(fourthOwner.open().wait(wait) && fourthOwner.sends == 1 && b.cut && !b.marked);
      fourthOwner.write([&] {
        // T3's request arrives after confirmation but before B uploads.
        held.fulfiller->fulfill();
        rejects([&] { pending.wait(wait); });
        KJ_REQUIRE(f.intents.contains(late) && !f.marked && !thirdOwner.sent && !f.forbidden);
        b.intents = f.intents;
      });
      b.leased = b.current = false;
      KJ_REQUIRE(fourthOwner.writes == 1 && replay(b).through == 1);
      // Reuse A's exact process and stale slot, even though B held the
      // shard in between. T4's cut now excludes both requests.
      f.objects = b.objects;
      f.firstTerm = f.owner = t5;
      f.leased = f.current = true;
      f.beforeRequest = {};
      f.events.clear();
      KJ_REQUIRE(decision == chosen && f.intents == b.intents);
      Opening reacquired{f};
      const File expected{File::CUT, 2, 2, t5, t4};
      KJ_REQUIRE(reacquired.open().wait(wait) && reacquired.sent == expected &&
          reacquired.serves == 1 && !decision && !f.marked && !f.deleted);
      KJ_REQUIRE(!f.events.empty() && f.events.front() == "requests" && f.intents == b.intents &&
          f.objects.at(f.name({File::SMALL_LOG, 1, 1, t4})) == "a" && replay(f).through == 1);
      continue;
    }
    if (retry == CANCELLED) {
      auto held = kj::newPromiseAndFulfiller<void>();
      f.holdIntent = &held.promise;
      auto starting = thirdOwner.open().eagerlyEvaluate(nullptr);
      KJ_REQUIRE(!starting.poll(wait) && !f.holdIntent);
    } else {
      f.delayIntent = f.loseIntent = true;
      f.intentProbeFailed = retry == FAILED_PROBE;
      storageError([&] { thirdOwner.open().wait(wait); }, true);
      KJ_REQUIRE(f.events.back() == "confirm request");
    }
    KJ_REQUIRE(!thirdOwner.sent && !f.intents.contains(late) && !f.marked);
    deliverCut();

    // Evict the opener and adapter. The holder still knows it chose
    // deletion before dispatch, although the bucket shows only T1's
    // request and the T2 cut that now excludes it.
    Fixture next;
    next.database = f.database;
    // Use the same term distance as REACQUIRE. Here the holder kept
    // the shard through both changes of partners.
    next.owner = retry == PARTNER_CHANGE ? Term{5} : t3;
    next.cut = false;
    next.firstTerm = t3;
    next.decision = &decision;
    next.intents = f.intents;
    next.objects = f.objects;
    Opening resumed{next};
    KJ_REQUIRE(!resumed.open().wait(wait) && !resumed.sent && !resumed.sends &&
        !resumed.serves && next.marked && next.intents.contains(key(FacetIntentKey{next.database, next.owner})));
    rejects([&] { resumed.write(); });
    // The original T3 PUT can still land after a partner change.
    KJ_REQUIRE(next.intents.insert(late).second == (retry == PARTNER_CHANGE));
    next.owner = next.owner + 1;
    next.firstTerm = next.owner;
    next.decision = &next.localDecision;
    Opening fourthOwner{next};
    KJ_REQUIRE(!fourthOwner.open().wait(wait) && !fourthOwner.sent && !fourthOwner.writes);
  }
}

void ownershipEvidence(kj::WaitScope& wait) {
  Fixture f;
  f.database.number = 5;
  f.cut = false;
  Opening opening{f};
  for (auto invalid : {Term{0}, Term{0}, t3}) {
    f.firstTerm = invalid;
    rejects([&] { opening.open().wait(wait); });
  }
  f.firstTerm = f.owner;
  f.localDecision = FacetIntentKey{f.database, t3};
  rejects([&] { opening.open().wait(wait); });
  f.localDecision = FacetIntentKey{{db.object, 6}, t1};
  rejects([&] { opening.open().wait(wait); });
  KJ_REQUIRE(f.events.empty() && !opening.sent);
  // Discard the old decision, not the old request. If there is no
  // excluding boundary we must make a fresh decision in this term.
  f.localDecision = FacetIntentKey{f.database, t1};
  f.intents.insert(key(*f.localDecision));
  const FacetIntentKey own{f.database, t2};
  KJ_REQUIRE(!opening.open().wait(wait) && !opening.sent && f.requestPages == 1 &&
      f.localDecision == own && f.intents.contains(key(own)) && f.marked);
}

void unknownRequests(kj::WaitScope& wait) {
  for (bool pending : {true, false}) {
    Fixture f;
    f.database.number = 5;
    f.cut = false;
    const auto prefix = facetIntentPrefix(f.database);
    f.intents = {prefix + "-old", prefix + "future"};
    if (pending) f.intents.insert(key(FacetIntentKey{f.database, t1}));
    Opening opening{f};
    KJ_REQUIRE(opening.open().wait(wait) == !pending && f.marked == pending &&
        f.intents.contains(prefix + "-old") && f.intents.contains(prefix + "future") &&
        f.requestPages == (pending ? 3 : 2));
    KJ_REQUIRE(opening.sends == !pending && f.intents.contains(key(FacetIntentKey{f.database, t2})) == pending);
  }
  Fixture wrong;
  wrong.database.number = 5;
  wrong.cut = false;
  wrong.intents.insert(facetIntentPrefix({db.object, 6}) + "future");
  Opening opening{wrong};
  storageError([&] { opening.open().wait(wait); });
  KJ_REQUIRE(!opening.sent && !wrong.marked);
}

void openingEvidence(kj::WaitScope& wait) {
  enum Case { PENDING, REQUEST_CYCLE, DIRECTORY_CYCLE, GROUPED, FOREIGN, FUTURE,
      LOOKUP_ERROR, LIST_ERROR, LOST_TERM, LOST_LEASE, LATE_LEASE, LOST_MARK, LIVE, MARKED };
  for (auto c : {PENDING, REQUEST_CYCLE, DIRECTORY_CYCLE, GROUPED, FOREIGN, FUTURE,
           LOOKUP_ERROR, LIST_ERROR, LOST_TERM, LOST_LEASE, LATE_LEASE, LOST_MARK, LIVE, MARKED}) {
    Fixture f;
    f.firstTerm = f.owner = 4;
    f.database.number = 3;
    f.cut = false;
    const File line{File::CUT, 1, 1, t2};
    f.objects[f.name(line)] = {};
    f.objects[f.name({File::SMALL_LOG, 1, 1, t2})] = "a";
    f.intents.insert(key(FacetIntentKey{f.database, t1}));
    f.intents.insert(key(FacetIntentKey{f.database, t2}));
    if (c == REQUEST_CYCLE) f.cycleRequests = true;
    if (c == DIRECTORY_CYCLE) f.fault = Fixture::CYCLE;
    if (c == GROUPED) f.groupedRequests = true;
    if (c == FOREIGN) f.intents.insert(key(FacetIntentKey{{db.object, 4}, t1}));
    if (c == FUTURE) f.intents.insert(key(FacetIntentKey{f.database, 5}));
    if (c == LOOKUP_ERROR) f.probeFailed = true;
    if (c == LIST_ERROR) f.fault = Fixture::LIST;
    if (c == LOST_TERM || c == LATE_LEASE || c == LIVE) {
      f.intents.clear();
      f.objects.clear();
    }
    if (c == LOST_TERM) f.current = false;
    if (c == LOST_LEASE || c == LATE_LEASE) f.afterLatest = [&] { f.leased = false; };
    if (c == LOST_MARK) f.markLost = f.lateMark = true;
    if (c == MARKED) f.marked = true;
    Opening opening{f};
    auto run = [&] { return opening.open().wait(wait); };
    if (c == PENDING || c == MARKED) {
      KJ_REQUIRE(!run() && f.marked && f.requestPages == 2);
      KJ_REQUIRE(f.lists == (c == MARKED ? 0 : 2));
    } else if (c == LIVE) {
      KJ_REQUIRE(run() && !f.marked && opening.sends == 1);
      continue;
    } else if (c == LOST_MARK) {
      storageError(run, true);
    } else {
      rejects(run);
    }
    if (c == REQUEST_CYCLE) { KJ_REQUIRE(f.requestPages == 3 && !f.lists); }
    if (c == DIRECTORY_CYCLE) { KJ_REQUIRE(f.lists == 3); }
    KJ_REQUIRE(!f.cut && !opening.sent && !opening.sends && !opening.serves && !f.forbidden);
    rejects([&] { opening.write(); });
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
    PruningProgress progress;
    f.progress = &progress;
    std::vector<std::vector<ListedObject>> pages;
    std::string token;
    do {
      auto page = f.list(db, token).wait(wait);
      if (delayed && token.empty()) {
        KJ_REQUIRE(page.objects.front().key == f.name(predecessor));
        objects[f.name(outside)] = {};
        KJ_REQUIRE(replay(f).through == 1);
      }
      for (const auto& item : page.objects) if (item.key == f.name(own)) progress.ownerCut = item;
      pages.push_back(std::move(page.objects));
      token = std::move(page.nextToken);
    } while (!token.empty());
    for (auto& page : pages) {
      f.prune(std::move(page), carry).wait(wait);
      KJ_REQUIRE(replay(f).through == (delayed ? 1 : 0));
    }
    f.progress = nullptr;
    const std::vector<std::string> events{"probe " + fileName(own), "latest", "delete " + fileName(outside)};
    KJ_REQUIRE(f.events == events && !f.lookups && replay(f).chain == expected);
    KJ_REQUIRE(!objects.contains(f.name(outside)) && objects.contains(f.name(own)) && objects.contains(f.name(predecessor)));

    objects[f.name(outside)] = {};
    const std::vector<ListedObject> both{f.item(f.name(outside)), f.item(f.name(own))};
    objects.erase(f.name(own));
    f.prune(both, carry).wait(wait);
    KJ_REQUIRE(objects.contains(f.name(outside)));
    objects[f.name(own)] = {};
    f.current = false;
    f.prune(both, carry).wait(wait);
    KJ_REQUIRE(objects.contains(f.name(outside)));
    f.current = true;
    auto conflicting = own;
    ++conflicting.start;
    ++conflicting.end;
    objects[f.name(conflicting)] = {};
    f.prune({f.item(f.name(conflicting))}, carry).wait(wait);
    KJ_REQUIRE(objects.contains(f.name(conflicting)));
    objects.erase(f.name(conflicting));
    File wrongPredecessor{File::CUT, a, a, 4};
    carry.cutChain = {own, wrongPredecessor};
    f.prune(both, carry).wait(wait);
    KJ_REQUIRE(objects.contains(f.name(outside)));
    carry.cutChain.clear();
    f.prune(both, carry).wait(wait);
    KJ_REQUIRE(objects.contains(f.name(outside)));
    // A previously missing link returned since the scan. Its term is
    // explicitly named, so absence from that earlier vector proves nothing.
    carry.cutChain = {own};
    f.prune({f.item(f.name(predecessor)), f.item(f.name(own))}, carry).wait(wait);
    KJ_REQUIRE(objects.contains(f.name(predecessor)));
  }
}

void changedOwnerCut(kj::WaitScope& wait) {
  Fixture f;
  f.owner = t3;
  const File own{File::CUT, 1, 1, t3};
  const auto a = f.name({File::CUT, 1, 1, t1}), b = f.name({File::CUT, 1, 1, t2});
  const auto name = f.name(own);
  f.objects[a] = f.objects[b] = f.objects[name] = {};
  CoverageState carry;
  PruningProgress progress;
  std::vector<ListedObject> victims;
  auto capture = [&] {
    progress = {};
    f.progress = &progress;
    victims.clear();
    std::string token;
    do {
      auto page = f.list(db, token).wait(wait);
      for (const auto& item : page.objects) {
        if (item.key == name) progress.ownerCut = item;
        else victims.push_back(item);
      }
      token = std::move(page.nextToken);
    } while (!token.empty());
    carry = {{}, {}, replay(f).chain, ListedFile{own}};
    KJ_REQUIRE(progress.ownerCut.has_value() && carry.cutChain.size() == 1 && carry.cutChain.front() == own);
  };
  auto changed = [&](const ListedObject& victim) {
    auto error = kj::runCatchingExceptions([&] { f.prune({victim}, carry).wait(wait); });
    auto& report = KJ_REQUIRE_NONNULL(error);
    KJ_REQUIRE(isStorageFailure(report) &&
        report.getDescription() == kj::str("owner cut validator changed during pruning: ", name.c_str()));
    KJ_REQUIRE(progress.ownerCutChanged && progress.validChain == false && !f.lookups &&
        f.objects.contains(victim.key));
  };
  capture();
  KJ_REQUIRE(victims.size() == 2 && victims.front().key == a && victims.back().key == b);
  f.tags[name] = "second";
  changed(victims.front());
  KJ_REQUIRE(progress.ownerCut->etag == "v" && f.events.size() == 1 && f.events.front() == "probe " + fileName(own));
  // The old validator returning cannot revive this plan on page two.
  f.tags.erase(name);
  f.prune({victims.back()}, carry).wait(wait);
  KJ_REQUIRE(f.events.size() == 1 && f.objects.contains(b));

  // Only a full capture and chain proof can authorize a new pass.
  f.tags[name] = "second";
  capture();
  f.prune({victims.front()}, carry).wait(wait);
  KJ_REQUIRE(!f.objects.contains(a) && !progress.ownerCutChanged && f.objects.contains(b));
  f.tags[name] = "third";
  changed(victims.back());
  KJ_REQUIRE(progress.ownerCut->etag == "second");
  capture();
  auto listed = *progress.ownerCut;
  progress.ownerCut->key += ".other";
  f.prune(victims, carry).wait(wait);
  KJ_REQUIRE(f.objects.contains(b));
  progress.ownerCut = listed;
  progress.ownerCut->etag.clear();
  f.prune(victims, carry).wait(wait);
  KJ_REQUIRE(f.objects.contains(b));
  f.progress = nullptr;
  f.prune(victims, carry).wait(wait);
  KJ_REQUIRE(f.objects.contains(b) && !f.lookups);
  f.tags[name] = "fourth";
  storageError([&] { f.prune({victims.front(), listed}, carry).wait(wait); });
  KJ_REQUIRE(f.objects.contains(b) && f.objects.contains(name));
}

void restoredLinks(kj::WaitScope& wait) {
  Fixture f;
  f.owner = t3;
  f.retention = week;
  const File low{File::CUT, 1, 1, t1}, middle{File::CUT, 2, 2, t2, t1}, own{File::CUT, 3, 3, t3, t2};
  f.objects[f.name(own)] = {};
  CoverageState carry{{}, {}, {own}, ListedFile{own}};
  PruningProgress progress;
  progress.ownerCut = f.item(f.name(own));
  f.progress = &progress;
  f.prune({f.item(f.name(own))}, carry).wait(wait);
  // Both missing ancestors are restored by late retries before the next page.
  f.objects[f.name(low)] = f.objects[f.name(middle)] = {};
  f.prune({f.item(f.name(low)), f.item(f.name(middle))}, carry).wait(wait);
  const std::vector<File> chain{own, middle, low};
  KJ_REQUIRE(f.events.empty() && replay(f).chain == chain);
  f.progress = nullptr;

  // A linked cut follows the same age gate as other covered history.
  const File cover{File::SNAPSHOT, 1, 3, t3};
  f.objects[f.name(cover)] = "c";
  f.date = f.modified + week - 1;
  carry = {ListedFile{cover, f.modified, f.date}, {}, chain, ListedFile{own}};
  f.prune({f.item(f.name(low))}, carry).wait(wait);
  KJ_REQUIRE(f.objects.contains(f.name(low)));
  ++f.date;
  // A new listing supplies a new clock and a fresh coverage index.
  carry = {ListedFile{cover, f.modified, f.date}, {}, chain, ListedFile{own}};
  f.prune({f.item(f.name(low))}, carry).wait(wait);
  KJ_REQUIRE(!f.objects.contains(f.name(low)));
}

void impossibleAncestor(kj::WaitScope& wait) {
  constexpr Term t4{4}, t5{5};
  const File own{File::CUT, 2, 2, t5, t4};
  // T4 at position 1 disappeared after T5 linked it. Even if T4 is
  // restored, T3 has no possible start strictly below its position.
  for (auto candidate : {File{File::CUT, 3, 3, t3}, File{File::CUT, 2, 2, t3},
           File{File::CUT, 1, 1, t3}, File{File::CUT, 1, 1, t4}}) {
    Fixture f;
    f.owner = t5;
    f.retention = week;
    auto old = f.name(candidate);
    f.objects[f.name(own)] = f.objects[old] = {};
    CoverageState carry{{}, {}, {own}, ListedFile{own}};
    std::vector<ListedObject> page{f.item(old), f.item(f.name(own))};
    if (page.front().key > page.back().key) std::swap(page.front(), page.back());
    f.prune(std::move(page), carry).wait(wait);
    KJ_REQUIRE(f.objects.contains(old) == (candidate.term == t4));
    if (candidate.term == t4) {
      KJ_REQUIRE(f.events.empty());
    } else {
      const std::vector<std::string> expected{"probe " + fileName(own), "latest", "delete " + fileName(candidate)};
      KJ_REQUIRE(f.events == expected && !f.lookups);
    }
  }
}

void manyCuts(kj::WaitScope& wait) {
  Fixture f;
  f.owner = 20000;
  f.allOutside = true;
  CoverageState carry{};
  for (uint64_t i = 10000; i; --i) {
    File cut{File::CUT, i, i, 2 * i};
    if (i > 1) cut.previousCut = Term{2 * i - 2};
    carry.cutChain.push_back(cut);
  }
  carry.ownCut = ListedFile{carry.cutChain.front()};
  f.objects[f.name(carry.ownCut->file)] = {};
  PruningProgress progress;
  progress.ownerCut = f.item(f.name(carry.ownCut->file));
  f.progress = &progress;
  for (uint64_t start = 1; start <= 10000; start += 1000) {
    std::vector<ListedObject> page;
    for (uint64_t i = start; i < start + 1000; ++i)
      page.push_back(f.item(f.name({File::CUT, i, i, i * 2 - 1})));
    f.prune(std::move(page), carry).wait(wait);
  }
  KJ_REQUIRE(f.events.size() == 30000 && progress.cutComparisons <= 150000);
}

void blockedCovers(kj::WaitScope& wait) {
  Fixture f;
  const File cut{File::CUT, 2, 2, t2}, later{File::SMALL_LOG, 2, 2, t2};
  const File stale{File::SNAPSHOT, 1, 2, t1};
  const File future{File::SNAPSHOT, 1, 2, UINT32_MAX}, higher{File::SMALL_LOG, 1, 1, UINT32_MAX};
  CoverageState carry{ListedFile{stale}, {}, {cut}, ListedFile{cut}};
  for (auto file : {cut, later, stale, future, higher}) f.objects[f.name(file)] = "x";
  f.prune({f.item(f.name(later))}, carry).wait(wait);
  carry.snapshot = ListedFile{future};
  f.prune({f.item(f.name(later))}, carry).wait(wait);
  carry.snapshot = ListedFile{snapshot};
  f.objects[f.name(snapshot)] = "b";
  f.prune({f.item(f.name(higher))}, carry).wait(wait);
  KJ_REQUIRE(f.events.empty() && f.objects.size() == 6);
  // The shorter snapshot still draws a line after its cut has gone.
  // Deliberately offer an earlier-term cover which crosses that line.
  Fixture other;
  const File early{File::SNAPSHOT, 1, 2, t2}, selected{File::SNAPSHOT, 1, 4, t2};
  const File invalid{File::SNAPSHOT, 1, 3, t1}, victim{File::SMALL_LOG, 3, 3, t2};
  for (auto file : {early, selected, invalid, victim}) other.objects[other.name(file)] = "x";
  other.forced = invalid;
  CoverageState all{ListedFile{selected}};
  all.replacements = {{early}, {selected}, {invalid}};
  other.prune({other.item(other.name(victim))}, all).wait(wait);
  KJ_REQUIRE(other.events.empty() && other.objects.contains(other.name(victim)));
  f.database.number = 10;
  f.deleted = true;
  rejects([&] { f.prune({f.item(f.name(first))}, carry).wait(wait); });
  KJ_REQUIRE(f.events.empty());
}

void snapshotWindows(kj::WaitScope& wait) {
  Fixture f;
  f.owner = 16;
  PruningProgress progress;
  f.progress = &progress;
  CoverageState state;
  for (auto term : {2u, 5u, 9u, 12u}) {
    File candidate{File::MERGED_LOG, 1, 8, term};
    state.replacements.push_back({candidate, f.modified, f.date});
    f.objects[f.name(candidate)] = "merge";
  }
  progress.startPage(state.replacements);
  for (auto [term, end] : {std::pair{15u, 11u}, {2u, 1u}, {9u, 9u}, {4u, 3u},
                           {3u, 4u}, {5u, 8u}, {10u, 7u}})
    progress.noteBoundary({File::SNAPSHOT, 1, end, term});
  progress.finishPage();
  // T2's own line does not constrain T2. The limit for T5 is in the
  // next window after T9, and T12 is fenced beyond the last candidate.
  KJ_REQUIRE(progress.snapshotEnds.size() == 4 && progress.snapshotLimit(2) == 3 &&
      progress.snapshotLimit(5) == 7 && progress.snapshotLimit(9) == 7 &&
      progress.snapshotLimit(12) == 11);
  f.objects[f.name(first)] = "old";
  f.forced = state.replacements[1].file;
  f.prune({f.item(f.name(first))}, state).wait(wait);
  KJ_REQUIRE(f.events.empty() && f.objects.contains(f.name(first)));
  f.forced = state.replacements[3].file;
  f.prune({f.item(f.name(first))}, state).wait(wait);
  KJ_REQUIRE(!f.objects.contains(f.name(first)));
}

void coverEndpoints(kj::WaitScope& wait) {
  // No ordering of the two terms makes an equal-end snapshot newer.
  for (auto older : {t1, t2}) {
    Fixture f;
    const File victim{File::SNAPSHOT, 1, 2, older};
    const File peer{File::SNAPSHOT, 1, 2, older == t1 ? t2 : t1};
    f.objects[f.name(victim)] = f.objects[f.name(peer)] = "b";
    f.forced = peer;
    CoverageState carry{ListedFile{peer}};
    f.prune({f.item(f.name(victim))}, carry).wait(wait);
    KJ_REQUIRE(f.events.empty() && f.objects.size() == 2);
  }
  // A T2 cut at 2 fences T1 at 2. A T2 snapshot through 2 fences
  // T1 at 3. Offer a full merge on either side of each line.
  for (bool cut : {true, false}) {
    const File boundary = cut ? File{File::CUT, 2, 2, t2} : snapshot;
    const uint64_t line = cut ? 2 : 3;
    for (auto end : {line - 1, line, line + 1}) {
      Fixture f;
      const File cover{File::MERGED_LOG, 1, end, t1};
      for (auto file : {first, boundary, cover}) f.objects[f.name(file)] = "data";
      f.forced = cover;
      CoverageState carry{};
      if (cut) carry.cutChain.push_back(boundary);
      else carry.replacements.push_back({boundary});
      f.prune({f.item(f.name(first))}, carry).wait(wait);
      KJ_REQUIRE(f.objects.contains(f.name(first)) == (end >= line));
      KJ_REQUIRE(f.events.size() == (end >= line ? 0 : 3));
    }
  }
}

void pageBound(kj::WaitScope& wait) {
  Fixture f;
  // Ordinary traffic fills the listing page when a single snapshot
  // covers 1,000 earlier small logs. One decision per log then fills it.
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
  for (auto fault : {Fixture::LIST, Fixture::DELETE_FACET, Fixture::CYCLE}) {
    Fixture f;
    f.database.number = 3;
    f.fault = fault;
    f.objects[f.name(first)] = f.objects[f.name(second)] = "x";
    storageError([&] { removeFacet(f.context()).wait(wait); });
    KJ_REQUIRE(f.objects.size() == 2 && f.lists == (fault == Fixture::CYCLE ? 3 : 1));
  }
  // Execute the partner create, old DELETE and epoch change inside the
  // sweep, at the probe, confirmation, or dispatched DELETE boundary.
  // Six hook positions across two victims. The external operations
  // still finish if the old owner stops early on the first victim.
  std::array<int, 6> order{0, 1, 2, 3, 3, 3};
  unsigned schedules = 0;
  do {
    Fixture f;
    f.objects[f.name(first)] = "a";
    f.objects[f.name(second)] = f.objects[f.name(snapshot)] = "b";
    size_t next = 0;
    unsigned executed = 0;
    auto interleave = [&] {
      auto operation = order.at(next++);
      if (operation == 0) f.objects[f.name(first)] = "a";
      if (operation == 1) f.objects.erase(f.name(second));
      if (operation == 2) f.current = false;
      if (operation != 3) ++executed;
      KJ_REQUIRE(replay(f).through == 2);
    };
    f.afterProbe = f.afterLatest = f.onRemove = interleave;
    f.changed = [&] { KJ_REQUIRE(replay(f).through == 2); };
    CoverageState carry{ListedFile{snapshot}};
    f.prune({f.item(f.name(first)), f.item(f.name(second))}, carry).wait(wait);
    auto lost = std::find(order.begin(), order.end(), 2) - order.begin();
    KJ_REQUIRE(f.events.size() == (lost < 2 ? 2 : lost < 5 ? 5 : 6));
    while (next < order.size()) interleave();
    KJ_REQUIRE(executed == 3 && !f.current && replay(f).through == 2);
    ++schedules;
  } while (std::next_permutation(order.begin(), order.end()));
  KJ_REQUIRE(schedules == 120);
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
  reportLifetime(io.waitScope);
  retentionAndOrder(io.waitScope);
  acrossPages(io.waitScope);
  successiveCovers(io.waitScope);
  versionChange(io.waitScope);
  segmentedCoverage(io.waitScope);
  zeroRetentionVersions(io.waitScope);
  wideLog(io.waitScope);
  reducedEvidence(io.waitScope);
  freshPublication(io.waitScope);
  refusedCompletion(io.waitScope);
  sameSecond(io.waitScope);
  facets(io.waitScope);
  facetOrders(io.waitScope);
  outstandingMark(io.waitScope);
  lateRequest(io.waitScope);
  markedRequestCleanup(io.waitScope);
  delayedCutAfterDeletionChoice(io.waitScope);
  ownershipEvidence(io.waitScope);
  unknownRequests(io.waitScope);
  openingEvidence(io.waitScope);
  delayedCuts(io.waitScope);
  changedOwnerCut(io.waitScope);
  restoredLinks(io.waitScope);
  impossibleAncestor(io.waitScope);
  manyCuts(io.waitScope);
  blockedCovers(io.waitScope);
  snapshotWindows(io.waitScope);
  coverEndpoints(io.waitScope);
  pageBound(io.waitScope);
  interruptedSweep(io.waitScope);
  histories(io.waitScope);
}
