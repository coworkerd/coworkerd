#include "facet-registry-owner.h"
#include "cached-position.h"
#include "object-size-account.h"
#include "open-boundary.h"
#include "test-listing-progress.h"

#include <map>
#include <stdexcept>

template class coworkerd::data::BucketOpenStore<coworkerd::ObjectStore>;
template class coworkerd::data::FacetTree<coworkerd::ObjectStore>;

namespace {
using namespace coworkerd;
using namespace coworkerd::data;

const Object object{std::string(64, 'a'), std::string(64, 'b')};
const Database root{object, 0}, facet{object, 4};
const Term term{8};
const Shard shard{object.namespaceId, shardOf(object.objectId, 4)};
const File first{File::CUT, 1, 1, term}, linked{File::CUT, 9, 9, term, Term{7}};
const state::Bucket expected{9007199254740993ull, std::string(32, 'c')};
const std::string body = R"({"format":9007199254740993})";

void expect(bool ok, const char* why) {
  if (!ok) throw std::runtime_error(why);
}

template <typename T>
void reject(kj::Promise<T> promise, kj::WaitScope& wait) {
  try {
    promise.wait(wait);
  } catch (const kj::Exception&) {
    return;
  } catch (const std::invalid_argument&) {
    return;  // Key builder rejected the proposed cut.
  }
  throw std::runtime_error("accepted an invalid open operation");
}

struct Local final: LocalDatabase {
  Term current = term;
  std::optional<File> sent;
  bool openAndLeased(Term candidate) const override { return candidate == current; }
  std::optional<File> sentCut(Term candidate) const override {
    return candidate == current ? sent : std::nullopt;
  }
  void rememberCut(File file) override { sent = file; }
  bool ack = false, served = false;
  void acknowledgeCut(File cut) override {
    expect(sent == cut, "answered a different intent");
    ack = true;
  }
  std::optional<File> answeredCut() const override { return ack ? sent : std::nullopt; }
  std::optional<LocalCheckpoint> recorded() override { return {}; }
  kj::Promise<std::optional<PinnedImage>> truncateAndVerify(LocalPosition) override {
    return std::optional<PinnedImage>{};
  }
  void reset() override { KJ_FAIL_REQUIRE("unexpected reset"); }
  void stagePage(uint32_t, std::string_view) override { KJ_FAIL_REQUIRE("unexpected stage"); }
  void finishFile(uint32_t, uint32_t) override { KJ_FAIL_REQUIRE("unexpected finish"); }
  kj::Promise<void> checkpoint() override { KJ_FAIL_REQUIRE("unexpected checkpoint"); }
  void save(LocalCheckpoint, ltx::Sidecar) override { KJ_FAIL_REQUIRE("unexpected save"); }
  void evict() override { KJ_FAIL_REQUIRE("unexpected eviction"); }
  void serve() override { served = true; }
};

struct Store {
  unsigned lists = 0, probes = 0;
  std::string prefix, cursor, probe;
  ObjectListingPage page;
  bool deleted = false, lost = false;
  ObjectResponse absent{404, "<Error><Code>NoSuchKey</Code></Error>"};
  uint status = 200;
  std::vector<std::pair<std::string, std::string>> writes;
  std::function<kj::Promise<void>()> reply = [] { return kj::READY_NOW; };

  kj::Promise<ObjectListingPage> listPage(std::string path, uint32_t, std::string token) {
    ++lists;
    prefix = std::move(path);
    cursor = std::move(token);
    co_await reply();
    co_return page;
  }
  kj::Promise<ObjectResponse> get(std::string path) {
    ++probes;
    probe = std::move(path);
    co_await reply();
    if (!deleted) co_return absent;
    co_return ObjectResponse{200, body};
  }
  kj::Promise<CreateResult> createOnce(std::string path, std::string bytes) {
    writes.emplace_back(std::move(path), std::move(bytes));
    co_await reply();
    if (lost) {
      auto e = KJ_EXCEPTION(DISCONNECTED, "lost cut reply");
      markWriteOutcomeUnknown(e);
      kj::throwFatalException(kj::mv(e));
    }
    co_return CreateResult{status == 200, status};
  }
};

void listing(kj::WaitScope& wait) {
  Store store;
  Local local;
  ShardOpenings holder(shard, 4, term);
  BucketOpenStore<Store, TestListingProgress> open(store, local, root, term, expected, {}, holder);
  auto prefix = databasePrefix(root);
  auto name = key(FileKey{root, first});
  auto invalid = prefix + "cut-0000000000000001-00000008-00000007";
  store.page.objects = {{invalid}, {prefix + "future/file"}};
  store.page.nextToken = "next";
  auto empty = open.list(root, "").wait(wait);
  expect(store.lists == 1 && store.prefix == prefix && store.cursor.empty(), "wrong database listing");
  expect(empty.objects.empty() && empty.nextToken == "next", "unknown names counted or continuation lost");

  auto log = key(FileKey{root, {File::SMALL_LOG, 1, 2, term}});
  store.page = {{{name, 23, "tag", 37, 54}, {log, 47, "log", 88, 54}}, {}, {}, 54};
  auto page = open.list(root, empty.nextToken).wait(wait);
  expect(store.lists == 2 && store.cursor == "next" && page.nextToken.empty(), "wrong continuation");
  expect(page.objects.size() == 2 && page.objects.back().key == log && page.dateUnixMs == 54, "missing cut or page time");
  auto& item = page.objects.front();
  expect(item.key == name && item.lastModifiedUnixMs == 23 && item.etag == "tag" &&
      item.size == 37 && item.pageDateUnixMs == 54, "lost listing evidence");

  expect(TestListingProgress::calls == 2, "missed a database page");
  reject(open.list(root, "orphan"), wait);
  store.page = {};
  store.page.commonPrefixes = {prefix + "log/"};
  reject(open.list(root, ""), wait);
  store.page = {};
  store.page.objects = {{key(FileKey{facet, first})}};
  reject(open.list(root, ""), wait);
  reject(open.list(facet, ""), wait);
  reject(open.facetDeleted({root, true}), wait);
  expect(store.lists == 4 && !store.probes, "accessed an unrelated directory or the root registry");
}

void progress(kj::WaitScope& wait) {
  Store store;
  Local local;
  ShardOpenings holder(shard, 4, term);
  BucketOpenStore<Store, TestListingProgress> open(store, local, root, term, expected, {}, holder);
  store.page.nextToken = "A";
  open.list(root, "").wait(wait);
  store.page.nextToken = "B";
  open.list(root, "A").wait(wait);
  store.page.nextToken = "A";
  reject(open.list(root, "B"), wait);
  reject(open.list(root, "B"), wait);
  expect(store.lists == 3, "resumed a failed scan");
  open.list(root, "").wait(wait);
  reject(open.list(root, "wrong"), wait);
  expect(store.lists == 4, "accepted another scan's cursor");

  open.list(root, "").wait(wait);
  store.reply = []() -> kj::Promise<void> { return kj::NEVER_DONE; };
  {
    auto pending = open.list(root, "A");
    expect(!pending.poll(wait), "listing did not wait");
    store.reply = [] { return kj::READY_NOW; };
    reject(open.list(root, ""), wait);
  }
  store.page.nextToken.clear();
  reject(open.list(root, "A"), wait);
  open.list(root, "").wait(wait);
  expect(store.lists == 7, "did not restart a cancelled listing");
}

void deletion(kj::WaitScope& wait) {
  Store store;
  Local local;
  ShardOpenings holder(shard, 4, term);
  BucketOpenStore<Store> open(store, local, facet, term, expected, {}, holder);
  FacetKey mark{facet, true};
  expect(!open.facetDeleted(mark).wait(wait) && store.probe == key(mark), "wrong facet mark");
  store.deleted = true;
  expect(open.facetDeleted(mark).wait(wait), "ignored a new deletion mark");
  reject(open.facetDeleted({facet, false}), wait);
  reject(open.facetDeleted({{object, 7}, true}), wait);
  expect(store.probes == 2, "probed a registry entry instead of this facet's mark");
  FacetIntentKey request{facet, term};
  expect(open.facetIntentPresent(request).wait(wait) && store.probe == key(request), "wrong request");
  store.deleted = false;
  expect(!open.facetIntentPresent(request).wait(wait), "missing request treated as present");
  for (auto response: {ObjectResponse{404, ""}, ObjectResponse{404, "<Error><Code>NoSuchBucket</Code></Error>"},
                      ObjectResponse{403, "<Error><Code>NoSuchKey</Code></Error>"}, ObjectResponse{503, ""}}) {
    store.absent = response;
    reject(open.facetDeleted(mark), wait);
    reject(open.facetIntentPresent(request), wait);
  }
  expect(store.writes.empty() && !local.served, "advanced an uncertain deletion check");
}

void cuts(kj::WaitScope& wait) {
  Store store;
  Local local;
  ShardOpenings holder(shard, 4, term);
  BucketOpenStore<Store> open(store, local, facet, term, expected, {}, holder);
  FileKey cut{facet, linked};
  reject(open.createCutOnce(cut), wait);
  for (File bad: {File{File::SMALL_LOG, 1, 1, term}, File{File::CUT, 1, 1, 7},
                  File{File::CUT, 1, 1, term, Term{7}}}) {
    local.rememberCut(bad);
    reject(open.createCutOnce({facet, bad}), wait);
  }
  local.rememberCut(linked);
  reject(open.createCutOnce({root, linked}), wait);
  expect(store.writes.empty(), "sent an invalid cut");

  store.lost = true;
  bool unknown = false;
  try {
    open.createCutOnce(cut).wait(wait);
  } catch (const kj::Exception& e) {
    unknown = isWriteOutcomeUnknown(e);
  }
  expect(unknown && store.writes.size() == 1, "retried or resolved a lost cut");
  store.lost = false;
  reject(open.createCutOnce({facet, first}), wait);
  auto different = cut;
  different.file.previousCut = Term{6};
  reject(open.createCutOnce(different), wait);
  for (uint status: {409u, 412u, 200u}) {
    store.status = status;
    auto answer = open.createCutOnce(cut).wait(wait);
    expect(answer.status == status && answer.created == (status == 200), "lost create status");
  }
  expect(store.writes.size() == 4, "unexpected number of cut attempts");
  for (auto& [path, bytes]: store.writes) {
    expect(path == key(cut) && bytes == body, "changed cut name or format bytes on retry");
  }
}

void authority(kj::WaitScope& wait) {
  Store store;
  Local local;
  local.rememberCut(first);
  ShardOpenings holder(shard, 4, term);
  BucketOpenStore<Store> open(store, local, facet, term, expected, {}, holder);
  auto exercise = [&] {
    reject(open.list(facet, ""), wait);
    reject(open.facetDeleted({facet, true}), wait);
    reject(open.createCutOnce({facet, first}), wait);
  };
  local.current = 9;
  exercise();
  expect(!store.lists && !store.probes && store.writes.empty(), "dispatched after lease loss");
  local.current = term;
  store.reply = []() -> kj::Promise<void> { failStorage("unavailable"); };
  exercise();

  // All three operations leave under a live term. The same node owns
  // the next term by the time the replies arrive.
  auto gate = kj::newPromiseAndFulfiller<void>();
  auto reply = gate.promise.fork();
  store.reply = [&] { return reply.addBranch(); };
  auto page = open.list(facet, "");
  auto deleted = open.facetDeleted({facet, true});
  auto created = open.createCutOnce({facet, first});
  expect(!page.poll(wait) && !deleted.poll(wait) && !created.poll(wait), "accepted before store reply");
  expect(store.lists == 2 && store.probes == 2 && store.writes.size() == 2, "missing request");
  local.current = 9;
  gate.fulfiller->fulfill();
  reject(kj::mv(page), wait);
  reject(kj::mv(deleted), wait);
  reject(kj::mv(created), wait);
}

// Independent, conditional single-key creates. The caller chooses when
// a particular request reaches storage and when the reply becomes visible.
struct FacetObjects {
  std::map<std::string, std::string> objects;
  std::vector<std::string> sends;
  std::string delay, lose, badToken;
  kj::Promise<void>* blocked = nullptr;
  unsigned pages = 0;
  kj::Promise<ObjectListingPage> listPage(std::string prefix, uint32_t, std::string after) {
    ++pages;
    ObjectListingPage result;
    if (!badToken.empty()) {
      result.nextToken = after == "A" ? "B" : "A";
      co_return result;
    }
    for (const auto& [name, bytes]: objects) {
      if (!name.starts_with(prefix) || name <= after) continue;
      if (!result.objects.empty()) {
        result.nextToken = result.objects.back().key;
        break;
      }
      result.objects.push_back({name});
    }
    co_return result;
  }
  kj::Promise<ObjectResponse> get(std::string name) {
    if (objects.contains(name)) co_return ObjectResponse{200, objects.at(name)};
    co_return ObjectResponse{404, "<Error><Code>NoSuchKey</Code></Error>"};
  }
  kj::Promise<CreateResult> createOnce(std::string name, std::string bytes) {
    sends.push_back(name);
    expect(bytes == body, "wrong marker body");
    if (blocked && name == delay) {
      auto pending = std::exchange(blocked, nullptr);
      co_await kj::mv(*pending);
    }
    bool created = objects.emplace(name, bytes).second;
    if (name == lose) {
      lose.clear();
      auto e = KJ_EXCEPTION(DISCONNECTED, "lost conditional reply");
      markWriteOutcomeUnknown(e);
      kj::throwFatalException(kj::mv(e));
    }
    co_return CreateResult{created, created ? 200u : 412u};
  }
};

// A's request in T3 is cancelled before application. A newly visible
// boundary must not reverse the decision during continuous ownership.
// After loss, B's confirmed T4 write must instead survive A's return.
void reacquire(kj::WaitScope& wait) {
  constexpr Term t1{1}, t2{2}, t3{3}, t4{4}, t5{5};
  for (bool continuous: {true, false}) {
    ShardOpenings holder(shard, 4, t3);
    FacetObjects store;
    auto current = t3;
    auto latest = [&](Term value) -> kj::Promise<bool> { return value == current; };
    auto mark = key(FacetKey{facet, true});
    store.objects.emplace(key(FacetIntentKey{facet, t1}), body);
    auto pause = kj::newPromiseAndFulfiller<void>();
    store.delay = key(FacetIntentKey{facet, t3});
    store.blocked = &pause.promise;
    {
      Local local;
      local.current = t3;
      BucketOpenStore open(store, local, facet, t3, expected, latest, holder);
      auto pending = open.beforeFirstCut();
      expect(!pending.poll(wait) && holder.facet(facet, t3).deletion.has_value(),
          "lost deletion choice before request");
      expect(!holder.facet(Database{object, 6}, t3).deletion, "shared another number's choice");
    }
    store.objects.emplace(key(FileKey{facet, {File::CUT, 1, 1, t2}}), body);
    current = t4;
    FileKey write{facet, {File::SMALL_LOG, 1, 1, t4}};
    if (continuous) {
      holder.partnersChanged(t3, t4);
      holder.partnersChanged(t4, t5);
    } else {
      holder.release();
      expect(!holder.owns(facet, t3), "still owns a released term");
      ShardOpenings other(shard, 4, t4);
      Local b;
      b.current = t4;
      BucketOpenStore writer(store, b, facet, t4, expected, latest, other);
      expect(writer.beforeFirstCut().wait(wait) == FacetOpening::MAY_CHOOSE_CUT, "T4 refused");
      FileKey cut{facet, {File::CUT, 1, 1, t4}};
      b.rememberCut(cut.file);
      expect(writer.createCutOnce(cut).wait(wait).created, "missing T4 cut");
      other.answered(cut, t4);
      store.objects.emplace(key(write), "confirmed");
      other.release();
      holder.acquire(t5);
      expect(!holder.facet(facet, t5).deletion, "kept a stale T3 decision");
    }
    current = t5;
    Local c;
    c.current = t5;
    BucketOpenStore reopened(store, c, facet, t5, expected, latest, holder);
    expect(reopened.facetOwnership(facet).firstTerm == (continuous ? t3 : t5), "wrong acquisition");
    auto result = reopened.beforeFirstCut().wait(wait);
    if (continuous) {
      expect(result == FacetOpening::DELETED && store.objects.contains(mark) && !c.sent,
          "cancelled deletion reversed at partner change");
    } else {
      expect(result == FacetOpening::MAY_CHOOSE_CUT && !store.objects.contains(mark) &&
          store.objects.at(key(write)) == "confirmed", "stale deletion destroyed the T4 write");
      FileKey cut{facet, {File::CUT, 2, 2, t5, t4}};
      c.rememberCut(cut.file);
      expect(reopened.createCutOnce(cut).wait(wait).created, "T5 cut did not follow T4");
      holder.answered(cut, t5);
      holder.partnersChanged(t5, 6);
      holder.partnersChanged(6, 7);
      ShardOpenings tree(shard, 4, 7);
      tree.attachFacet(holder, facet, 7);
      expect(tree.answeredCut(facet) == cut.file, "tree lost the stream's verified original cut");
      expect(holder.cutAnswered(facet, t5) && holder.cutAnswered(facet, 7) &&
          !holder.cutAnswered(facet, t4) && !holder.cutAnswered(facet, 6) &&
          !holder.cutAnswered(root, t5), "trusted a different or pruned boundary");
      holder.release();
      holder.acquire(term);
      expect(!holder.cutAnswered(facet, t5) && !holder.cutAnswered(facet, term), "reused released cut");
    }
  }
}

// The first two complete walks stop at different positions. A
// replacement snapshot in the third supersedes both earlier views.
void movingDirectory(kj::WaitScope& wait) {
  struct Directory: FacetObjects {
    enum Case { MOVING, SAME, FAILED_PAGE, REVOKED } scenario;
    unsigned walks = 0;
    kj::Promise<ObjectListingPage> listPage(std::string prefix, uint32_t limit, std::string cursor) {
      if (cursor.empty()) {
        ++walks;
        expect(walks <= 4, "retried a stable gap");
        if (sends.empty()) {
          auto stop = walks == 1 || scenario == SAME ? 1u : walks == 2 ? 4u : 5u;
          objects.clear();
          objects.emplace(key(FileKey{root, {File::SNAPSHOT, 1, stop, 7}}), "snapshot");
          if (walks <= 2) {
            auto later = walks == 1 ? 3u : 6u;
            objects.emplace(key(FileKey{root, {File::SMALL_LOG, later, later, 7}}), "witness");
          }
        }
      } else if (walks == 2 && scenario == FAILED_PAGE) {
        KJ_FAIL_REQUIRE("unavailable continuation");
      }
      return FacetObjects::listPage(std::move(prefix), limit, std::move(cursor));
    }
  };
  for (auto scenario: {Directory::MOVING, Directory::SAME, Directory::FAILED_PAGE, Directory::REVOKED}) {
    Directory store;
    store.scenario = scenario;
    Local local;
    ShardOpenings holder(shard, 4, term);
    BucketOpenStore open(store, local, root, term, expected,
        [](Term epoch) -> kj::Promise<bool> { return epoch == term; }, holder);
    OpenBoundary boundary(root, term, holder, local, [] { return kj::READY_NOW; },
        [&](OpenEvent event) -> kj::Promise<void> {
      if (event.operation == "listing" && scenario == Directory::REVOKED && store.pages == 2)
        holder.release();
      return kj::READY_NOW;
    });
    if (scenario == Directory::MOVING) {
      auto result = boundary.select(open).wait(wait);
      File answer{File::CUT, 6, 6, term};
      expect(store.walks == 4 && store.sends == std::vector{key(FileKey{root, answer})} &&
          local.ack && local.sent == answer && result.plan.through == 5 &&
          result.objects.size() == 2 && result.plan.logs.empty() &&
          result.plan.snapshot == File{File::SNAPSHOT, 1, 5, 7}, "served a partial or combined walk");
    } else {
      auto error = kj::runCatchingExceptions([&] { (void)boundary.select(open).wait(wait); });
      expect(error != kj::none && !local.sent && !local.ack && store.sends.empty(),
          "created a cut on incomplete history");
      auto reason = KJ_ASSERT_NONNULL(error).getDescription();
      if (scenario == Directory::SAME) {
        expect(store.walks == 2 && reason.contains("cannot resolve database history"),
            "used the later witness as the stop");
      } else if (scenario == Directory::FAILED_PAGE) {
        expect(store.walks == 2 && reason.contains("unavailable continuation"),
            "counted a failed page as a second gap");
      } else {
        expect(store.walks == 1 && reason.contains("lost its grant"), "continued after owner loss");
      }
    }
  }
}

void stagedOpen(kj::WaitScope& wait) {
  for (auto pause: {"cut-before", "cut-after", "serve"}) {
    FacetObjects store;
    Local local;
    ShardOpenings holder(shard, 4, term);
    bool current = true;
    auto latest = [&](Term t) -> kj::Promise<bool> { return current && t == term; };
    BucketOpenStore open(store, local, root, term, expected, latest, holder);
    auto gate = kj::newPromiseAndFulfiller<void>();
    std::vector<std::string> events;
    unsigned checked = 0;
    OpenBoundary worker(root, term, holder, local, [&] { ++checked; return kj::READY_NOW; },
        [&](OpenEvent event) -> kj::Promise<void> {
      events.push_back(event.operation);
      if (event.operation == pause) return kj::mv(gate.promise);
      return kj::READY_NOW;
    });
    auto selected = worker.select(open);
    if (std::string_view(pause) == "serve") {
      auto result = selected.wait(wait);
      auto history = VerifiedHistory::resolve(root, result.objects, {});
      auto pending = worker.serve(open, std::get<VerifiedHistory>(history));
      expect(!pending.poll(wait) && !local.served && local.ack, "early service");
      current = false;
      gate.fulfiller->fulfill();
      reject(kj::mv(pending), wait);
    } else {
      expect(!selected.poll(wait) && !local.ack && !holder.cutAnswered(root, term),
          "cut answered before release");
      expect(store.sends.size() == (std::string_view(pause) == "cut-before" ? 0 : 1), "wrong dispatch");
      current = false;
      gate.fulfiller->fulfill();
      reject(kj::mv(selected), wait);
      expect(!local.ack && store.sends.size() == (std::string_view(pause) == "cut-before" ? 0 : 1),
          "lost authority while paused");
    }
    expect(checked == 1 && !local.served && events.front() == "first-open", "missing open check");
  }
}

void lostOpen(kj::WaitScope& wait) {
  FacetObjects store;
  Local local;
  ShardOpenings holder(shard, 4, term);
  unsigned checks = 0;
  OpenBoundary worker(root, term, holder, local, [&] { ++checks; return kj::READY_NOW; });
  BucketOpenStore open(store, local, root, term, expected,
      [](Term) -> kj::Promise<bool> { return true; }, holder);
  auto path = key(FileKey{root, first});
  store.lose = path;
  reject(worker.select(open), wait);
  expect(!local.ack && local.sent == first, "lost the first cut intent");
  expect(holder.pendingCut(root, term) == first, "lost shard intent");
  local.sent.reset();  // The local image and its adapter can be evicted.
  store.objects.emplace(key(FileKey{root, {File::SMALL_LOG, 1, 1, 7}}), "late");
  auto selected = worker.select(open).wait(wait);
  expect(selected.plan.through == 0 && selected.plan.cutChain == std::vector{first} &&
      local.ack && !holder.pendingCut(root, term) && store.sends == std::vector{path} && checks == 2,
      "changed the cut or served a late suffix");
  auto verified = VerifiedHistory::resolve(root, selected.objects, {});
  worker.serve(open, std::get<VerifiedHistory>(verified)).wait(wait);
  expect(local.served, "failed to serve after the exact answer");
}

void outstandingCut(kj::WaitScope& wait) {
  const Term next{9}, later{10};
  const auto name = key(FileKey{facet, first});
  for (bool landed: {false, true}) {
    FacetObjects store;
    Local local;
    ShardOpenings holder(shard, 4, term);
    auto marker = [] { return kj::READY_NOW; };
    auto latest = [&](Term candidate) -> kj::Promise<bool> { co_return candidate == local.current; };
    OpenBoundary old(facet, term, holder, local, marker);
    BucketOpenStore prior(store, local, facet, term, expected, latest, holder);
    auto gate = kj::newPromiseAndFulfiller<void>();
    store.delay = name;
    store.blocked = &gate.promise;
    auto original = old.select(prior);
    expect(!original.poll(wait) && holder.pendingCut(facet, term) == first, "no pending cut");
    holder.partnersChanged(term, next);
    holder.partnersChanged(next, later);
    local.current = later;
    expect(holder.pendingCut(facet, later) == first, "partner change forgot outstanding cut");
    if (landed) {
      gate.fulfiller->fulfill();
      reject(kj::mv(original), wait);
    } else {
      original = nullptr;  // Cancel before storage accepts the first PUT.
    }
    expect(store.objects.contains(name) == landed && !local.ack && !holder.answeredCut(facet),
        "old grant answered after change");
    store.objects.emplace(key(FileKey{facet, {File::SMALL_LOG, 1, 1, 7}}), "late");
    // This older request arrived after the original first-cut check.
    // A second decision would choose deletion in the missing-PUT case.
    store.objects.emplace(key(FacetIntentKey{facet, 7}), body);
    Local evicted;
    evicted.current = later;
    BucketOpenStore retry(store, evicted, facet, later, expected, latest, holder);
    reject(retry.beforeFirstCut(), wait);
    for (File forged: {File{File::CUT, 2, 2, later}, linked}) {
      evicted.rememberCut(forged);
      reject(retry.createCutOnce({facet, forged}), wait);
    }
    evicted.sent.reset();
    OpenBoundary current(facet, later, holder, evicted, marker);
    // No second PUT after a landed write. An unlanded write must
    // still retry despite a gap in the excluded suffix.
    auto gap = key(FileKey{facet, {File::SMALL_LOG, 3, 3, 7}});
    store.objects.emplace(gap, "later");
    auto conflict = key(FileKey{facet, linked});
    store.objects.emplace(conflict, body);
    reject(current.select(retry), wait);
    expect(store.sends == std::vector{name} && !evicted.ack, "dispatched over a conflicting cut");
    store.objects.erase(conflict);
    auto selected = current.select(retry).wait(wait);
    const auto sends = landed ? std::vector{name} : std::vector{name, name};
    expect(selected.plan.through == 0 && evicted.ack && store.sends == sends &&
        holder.answeredCut(facet) == first && holder.cutAnswered(facet, later) &&
        !holder.pendingCut(facet, later), "replaced the pending cut across a partner change");
    store.objects.clear();
    reject(current.select(retry), wait);
    holder.release();
    local.current = evicted.current = 11;
    holder.acquire(local.current);
    BucketOpenStore fresh(store, evicted, facet, evicted.current, expected, latest, holder);
    reject(fresh.createCutOnce({facet, first}), wait);
    expect(store.sends == sends && !holder.answeredCut(facet), "reused cut after release");
  }
}

void facetGate(kj::WaitScope& wait) {
  using Open = BucketOpenStore<FacetObjects>;
  const Term oldTerm{7}, nextTerm{9};
  const FacetIntentKey old{facet, oldTerm}, own{facet, term};
  const FacetKey mark{facet, true};
  Term highest = oldTerm;
  auto latest = [&](Term t) -> kj::Promise<bool> { co_return highest == t; };
  {
    FacetObjects store;
    ShardOpenings holder(shard, 4, term);
    Local a, b;
    a.current = oldTerm;
    ShardOpenings prior(shard, 4, oldTerm);
    Open oldOwner(store, a, facet, oldTerm, expected, latest, prior);
    Open successor(store, b, facet, term, expected, latest, holder);
    auto gate = kj::newPromiseAndFulfiller<void>();
    store.delay = key(mark);
    store.blocked = &gate.promise;
    expect(oldOwner.markFacetIntent(old).wait(wait).created, "missing prior request");
    expect(oldOwner.latest(oldTerm).wait(wait), "prior term not current");
    auto pending = oldOwner.markFacetDeleted(mark);
    expect(!pending.poll(wait), "permanent mark did not wait");
    highest = term;
    store.lose = key(own);
    expect(successor.beforeFirstCut().wait(wait) == FacetOpening::DELETED, "opened pending deletion");
    expect(!b.sent && store.objects.contains(key(mark)) && store.objects.contains(key(own)) &&
        store.sends == std::vector<std::string>{key(old), key(mark), key(own), key(mark)},
        "wrong marker order or cut before resolution");
    gate.fulfiller->fulfill();
    expect(!pending.wait(wait).created, "late PUT overwrote mark");
    expect(successor.beforeFirstCut().wait(wait) == FacetOpening::DELETED && !b.sent,
        "reopened permanent number");
  }
  {
    FacetObjects store;
    Local b, c;
    c.current = nextTerm;
    Term earlier{6};
    ShardOpenings holder(shard, 4, term);
    store.objects.emplace(key(FacetIntentKey{facet, earlier}), body);
    auto gate = kj::newPromiseAndFulfiller<void>();
    store.delay = key(own);
    store.blocked = &gate.promise;
    {
      Open successor(store, b, facet, term, expected, latest, holder);
      auto pending = successor.beforeFirstCut();
      expect(!pending.poll(wait) && holder.facet(facet, term).deletion == own, "request before retained local choice");
      // Cancellation drops the adapter and its outstanding probe.
    }
    expect(!store.objects.contains(key(own)) && !b.sent, "sent cut with unresolved deletion");
    store.objects.emplace(key(FileKey{facet, {File::CUT, 1, 1, oldTerm}}), body);
    highest = nextTerm;
    holder.partnersChanged(term, nextTerm);
    Open third(store, c, facet, nextTerm, expected, latest, holder);
    expect(third.beforeFirstCut().wait(wait) == FacetOpening::DELETED && !c.sent &&
        store.objects.contains(key(mark)) && store.objects.contains(key(FacetIntentKey{facet, nextTerm})),
        "late boundary reversed a retained deletion choice");
    highest = term;
  }
  for (bool snapshot: {false, true}) {
    FacetObjects store;
    ShardOpenings holder(shard, 4, term);
    Local a, b, c;
    a.current = oldTerm;
    c.current = nextTerm;
    highest = oldTerm;
    ShardOpenings prior(shard, 4, oldTerm);
    Open oldOwner(store, a, facet, oldTerm, expected, latest, prior);
    Open successor(store, b, facet, term, expected, latest, holder);
    auto gate = kj::newPromiseAndFulfiller<void>();
    store.delay = key(old);
    store.blocked = &gate.promise;
    auto request = oldOwner.markFacetIntent(old);
    expect(!request.poll(wait), "old request did not wait");
    highest = term;
    expect(successor.beforeFirstCut().wait(wait) == FacetOpening::MAY_CHOOSE_CUT, "empty first open");
    FileKey cut{facet, first};
    b.rememberCut(first);
    store.lose = key(cut);
    reject(successor.createCutOnce(cut), wait);
    auto deliver = [&] {
      gate.fulfiller->fulfill();
      expect(request.wait(wait).created && !oldOwner.latest(oldTerm).wait(wait), "old term still current");
    };
    if (!snapshot) deliver();
    reject(successor.beforeFirstCut(), wait);
    expect(successor.createCutOnce(cut).wait(wait).status == 412 &&
        store.sends == std::vector<std::string>{key(old), key(cut), key(cut)}, "changed cut after reply loss");
    auto visible = successor.list(facet, {}).wait(wait);
    expect(visible.objects.size() == 1 && visible.objects.front().key == key(cut), "unanswered cut");
    b.acknowledgeCut(first);
    holder.answered(cut, term);
    auto confirmed = key(FileKey{facet, {File::SMALL_LOG, 1, 2, term}});
    store.objects.emplace(confirmed, "confirmed");
    if (snapshot) {
      store.objects.erase(key(cut));
      store.objects.erase(confirmed);
      confirmed = key(FileKey{facet, {File::SNAPSHOT, 1, 2, term}});
      store.objects.emplace(confirmed, "confirmed");
      deliver();
    }
    expect(store.objects.contains(key(old)), "lost excluded request");
    highest = nextTerm;
    // Only a fresh acquisition resolves the request again. A partner
    // change would keep the answered cut and skip this decision.
    holder.release();
    holder.acquire(nextTerm);
    Open third(store, c, facet, nextTerm, expected, latest, holder);
    expect(third.beforeFirstCut().wait(wait) == FacetOpening::MAY_CHOOSE_CUT &&
        !store.objects.contains(key(mark)) && store.objects.contains(key(old)) &&
        store.objects.at(confirmed) == "confirmed", "ignored verified higher boundary");
  }
  {
    FacetObjects store;
    ShardOpenings holder(shard, 4, term);
    Local b;
    store.objects.emplace(key(old), body);
    auto gate = kj::newPromiseAndFulfiller<bool>();
    Open successor(store, b, facet, term, expected, [&](Term) { return kj::mv(gate.promise); }, holder);
    auto opening = successor.beforeFirstCut();
    expect(!opening.poll(wait) && store.sends == std::vector<std::string>{key(own)},
        "wrote permanent mark before term answer");
    b.current = nextTerm;
    gate.fulfiller->fulfill(true);
    reject(kj::mv(opening), wait);
    expect(!store.objects.contains(key(mark)) && !b.sent, "lease lost during latest check");
  }
  {
    FacetObjects store;
    ShardOpenings holder(shard, 4, term);
    Local b;
    store.objects.emplace(key(old), body);
    store.objects.emplace(key(FacetIntentKey{facet, nextTerm}), body);
    highest = term;
    Open successor(store, b, facet, term, expected, latest, holder);
    reject(successor.beforeFirstCut(), wait);
    expect(store.pages == 2 && store.sends.empty() && !b.sent, "ignored a higher term on page two");
  }
  {
    FacetObjects store;
    ShardOpenings holder(shard, 4, term);
    Local b;
    highest = nextTerm;
    Open successor(store, b, facet, term, expected, latest, holder);
    reject(successor.beforeFirstCut(), wait);
    reject(successor.markFacetIntent(old), wait);
    reject(successor.markFacetDeleted({facet, false}), wait);
    expect(store.sends.empty(), "sent outside scope");
    store.badToken = "cycle";
    store.pages = 0;
    highest = term;
    reject(successor.beforeFirstCut(), wait);
    expect(store.pages == 3 && store.sends.empty(), "accepted repeating intent listing");
    Open base(store, b, root, term, expected, latest, holder);
    expect(base.beforeFirstCut().wait(wait) == FacetOpening::MAY_CHOOSE_CUT && store.pages == 3,
        "listed intents for root");
  }
}

void receiptEviction() {
  auto dir = kj::newInMemoryDirectory(kj::systemPreciseCalendarClock());
  CachedPosition read{expected, {"owner", 1}, term};
  auto live = [] {};
  for (auto db: {root, facet}) {
    auto save = read;
    FileKey file{db, {File::SMALL_LOG, 1, 1, term}};
    save.save = LocalCheckpoint{{term, 1, 42}, VerifiedEndpoint{file, "etag", 1500, 42, 4096, 5}};
    WalCursor wal{{std::string(64, 'c'), 5, 1, 4096, 7, {2, 3}}, 42};
    read.cursor(*dir, db, "boot", live, wal);
    expect(save.run(*dir, db, "boot", live, wal).has_value(), "failed to install receipt");
  }
  auto stale = kj::runCatchingExceptions([&] {
    evictDatabaseReceipts(*dir, facet, [] { return false; });
  });
  expect(stale != kj::none && dir->listNames().size() == 4, "stale eviction removed receipts");
  unsigned checks = 0;
  auto lost = kj::runCatchingExceptions([&] {
    evictDatabaseReceipts(*dir, facet, [&] { return ++checks == 1; });
  });
  expect(lost != kj::none && dir->listNames().size() == 3 && read.cursor(*dir, facet, "boot", live),
      "continued receipt removal after losing eviction authority");
  for (int i = 0; i < 2; ++i) evictDatabaseReceipts(*dir, facet, [] { return true; });
  expect(dir->listNames().size() == 2 && !read.cursor(*dir, facet, "boot", live) &&
      !read.run(*dir, facet, "boot", live) && read.cursor(*dir, root, "boot", live) &&
      read.run(*dir, root, "boot", live), "eviction left a receipt or removed its sibling");
}

struct TreeObjects: FacetObjects {
  std::string uncertain, lostProbe;
  bool landed = false;
  std::set<uint32_t> images;

  kj::Promise<CreateResult> createOnce(std::string path, std::string bytes) {
    auto parsed = parseKey(path);
    auto binding = parsed ? std::get_if<FacetKey>(&*parsed) : nullptr;
    if (binding && !binding->deleted) {
      auto created = objects.emplace(path, bytes).second;
      co_return CreateResult{created, created ? 200u : 412u};
    }
    if (uncertain == path) {
      sends.push_back(path);
      if (landed) objects.emplace(path, bytes);
      auto error = KJ_EXCEPTION(DISCONNECTED, "lost marker");
      markWriteOutcomeUnknown(error);
      kj::throwFatalException(kj::mv(error));
    }
    co_return co_await FacetObjects::createOnce(std::move(path), std::move(bytes));
  }

  kj::Promise<ObjectResponse> get(std::string path) {
    if (path == uncertain || (path == lostProbe && objects.contains(path))) co_return ObjectResponse{503, ""};
    co_return co_await FacetObjects::get(std::move(path));
  }
};

struct TreeFixture {
  TreeObjects& bucket;
  ShardOpenings& holder;
  Term epoch;
  GrowthAccount growth;
  std::optional<ColdDebit> debit;
  bool live = true, latest = true, busy = false, failSettlement = false;
  std::vector<uint32_t> stopped, settled;
  std::function<kj::Promise<void>()> onStop = [] { return kj::READY_NOW; };
  std::function<kj::Promise<void>()> onLatest = [] { return kj::READY_NOW; };
  std::function<kj::Promise<void>()> onDetach = [] { return kj::READY_NOW; };
  std::function<kj::Promise<void>()> onSettle = [] { return kj::READY_NOW; };
  ObjectSize sizes;
  FacetTree<TreeObjects> tree;

  ObjectSizeHooks accounting() {
    ObjectSizeHooks h;
    h.current = [this](auto& id, Term t, auto tenant) {
      return id == object && t == epoch && tenant == "tenant" && live;
    };
    h.local = [](auto&) { return std::vector<DatabaseSize>{}; };
    h.facets = [this](Object) -> kj::Promise<std::vector<Database>> {
      FacetRegistry registry(bucket, object, expected, [this] { return live; });
      co_return co_await registry.unmarked();
    };
    h.cold = [this](Database db, Term epoch) -> kj::Promise<DatabaseSize> {
      expect(db == root, "unexpected unmarked facet");
      return DatabaseSize{db, epoch, 1, 0, 4096, 0};
    };
    return bindGrowth(growth, std::move(h), [this](const Object&) { return debit ? &*debit : nullptr; });
  }

  TreeFixture(TreeObjects& bucket, ShardOpenings& holder, Term epoch = term)
      : bucket(bucket), holder(holder), epoch(epoch), sizes(object, epoch, "tenant", accounting()),
        tree(bucket, object, epoch, expected, holder, sizes, callbacks()) {
    growth.bindNamespace(object.namespaceId, "tenant");
  }

  FacetHooks callbacks() {
    return {
      [this] { return live; },
      [this](Term t) -> kj::Promise<bool> {
        co_await onLatest();
        co_return latest && t == epoch;
      },
      [this](FacetRef ref) -> kj::Promise<void> {
        auto& db = ref->database;
        expect(ref->term == epoch && ref->binding && ref->binding->parent < db.number,
            "foreign handle at first open");
        Local slot;
        slot.current = epoch;
        BucketOpenStore open(bucket, slot, db, epoch, expected,
            [this](Term t) -> kj::Promise<bool> { return latest && t == epoch; }, holder);
        OpenBoundary boundary(db, epoch, holder, slot, [] { return kj::READY_NOW; });
        auto result = co_await boundary.select(open);
        expect(holder.cutAnswered(db, epoch) && !result.plan.through, "unverified first open");
        if (bucket.images.contains(db.number)) growth.reopenEvictedDatabase(db, 4096);
      },
      [this](std::span<const Database> victims, FacetHooks::Detached detached) -> kj::Promise<void> {
        KJ_REQUIRE(!busy, "descendant cannot stop");
        for (auto& db: victims) stopped.push_back(db.number);
        co_await onStop();
        for (auto it = victims.rbegin(); it != victims.rend(); ++it) {
          growth.evictDatabase(*it);
          detached(*it);
          co_await onDetach();
        }
      },
      [this](Database db) -> kj::Promise<void> {
        expect(bucket.objects.contains(key(FacetKey{db, true})), "settled before permanent mark");
        co_await onSettle();
        KJ_REQUIRE(!failSettlement, "lost settlement answer");
        settled.push_back(db.number);
        bucket.images.erase(db.number);
      }
    };
  }

  FacetRef start(kj::WaitScope& wait, FacetRef parent, uint32_t local, std::string name) {
    return tree.bind(parent, local, std::move(name), FacetAccess::CREATE).wait(wait);
  }

  void put(const FacetRef& ref) {
    expect(tree.current(ref), "wrote through stale handle");
    bucket.images.insert(ref->database.number);
    growth.setDatabaseBytes(ref->database, 4096);
  }

  bool stored(const FacetRef& ref) const { return bucket.images.contains(ref->database.number); }
  bool marked(const FacetRef& ref) const { return bucket.objects.contains(key(FacetKey{ref->database, true})); }
};

void liveHandles(kj::WaitScope& wait) {
  TreeObjects store;
  ShardOpenings holder(shard, 4, term);
  TreeFixture f(store, holder);
  auto root = f.tree.root();
  auto old = f.start(wait, root, 42, "room");
  auto child = f.start(wait, old, 7, "room");
  expect(child->parent == 42 && child->binding == FacetName{1, "room"} &&
      child->database.number == 2 && old->database.number == 1, "used local IDs in registry");
  reject(f.tree.bind(root, 42, "different", FacetAccess::CREATE), wait);
  reject(f.tree.bind(root, 3, "room", FacetAccess::LOOKUP), wait);
  // The first lookup may lose its waiter after serving the pin.
  // Resume only the exact handle on the same parent and term.
  f.tree.evict(child);
  reject(f.tree.bind(old, 8, "room", FacetAccess::LOOKUP, child), wait);
  auto restored = f.tree.bind(old, 7, "room", FacetAccess::LOOKUP, child).wait(wait);
  expect(restored == child && f.tree.current(child), "changed installed handle on restore");
  // A lease in doubt holds back the tree and leaves its handles attached.
  f.live = false;
  expect(!f.tree.current(child) && !f.tree.current(root) && f.tree.attached(child) && f.tree.attached(root),
      "detached a facet while the lease is in doubt");
  reject(f.tree.bind(old, 9, "late", FacetAccess::CREATE), wait);
  f.live = true;
  f.put(child);
  f.tree.evict(child);
  f.growth.evictDatabase(child->database);
  auto reopened = f.start(wait, old, 7, "room");
  expect(reopened->database == child->database && !f.tree.current(child) &&
      !f.tree.attached(child) && f.tree.current(reopened) && f.stored(reopened), "reused local handle identity");
  f.tree.remove(root, "room").wait(wait);
  expect(!f.tree.attached(old) && !f.tree.attached(reopened) && f.marked(old) && f.marked(child) &&
      !f.growth.localTenantBytes("tenant"), "explicit delete left a live descendant");
  auto fresh = f.start(wait, root, 42, "room");
  expect(fresh->database.number == 3 && !f.stored(fresh), "reused old number or image");
  reject(f.tree.bind(old, 7, "room", FacetAccess::CREATE), wait);
  holder.release();
  expect(!f.tree.current(fresh) && !f.tree.attached(fresh) && !f.tree.attached(root), "released tree still admitted work");
}

void clearSubtree(kj::WaitScope& wait) {
  TreeObjects store;
  ShardOpenings holder(shard, 4, term);
  TreeFixture f(store, holder);
  auto root = f.tree.root();
  auto parent = f.start(wait, root, 42, "selected");
  auto sibling = f.start(wait, root, 6, "sibling");
  auto child = f.start(wait, parent, 7, "leaf");
  auto grandchild = f.start(wait, child, 9, "deep");
  for (auto ref: {sibling, child, grandchild}) f.put(ref);
  f.tree.evict(grandchild);
  f.growth.evictDatabase(grandchild->database);
  store.sends.clear();
  auto gate = kj::newPromiseAndFulfiller<void>();
  f.onStop = [&] { return kj::mv(gate.promise); };
  auto clearing = f.tree.clear(parent, [&]() -> kj::Promise<ClearResult> {
    expect(f.marked(child) && f.marked(grandchild) && f.stopped == std::vector<uint32_t>{3, 4} &&
        f.growth.localTenantBytes("tenant") == 4096, "parent write overtook descendant settlement");
    return ClearResult::CONFIRMED;
  });
  expect(!clearing.poll(wait) && !f.tree.current(child) && f.tree.current(sibling) && f.tree.current(parent),
      "subtree was open during stop or sibling was fenced");
  reject(f.tree.bind(parent, 8, "new", FacetAccess::CREATE), wait);
  gate.fulfiller->fulfill();
  clearing.wait(wait);
  expect(store.sends == std::vector{key(FacetIntentKey{child->database, term}),
      key(FacetIntentKey{grandchild->database, term}), key(FacetKey{grandchild->database, true}),
      key(FacetKey{child->database, true})}, "did not request all descendants before marking");
  expect(f.marked(child) && f.marked(grandchild) && !f.marked(parent) && !f.marked(sibling) &&
      f.stored(sibling) && f.tree.current(sibling) && f.growth.localTenantBytes("tenant") == 4096,
      "wrong subtree or sibling charge");
  auto next = f.start(wait, parent, 7, "leaf");
  auto deep = f.start(wait, next, 9, "deep");
  expect(next->database.number > grandchild->database.number && deep->database.number > next->database.number &&
      !f.stored(next) && !f.stored(deep), "fresh names inherited storage");
}

// Rebuild the next owner's view from each durable prefix of a split
// clear. Carry over only bucket contents, never handles, cuts or holds.
void clearPrefixes(kj::WaitScope& wait) {
  constexpr Term prior{7};
  TreeObjects store;
  ShardOpenings holder(shard, 4, prior);
  TreeFixture first(store, holder, prior);
  auto root = first.tree.root();
  auto child = first.start(wait, root, 1, "child");
  auto leaf = first.start(wait, child, 2, "leaf");
  for (auto ref: {root, child, leaf}) first.put(ref);
  TreeObjects initial = store;
  store.sends.clear();
  auto gate = kj::newPromiseAndFulfiller<void>();
  store.delay = key(FacetIntentKey{leaf->database, prior});
  store.blocked = &gate.promise;
  auto pending = first.tree.beginClear(root);
  expect(!pending.poll(wait) && !first.marked(child) && !first.marked(leaf),
      "preflight passed an unanswered request");
  reject(first.tree.bind(root, 3, "new", FacetAccess::CREATE), wait);
  gate.fulfiller->fulfill();
  auto ticket = pending.wait(wait);
  reject(first.tree.bind(root, 3, "new", FacetAccess::CREATE), wait);
  expect(store.sends == std::vector{key(FacetIntentKey{child->database, prior}),
      key(FacetIntentKey{leaf->database, prior}), key(FacetKey{leaf->database, true}),
      key(FacetKey{child->database, true})}, "clear ticket preceded durable descendant deletion");
  store.images.erase(0);  // The ordinary parent write commits.
  first.tree.reconcile(ticket, ClearResult::CONFIRMED).wait(wait);

  for (size_t step = 0; step <= store.sends.size() + 1; ++step) {
    auto snapshot = initial;
    for (size_t i = 0; i < std::min(step, store.sends.size()); ++i) {
      auto& path = store.sends[i];
      snapshot.objects.emplace(path, store.objects.at(path));
    }
    if (step > store.sends.size()) snapshot.images.erase(0);
    ShardOpenings next(shard, 4, term);
    TreeFixture second(snapshot, next);
    auto parent = second.tree.root();
    if (step && !second.marked(child)) {
      reject(second.tree.bind(parent, 1, "child", FacetAccess::CREATE), wait);
      expect(second.marked(child) && second.marked(leaf), "successor missed a requested subtree");
    }
    auto reopened = second.start(wait, parent, 1, "child");
    auto deep = second.start(wait, reopened, 2, "leaf");
    expect(second.stored(parent) == (step <= store.sends.size()), "recovery changed the parent");
    expect(second.stored(reopened) == (step == 0) && second.stored(deep) == (step == 0),
        "reopened old data after a deletion request");
    if (step) expect(reopened->database.number > leaf->database.number &&
        deep->database.number > reopened->database.number, "successor reused a deleted number");
  }
}

void refusedClear(kj::WaitScope& wait) {
  TreeObjects store;
  ShardOpenings holder(shard, 4, term);
  TreeFixture f(store, holder);
  auto root = f.tree.root();
  auto child = f.start(wait, root, 3, "child");
  f.put(child);
  store.sends.clear();
  unsigned writes = 0;
  auto refuse = [&]() -> kj::Promise<ClearResult> { ++writes; return ClearResult::REFUSED; };
  f.busy = true;
  reject(f.tree.clear(root, refuse), wait);
  expect(!writes && f.tree.current(child), "cleared before stopping a busy child");
  f.busy = false;
  reject(f.tree.clear(root, refuse), wait);
  expect(writes == 1 && f.marked(child) && !f.stored(child) && !f.growth.localTenantBytes("tenant"),
      "refused write undid an irreversible deletion");
  auto fresh = f.start(wait, root, 3, "child");
  expect(fresh->database.number > child->database.number && !f.stored(fresh), "refusal revived a child");
  // The selected database is already empty, the only data is cold.
  f.put(fresh);
  f.tree.evict(fresh);
  f.growth.evictDatabase(fresh->database);
  auto held = f.tree.beginClear(root).wait(wait);
  expect(held && held == f.tree.clearing() && f.marked(fresh), "preflight skipped a cold child");
  reject(f.tree.bind(root, 3, "child", FacetAccess::CREATE), wait);
  f.tree.reconcile(held, ClearResult::CONFIRMED).wait(wait);
  expect(!f.stored(fresh) && !f.tree.clearing(), "empty root skipped a stored descendant");
}

void interruptedClear(kj::WaitScope& wait) {
  for (unsigned failure = 0; failure < 4; ++failure) {
    TreeObjects store;
    ShardOpenings holder(shard, 4, term);
    TreeFixture f(store, holder);
    auto root = f.tree.root();
    auto child = f.start(wait, root, 1, "child");
    f.put(child);
    unsigned writes = 0;
    auto clear = [&]() -> kj::Promise<ClearResult> { ++writes; return ClearResult::CONFIRMED; };
    store.sends.clear();
    if (failure == 0) store.uncertain = key(FacetIntentKey{child->database, term});
    if (failure == 1) {
      store.uncertain = key(FacetKey{child->database, true});
      store.landed = true;
    }
    if (failure == 2) f.failSettlement = true;
    if (failure == 3) f.latest = false;
    reject(f.tree.clear(root, clear), wait);
    expect(!writes && !f.tree.current(child) && !holder.answeredCut(child->database) &&
        holder.pendingFacets(object, term) && f.growth.localTenantBytes("tenant") == 4096 &&
        f.marked(child) == (failure == 1 || failure == 2), "uncertain deletion reopened or released credit");
    reject(f.tree.bind(root, 1, "child", FacetAccess::CREATE), wait);
    store.uncertain.clear();
    f.failSettlement = false;
    f.latest = true;
    f.tree.clear(root, clear).wait(wait);
    expect(writes == 1 && f.marked(child) && !holder.pendingFacets(object, term) && !f.growth.localTenantBytes("tenant") &&
        f.settled == std::vector<uint32_t>{1}, "retry did not finish exact deletion once");
  }
}

// A successor may have completed a parent's pending request before
// visiting the grandchild. Follow the original immutable lineage through
// that mark, without entering a different same-named branch.
void markedIntermediate(kj::WaitScope& wait) {
  TreeObjects store;
  ShardOpenings holder(shard, 4, term);
  TreeFixture f(store, holder);
  auto parent = f.start(wait, f.tree.root(), 1, "selected");
  auto other = f.start(wait, f.tree.root(), 2, "other");
  auto registerAt = [&](uint32_t id, uint32_t ancestor, std::string name) {
    store.objects.emplace(key(FacetKey{{object, id}, false}), encodeFacet({ancestor, name}, expected.format));
  };
  registerAt(3, 1, "branch");
  registerAt(4, 3, "leaf");
  registerAt(5, 2, "branch");
  registerAt(6, 5, "leaf");
  Database gone{object, 3}, leaf{object, 4}, sibling{object, 6};
  store.objects.emplace(key(FacetKey{gone, true}), body);
  store.objects.emplace(key(FacetIntentKey{leaf, 7}), body);
  store.images = {4, 6};
  f.tree.clear(parent, []() -> kj::Promise<ClearResult> { return ClearResult::CONFIRMED; }).wait(wait);
  expect(store.objects.contains(key(FacetKey{leaf, true})) && !store.objects.contains(key(FacetKey{sibling, true})) &&
      store.images == std::set<uint32_t>{6} && f.tree.current(other), "lost the path through a marked parent");
}

void lostClear(kj::WaitScope& wait) {
  TreeObjects store;
  ShardOpenings holder(shard, 4, term);
  TreeFixture f(store, holder);
  auto root = f.tree.root();
  auto child = f.start(wait, root, 1, "child");
  f.put(child);
  store.sends.clear();
  FacetTree<TreeObjects>::Attempt old;
  {
    auto pending = f.tree.clear(root, [&]() -> kj::Promise<ClearResult> {
      old = f.tree.clearing();
      return kj::NEVER_DONE;
    });
    expect(!pending.poll(wait) && old, "did not retain the original clear");
  }
  reject(f.tree.resume(), wait);
  expect(!holder.cutAnswered(child->database, term) && f.marked(child) && !f.stored(child),
      "kept a reusable cut while the parent write was uncertain");
  reject(f.tree.bind(root, 2, "other", FacetAccess::CREATE), wait);
  f.tree.reconcile(old, ClearResult::REFUSED).wait(wait);
  auto same = f.start(wait, root, 1, "child");
  expect(same->database != child->database && !f.stored(same), "lost reply revived the old child");
  f.put(same);
  reject(f.tree.clear(root, []() -> kj::Promise<ClearResult> { return ClearResult::UNKNOWN; }), wait);
  reject(f.tree.reconcile(old, ClearResult::CONFIRMED), wait);
  expect(f.marked(same) && f.tree.clearing(), "stale answer settled a new transaction");
  f.tree.reconcile(f.tree.clearing(), ClearResult::CONFIRMED).wait(wait);
  expect(f.marked(same) && !f.growth.localTenantBytes("tenant"), "confirmed clear still fenced");
}

void changedPartners(kj::WaitScope& wait) {
  TreeObjects store;
  ShardOpenings holder(shard, 4, term);
  TreeFixture f(store, holder);
  auto root = f.tree.root();
  auto child = f.start(wait, root, 1, "child");
  auto leaf = f.start(wait, child, 2, "leaf");
  auto gate = kj::newPromiseAndFulfiller<void>();
  store.blocked = &gate.promise;
  store.delay = key(FacetIntentKey{leaf->database, term});
  auto clear = f.tree.clear(root, []() -> kj::Promise<ClearResult> { return ClearResult::CONFIRMED; });
  expect(!clear.poll(wait) && !f.marked(child) && !f.marked(leaf), "mark overtook a pending request");
  Term next{9};
  holder.partnersChanged(term, next);
  gate.fulfiller->fulfill();
  reject(kj::mv(clear), wait);
  Local slot;
  slot.current = next;
  BucketOpenStore open(store, slot, child->database, next, expected,
      [](Term) -> kj::Promise<bool> { return true; }, holder);
  reject(open.beforeFirstCut(), wait);
  expect(!f.marked(child), "cold open completed one request ahead of the batch");
  TreeFixture replacement(store, holder, next);
  replacement.tree.resume().wait(wait);
  expect(f.marked(child) && f.marked(leaf) && store.objects.contains(key(FacetIntentKey{child->database, next})) &&
      store.objects.contains(key(FacetIntentKey{leaf->database, next})), "partner change forgot a closed number");
}

void coldCredit(kj::WaitScope& wait) {
  TreeObjects store;
  ShardOpenings holder(shard, 4, term);
  TreeFixture f(store, holder);
  f.growth.setDatabaseBytes(facet, 4096);
  f.growth.evictDatabase(facet);
  store.objects.emplace(key(FacetIntentKey{facet, 7}), body);
  reject(f.tree.reclaim(facet), wait);
  expect(f.growth.localTenantBytes("tenant") == 4096 && f.settled.empty(), "request alone released a charge");
  Local slot;
  BucketOpenStore open(store, slot, facet, term, expected,
      [](Term) -> kj::Promise<bool> { return true; }, holder);
  expect(open.beforeFirstCut().wait(wait) == FacetOpening::DELETED, "cold sibling was opened");
  f.failSettlement = true;
  reject(f.tree.reclaim(facet), wait);
  expect(f.growth.localTenantBytes("tenant") == 4096, "lost cold settlement released quota");
  f.failSettlement = false;
  f.tree.reclaim(facet).wait(wait);
  expect(!f.growth.localTenantBytes("tenant"), "permanent cold mark retained the charge");
}

void successorSubtree(kj::WaitScope& wait) {
  constexpr Term prior{7};
  for (bool alreadyMarked: {false, true}) {
    TreeObjects store;
    ShardOpenings old(shard, 4, prior);
    TreeFixture first(store, old, prior);
    auto parent = first.start(wait, first.tree.root(), 1, "branch");
    auto child = first.start(wait, parent, 2, "child");
    first.put(parent);
    first.put(child);
    first.latest = false;
    reject(first.tree.remove(first.tree.root(), "branch"), wait);
    expect(store.objects.contains(key(FacetIntentKey{parent->database, prior})) &&
        store.objects.contains(key(FacetIntentKey{child->database, prior})) &&
        !first.marked(parent) && !first.marked(child), "did not interrupt before both marks");
    old.release();
    ShardOpenings next(shard, 4, term);
    TreeFixture second(store, next);
    auto root = second.tree.root();
    if (alreadyMarked) {
      store.objects.emplace(key(FacetKey{parent->database, true}), body);
    } else {
      reject(second.tree.bind(root, 1, "branch", FacetAccess::LOOKUP), wait);
      expect(second.marked(parent) && second.marked(child), "opening parent stranded a requested descendant");
    }
    second.tree.remove(root, "branch").wait(wait);
    expect(second.marked(child) && !second.stored(child), "retry skipped child of marked parent");
    second.sizes.prepare().wait(wait);
    expect(second.sizes.prepared(root->database), "cold size walk still blocked");
  }
}

void successorSettlement(kj::WaitScope& wait) {
  for (bool probe: {false, true}) {
    TreeObjects store;
    ShardOpenings holder(shard, 4, term);
    TreeFixture f(store, holder);
    auto p = f.tree.root();
    store.objects.emplace(key(FacetKey{facet, false}), encodeFacet({0, "lost"}, expected.format));
    store.objects.emplace(key(FacetIntentKey{facet, 7}), body);
    f.growth.loadVerifiedObject(object, {{0, 0}, {facet.number, 4096}});
    if (probe) store.lostProbe = key(FacetKey{facet, true});
    else f.failSettlement = true;
    reject(f.tree.bind(p, 1, "lost", FacetAccess::CREATE), wait);
    expect(store.objects.contains(key(FacetKey{facet, true})) && f.growth.localTenantBytes("tenant") == 4096,
        "missing permanent mark or early settlement");
    reject(f.tree.bind(p, 1, "lost", FacetAccess::CREATE), wait);
    store.lostProbe.clear();
    f.failSettlement = false;
    f.tree.resume().wait(wait);
    f.tree.resume().wait(wait);
    f.sizes.prepare().wait(wait);
    expect(f.settled == std::vector<uint32_t>{facet.number} && !f.growth.localTenantBytes("tenant") &&
        f.sizes.prepared(root), "failed first-open settlement was forgotten");
    expect(f.start(wait, p, 1, "lost")->database.number > facet.number, "old number reused");
  }
}

void failedSuccessorPin(kj::WaitScope& wait) {
  TreeObjects store;
  ShardOpenings holder(shard, 4, term);
  TreeFixture f(store, holder);
  auto p = f.tree.root();
  store.objects.emplace(key(FacetKey{facet, false}), encodeFacet({0, "old"}, expected.format));
  store.objects.emplace(key(FacetIntentKey{facet, 7}), body);
  f.growth.setDatabaseBytes(facet, 4096);
  f.growth.evictDatabase(facet);
  Object neighbor{object.namespaceId, std::string(64, 'c')};
  f.growth.loadVerifiedObject(neighbor, {{0, 4096}});
  f.growth.absorbIdleColdObjects("tenant");
  reject(f.tree.bind(p, 1, "old", FacetAccess::CREATE), wait);
  auto pending = holder.pendingFacets(object, term);
  expect(store.objects.contains(key(FacetKey{facet, true})) && pending && pending->sealed == facet &&
      !pending->pin && f.growth.objectBytes(object) == 4096, "failed pin forgot first-open settlement");
  reject(f.tree.bind(p, 1, "old", FacetAccess::CREATE), wait);
  reject(f.tree.resume(), wait);
  expect(f.settled.empty() && f.growth.localTenantBytes("tenant") == 8192,
      "settled before verification recovered");

  // Independent recovery proves the only surviving image is the empty
  // root. The evicted page remains charged until its own settlement.
  auto hooks = f.accounting();
  auto image = hooks.cold(root, term).wait(wait);
  expect(hooks.facets(object).wait(wait).empty() && image.charge().has_value(), "incomplete recovery");
  f.growth.loadVerifiedObject(object, {{0, image.charge()->currentBytes}});
  f.tree.resume().wait(wait);
  f.tree.resume().wait(wait);
  f.sizes.prepare().wait(wait);
  expect(f.settled == std::vector<uint32_t>{facet.number} && f.sizes.prepared(root) &&
      !f.growth.objectBytes(object) && f.growth.absorbedColdTenantBytes("tenant") == 4096 &&
      f.growth.localTenantBytes("tenant") == 4096, "wrong credit after pin retry");
  expect(f.start(wait, p, 1, "old")->database.number > facet.number, "reused settled number");
}

void pinnedDeletion(kj::WaitScope& wait) {
  for (bool absorbed: {false, true}) {
    TreeObjects store;
    ShardOpenings holder(shard, 4, term);
    TreeFixture f(store, holder);
    auto p = f.tree.root();
    auto child = f.start(wait, p, 1, "child");
    f.tree.evict(child);
    f.growth.loadVerifiedObject(object, {{0, 0}, {child->database.number, 4096}});
    if (absorbed) {
      f.debit.emplace(f.growth, object, ColdDebit::Bytes{{0, 0}, {child->database.number, 4096}});
      f.growth.absorbIdleColdObjects("tenant");
      expect(f.growth.absorbedColdTenantBytes("tenant") == 4096, "did not absorb evicted charge");
    }
    auto gate = kj::newPromiseAndFulfiller<void>();
    f.onSettle = [&] { return kj::mv(gate.promise); };
    auto pending = f.tree.remove(p, "child");
    expect(!pending.poll(wait) && f.marked(child), "not waiting for settlement");
    f.growth.absorbIdleColdObjects("tenant");
    expect(!f.growth.absorbedColdTenantBytes("tenant") && f.growth.objectBytes(object) == 4096,
        "unsettled object folded into namespace");
    gate.fulfiller->fulfill();
    pending.wait(wait);
    f.sizes.prepare().wait(wait);
    expect(!f.growth.localTenantBytes("tenant") && f.sizes.prepared(root), "deletion credit wedged");
  }
}

void partialStop(kj::WaitScope& wait) {
  for (bool cancel: {false, true}) {
    TreeObjects store;
    ShardOpenings holder(shard, 4, term);
    TreeFixture f(store, holder);
    auto p = f.tree.root();
    auto active = f.start(wait, p, 1, "active");
    auto stopped = f.start(wait, p, 2, "stopped");
    f.put(stopped);
    store.sends.clear();
    f.onDetach = [cancel]() -> kj::Promise<void> {
      KJ_REQUIRE(cancel, "next writer refused stop");
      return kj::NEVER_DONE;
    };
    {
      auto pending = f.tree.clear(p, []() -> kj::Promise<ClearResult> { return ClearResult::CONFIRMED; });
      if (cancel) expect(!pending.poll(wait), "stop should wait");
      else reject(kj::mv(pending), wait);
    }
    expect(!f.tree.current(stopped) && f.tree.current(active) && store.sends.empty(),
        "partial stop revived stale writer or detached survivor");
    auto reopened = f.start(wait, p, 2, "stopped");
    expect(reopened != stopped && reopened->database == stopped->database && f.stored(reopened),
        "stopped writer was not reopened");
  }
}

void leaseDuringLatest(kj::WaitScope& wait) {
  TreeObjects store;
  ShardOpenings holder(shard, 4, term);
  TreeFixture f(store, holder);
  auto p = f.tree.root();
  auto child = f.start(wait, p, 1, "child");
  auto gate = kj::newPromiseAndFulfiller<void>();
  f.onLatest = [&] { return kj::mv(gate.promise); };
  auto pending = f.tree.remove(p, "child");
  expect(!pending.poll(wait) && store.objects.contains(key(FacetIntentKey{child->database, term})),
      "latest check not held after request");
  holder.release();
  gate.fulfiller->fulfill();
  reject(kj::mv(pending), wait);
  expect(!f.marked(child) && f.settled.empty(), "marked after lease loss");
}

void lateDelete(kj::WaitScope& wait) {
  constexpr Term prior{7};
  for (bool mark: {false, true}) {
    TreeObjects store;
    ShardOpenings old(shard, 4, prior);
    TreeFixture first(store, old, prior);
    auto parent = first.tree.root();
    auto child = first.start(wait, parent, 7, "child");
    first.put(child);
    auto db = child->database;
    auto gate = kj::newPromiseAndFulfiller<void>();
    store.delay = mark ? key(FacetKey{db, true}) : key(FacetIntentKey{db, prior});
    store.blocked = &gate.promise;
    auto pending = first.tree.remove(parent, "child");
    expect(!pending.poll(wait) && !first.tree.current(child) && !old.answeredCut(db), "late PUT did not fence");
    old.release();
    ShardOpenings next(shard, 4, term);
    TreeFixture second(store, next);
    auto root = second.tree.root();
    if (mark) {
      second.growth.setDatabaseBytes(db, 4096);
      second.growth.evictDatabase(db);
      reject(second.tree.bind(root, 1, "child", FacetAccess::CREATE), wait);
      expect(store.objects.contains(key(FacetIntentKey{db, term})) && second.marked(child) &&
          !next.answeredCut(db) && !second.growth.localTenantBytes("tenant") && !second.stored(child),
          "successor served or kept charging a requested deletion");
    }
    auto opened = second.start(wait, root, 1, "child");
    expect(mark ? opened->database.number > db.number : opened->database == db, "wrong successor number");
    second.put(opened);
    gate.fulfiller->fulfill();
    reject(kj::mv(pending), wait);
    expect(second.tree.current(opened) && second.stored(opened) && !second.marked(opened) &&
        next.cutAnswered(opened->database, term) && second.marked(child) == mark &&
        store.objects.contains(key(FacetIntentKey{db, prior})), "late owner destroyed the successor");
  }
}

}  // namespace

int main() {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  receiptEviction();
  liveHandles(wait);
  clearPrefixes(wait);
  clearSubtree(wait);
  refusedClear(wait);
  interruptedClear(wait);
  markedIntermediate(wait);
  lostClear(wait);
  changedPartners(wait);
  coldCredit(wait);
  lateDelete(wait);
  successorSubtree(wait);
  successorSettlement(wait);
  failedSuccessorPin(wait);
  pinnedDeletion(wait);
  partialStop(wait);
  leaseDuringLatest(wait);
  listing(wait);
  progress(wait);
  deletion(wait);
  cuts(wait);
  authority(wait);
  movingDirectory(wait);
  stagedOpen(wait);
  lostOpen(wait);
  outstandingCut(wait);
  facetGate(wait);
  reacquire(wait);
}
