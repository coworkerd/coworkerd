#include "bucket-open.h"
#include "test-listing-progress.h"

#include <stdexcept>

namespace {
using namespace coworkerd;
using namespace coworkerd::data;

const Object object{std::string(64, 'a'), std::string(64, 'b')};
const Database root{object, 0}, facet{object, 4};
const Term term{1, 8};
const File first{File::CUT, 1, 1, term}, linked{File::CUT, 9, 9, term, Term{1, 7}};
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
    return candidate == term ? sent : std::nullopt;
  }
  void rememberCut(File file) override { sent = file; }
  void acknowledgeCut(File) override { KJ_FAIL_REQUIRE("unexpected acknowledgement"); }
  bool continuousSinceCut() const override { return false; }
  std::optional<LocalPosition> recorded() override { return std::nullopt; }
  bool truncateAndVerify(LocalPosition) override { return false; }
  void reset() override { KJ_FAIL_REQUIRE("unexpected reset"); }
  kj::Promise<Verification> apply(FileKey, const ltx::Codec&) override { KJ_FAIL_REQUIRE("unexpected apply"); }
  void save(LocalPosition) override { KJ_FAIL_REQUIRE("unexpected save"); }
  void serve() override { KJ_FAIL_REQUIRE("unexpected serve"); }
};

struct Store {
  unsigned lists = 0, probes = 0;
  std::string prefix, cursor, probe;
  ObjectListingPage page;
  bool deleted = false, lost = false;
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
  kj::Promise<bool> exists(std::string path) {
    ++probes;
    probe = std::move(path);
    co_await reply();
    co_return deleted;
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
  BucketOpenStore<Store, TestListingProgress> open(store, local, root, term, expected);
  auto prefix = databasePrefix(root);
  auto name = key(FileKey{root, first});
  auto invalid = prefix + "cut/0000000000000001-00000001-0000000000000008-00000001-0000000000000007";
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
  BucketOpenStore<Store, TestListingProgress> open(store, local, root, term, expected);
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
  BucketOpenStore<Store, TestListingProgress> open(store, local, facet, term, expected);
  FacetKey mark{facet, true};
  expect(!open.facetDeleted(mark).wait(wait) && store.probe == key(mark), "wrong facet mark");
  store.deleted = true;
  expect(open.facetDeleted(mark).wait(wait), "ignored a new deletion mark");
  reject(open.facetDeleted({facet, false}), wait);
  reject(open.facetDeleted({{object, 7}, true}), wait);
  expect(store.probes == 2, "probed a registry entry instead of this facet's mark");
}

void cuts(kj::WaitScope& wait) {
  Store store;
  Local local;
  BucketOpenStore<Store, TestListingProgress> open(store, local, facet, term, expected);
  FileKey cut{facet, linked};
  reject(open.createCutOnce(cut), wait);
  for (File bad: {File{File::SMALL_LOG, 1, 1, term}, File{File::CUT, 1, 1, {1, 7}},
                  File{File::CUT, 1, 1, term, Term{1, 7}}}) {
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
  different.file.previousCut = Term{1, 6};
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
  BucketOpenStore<Store, TestListingProgress> open(store, local, facet, term, expected);
  auto exercise = [&] {
    reject(open.list(facet, ""), wait);
    reject(open.facetDeleted({facet, true}), wait);
    reject(open.createCutOnce({facet, first}), wait);
  };
  local.current = {1, 9};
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
  local.current = {1, 9};
  gate.fulfiller->fulfill();
  reject(kj::mv(page), wait);
  reject(kj::mv(deleted), wait);
  reject(kj::mv(created), wait);
}
}  // namespace

int main() {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  listing(wait);
  progress(wait);
  deletion(wait);
  cuts(wait);
  authority(wait);
}
