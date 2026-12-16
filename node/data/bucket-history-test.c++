#include "test-bucket-replay.h"
#include "test-listing-progress.h"

#include <numeric>
#include <stdexcept>

namespace {
using namespace coworkerd;
using namespace coworkerd::data;

const Database db{{std::string(64, 'a'), std::string(64, 'b')}, 3};
constexpr Term first{1, 1}, next{1, 2};
const File snapshot{File::SNAPSHOT, 1, 2, first};
const File overlap{File::SMALL_LOG, 2, 3, first};
const File last{File::SMALL_LOG, 4, 4, next};
const File late{File::SMALL_LOG, 3, 4, first};
const File cut{File::CUT, 4, 4, next, first};

void expect(bool ok, const char* message) {
  if (!ok) throw std::runtime_error(message);
}

template <class Action>
void reject(Action action) {
  try { action(); } catch (const kj::Exception&) { return; }
  throw std::runtime_error("accepted invalid history");
}

ListedObject listed(File file) {
  return {key(FileKey{db, file}), 10, "\"listed\"", 2};
}

struct Files {
  std::vector<ListedObject> items{listed(snapshot), listed(overlap), listed(last), listed(late),
      listed(cut), listed({File::CUT, 1, 1, first}), {databasePrefix(db) + "unknown"}};
  unsigned scans = 0, probes = 0, pages = 0;
  std::vector<File> opened;
  bool changed = false, unstable = false, cycle = false, partial = false, fillGap = false;
  unsigned deletedAt = 0, uncertainAt = 0;

  kj::Promise<ObjectResponse> get(std::string name) {
    expect(name == key(FacetKey{db, true}), "wrong permanent mark");
    if (++probes == deletedAt) co_return ObjectResponse{200, "{}"};
    if (probes == uncertainAt) co_return ObjectResponse{404, "<Error><Code>NoSuchBucket</Code></Error>"};
    co_return ObjectResponse{404, "<Error><Code>NoSuchKey</Code></Error>"};
  }
  kj::Promise<ObjectListingPage> listPage(std::string prefix, uint32_t, std::string cursor) {
    expect(prefix == databasePrefix(db), "wrong listing prefix");
    if (cursor.empty()) {
      ++scans;
      if (fillGap && scans == 3) items.push_back(listed(overlap));
      std::ranges::sort(items, {}, &ListedObject::key);
    }
    auto from = cursor.empty() ? 0 : std::stoul(cursor);
    auto limit = items.size() - (unstable && scans == 2);
    auto to = std::min(limit, from + (scans == 1 ? 2 : 1));
    ObjectListingPage page;
    page.dateUnixMs = 100 + ++pages;
    page.objects.assign(items.begin() + from, items.begin() + to);
    if (to < limit) page.nextToken = std::to_string(to);
    if (cycle && pages == 3) page.nextToken = "2";
    if (partial) page.commonPrefixes.push_back(prefix + "cut/");
    return page;
  }
  kj::Promise<ObjectResponse> getRange(std::string path, uint64_t offset, uint64_t size,
      std::string tag) {
    expect(tag == "\"listed\"" && size == 1 && offset < 2, "unpinned range");
    auto parsed = std::get<FileKey>(parseKey(path).value());
    expect(parsed.database == db, "read a different database");
    auto file = parsed.file;
    if (!offset) opened.push_back(file);
    char id = file == snapshot ? 's' : file == overlap ? 'o' : file == last ? 'l' : '?';
    return ObjectResponse{206, std::string(1, id), 0, 0, changed && offset ? "\"new\"" : tag};
  }
};

struct Codec final: ltx::Codec {
  bool badPre = false, badPost = false, badRange = false;
  bool newSize = false, missingPage = false;
  ltx::Format outputFormat() const override { return {3, 0}; }
  ltx::Metadata read(uint64_t size, const ltx::ReadRange& range, const ltx::Page& page) const override {
    auto bytes = range(0, 1);
    expect(size == 2 && bytes == range(1, 1), "invalid byte ranges");
    auto emit = [&](uint32_t n, char value) { page(n, std::string(512, value)); };
    ltx::Metadata m{};
    m.header.pageSize = 512;
    m.header.pageCount = 2;
    if (bytes == "s") {
      emit(1, 'a');
      emit(2, 'b');
      m.header.first = 1;
      m.header.last = badRange ? 1 : 2;
      m.trailer.postChecksum = 'a' + 'b';
    } else if (bytes == "o") {
      emit(1, 'c');
      m.header.first = 2;
      m.header.last = 3;
      m.header.preChecksum = 42;  // overlap
      m.trailer.postChecksum = 'c' + 'b' + badPost;
    } else {
      expect(bytes == "l", "read an excluded file");
      if (newSize) {
        m.header.pageSize = 1024;
        page(1, std::string(1024, 'd'));
        // Same contents as before resizing. Padding an old page could
        // fool this checksum, so require a fresh image even for page 2.
        if (!missingPage) page(2, std::string(1024, 'b'));
      } else {
        emit(1, 'd');
        m.header.pageCount = 1;
      }
      m.header.first = m.header.last = 4;
      // Preserve a matching join even when the preceding trailer lies.
      // Only the independently computed intermediate checksum can catch it.
      m.header.preChecksum = 'c' + 'b' + badPost + badPre;
      m.trailer.postChecksum = newSize ? 'd' + 'b' : 'd';
    }
    return m;
  }
  ltx::Trailer write(const ltx::Header&, uint64_t, const ltx::Pages&, const ltx::Chunk&) const override {
    KJ_FAIL_REQUIRE("reader attempted publication");
  }
};

struct Sums final: ltx::Checksums {
  uint64_t pageChecksum(uint32_t, std::string_view page) const override { return page.front(); }
  uint64_t databaseChecksum(uint32_t, std::span<const uint64_t> values) const override {
    return std::accumulate(values.begin(), values.end(), uint64_t{0});
  }
  uint64_t replacePage(uint64_t, uint64_t, uint64_t) const override {
    KJ_FAIL_REQUIRE("expected full image verification");
  }
};

void replay(kj::WaitScope& wait) {
  Sums sums;
  auto read = [&](Files& files, const Codec& codec) {
    return test::replayDatabase<Files, TestListingProgress>(files, db, codec, sums, wait);
  };
  Files files;
  TestListingProgress::calls = 0;
  auto result = read(files, Codec{});
  auto& plan = result.history.plan();
  expect(files.scans == 2 && files.pages == TestListingProgress::calls && files.probes == 2 &&
      result.listing.size() == files.items.size() && result.listing.back().key.ends_with("unknown") &&
      result.listing.front().pageDateUnixMs == 105 && result.listing.back().pageDateUnixMs == 111,
      "lost capture or page clocks");
  expect(files.opened == std::vector{snapshot, overlap, last} && plan.through == 4 &&
      plan.cutChain.size() == 2 && plan.excluded.size() == 1 && plan.excluded[0].file == late &&
      result.history.checksum() == 'd' && result.pages == std::vector{std::string(512, 'd')},
      "wrong selected history or staged image");

  for (bool gap: {false, true}) {
    Files moving;
    moving.unstable = !gap;  // A/B/A/A, including the unknown name.
    if (gap) {
      moving.items.erase(moving.items.begin() + 1);
      moving.fillGap = true;  // A/A with a gap, then B/B.
    }
    auto stable = read(moving, Codec{});
    expect(moving.scans == 4 && moving.opened == files.opened && stable.history.checksum() == 'd' &&
        stable.listing.back().pageDateUnixMs == 100 + moving.pages, "missed the last agreeing scan");
  }

  Files changed;
  Codec resized;
  resized.newSize = true;
  auto replacement = read(changed, resized);
  expect(replacement.pageSize == 1024 && replacement.history.checksum() == 'd' + 'b' &&
      replacement.pages == std::vector{std::string(1024, 'd'), std::string(1024, 'b')},
      "did not replace the old page layout");

  auto refuse = [&](auto prepare) {
    Files faulty;
    Codec codec;
    prepare(faulty, codec);
    reject([&] { read(faulty, codec); });
    return faulty;
  };
  refuse([](auto&, auto& codec) { codec.newSize = codec.missingPage = true; });
  refuse([](auto&, auto& codec) { codec.newSize = codec.badPre = true; });
  refuse([](auto&, auto& codec) { codec.badPre = true; });
  refuse([](auto&, auto& codec) { codec.badPost = true; });
  refuse([](auto&, auto& codec) { codec.badRange = true; });
  refuse([](auto& f, auto&) { f.items.front().etag = "W/\"weak\""; });
  refuse([](auto& f, auto&) { f.changed = true; });
  refuse([](auto& f, auto&) { f.partial = true; });
  refuse([](auto& f, auto&) { f.items.push_back(f.items.front()); });
  refuse([](auto& f, auto&) { f.items.front().key = "outside"; });
  auto loop = refuse([](auto& f, auto&) { f.cycle = true; });
  expect(loop.pages == 3 && loop.opened.empty(), "advanced beyond a repeated token");
  auto gap = refuse([](auto& f, auto&) { f.items.erase(f.items.begin() + 1); });
  expect(gap.scans == 3 && gap.opened.empty(), "did not rescan a gap");
  auto duplicate = refuse([](auto& f, auto&) { f.items.push_back(listed({File::CUT, 3, 3, next})); });
  expect(duplicate.scans == 2 && duplicate.opened.empty(), "treated duplicate cut as a gap");
  auto missing = refuse([](auto& f, auto&) { f.uncertainAt = 1; });
  auto vanished = refuse([](auto& f, auto&) { f.uncertainAt = 2; });
  expect(!missing.scans && vanished.opened.size() == 3, "accepted an uncertain facet before or after replay");
  auto before = refuse([](auto& f, auto&) { f.deletedAt = 1; });
  auto after = refuse([](auto& f, auto&) { f.deletedAt = 2; });
  expect(!before.scans && after.opened.size() == 3, "wrong deletion checks");
}

void coverage() {
  ListedFile victim{{File::SMALL_LOG, 64, 65, first}, 1, 500};
  ListedFile left{{File::MERGED_LOG, 1, 64, first}, 10, 109};
  ListedFile right{{File::MERGED_LOG, 65, 100, first}, 20, 120};
  auto page = std::span(&victim, 1);
  for (auto age: {Retention::KEPT, Retention::EXPIRED, Retention::UNKNOWN}) {
    CoverageState state{};
    state.retentionMs = 100;
    state.replacements = ReplacementFiles::forPage(page);
    left.pageDateUnixMs = age == Retention::KEPT ? 109 : age == Retention::EXPIRED ? 110 : 0;
    do {
      state.replacements.push_back(right);
      state.replacements.push_back(left);
    } while (state.repeat(page, next));
    auto proofs = bucketReadRules().coveredFiles(page, next, state);
    expect(proofs.size() == 1 && proofs.front().range == age &&
        proofs.front().endpoint == Retention::EXPIRED && proofs.front().contributors.size() == 2 &&
        proofs.front().contributors[0].pageDateUnixMs == left.pageDateUnixMs,
        "replaced a contributor's clock or used endpoint expiry for removal");
  }
}

void incompleteResize() {
  std::vector<ListedObject> capture{listed(snapshot), listed(overlap)};
  std::ranges::sort(capture, {}, &ListedObject::key);
  auto result = VerifiedHistory::resolve(db, capture, [&](const FileKey& id, const ListedObject&) {
    if (id.file == snapshot) return AppliedFile{{true, 0, 42, 42}, 512, 2, 2};
    // A file-level verifier reports matching checksums even though this
    // overlap supplied just one of the two new-size pages.
    return AppliedFile{{true, 42, 43, 43}, 1024, 2, 1};
  });
  auto failure = std::get_if<ReadFailure>(&result);
  expect(failure && failure->reason == ReadFailure::INVALID_FILE && failure->through == 2 &&
      failure->file == overlap, "accepted a partial image at an overlapping join");
}

void pinSelected() {
  auto item = listed(snapshot);
  item.etag = "listed";  // S1 returns the opaque LIST token without quotes.
  std::vector<ListedObject> capture{item};
  unsigned heads = 0;
  auto verify = [&](std::optional<ListedObject> head) {
    return VerifiedHistory::resolve(db, capture, [&](const FileKey&, const ListedObject& pinned) {
      expect(pinned.etag == "\"listed\"" && pinned.size == 2 && pinned.lastModifiedUnixMs == 10,
          "changed LIST clock or unpinned selected file");
      return AppliedFile{{true, 0, 42, 42}, 512, 1, 1};
    }, [&](const std::string& name) {
      ++heads;
      expect(name == item.key, "probed a different file");
      return head;
    });
  };
  auto matched = listed(snapshot);
  matched.lastModifiedUnixMs = 11;
  // A matching HEAD cannot supply either field if LIST omitted it.
  capture.front().etag.clear();
  reject([&] { verify(matched); });
  capture.front() = item;
  capture.front().size = 0;
  reject([&] { verify(matched); });
  expect(!heads, "asked HEAD to complete a selected LIST row");
  capture.front() = item;
  expect(std::get<VerifiedHistory>(verify(matched)).checksum() == 42 &&
      capture.front().etag == "listed", "changed original directory");
  reject([&] { verify({}); });
  reject([&] { verify(listed(overlap)); });
  for (const auto& tag: {"listed", "W/\"listed\"", "\"different\""}) {
    auto bad = matched;
    bad.etag = tag;
    reject([&] { verify(bad); });
  }
  ++matched.size;
  reject([&] { verify(matched); });
}

void repeatCapture() {
  // Irregular widths fill the compact record window. The final merged
  // file covers every small log, so only one file needs to be read.
  std::vector<ListedObject> capture;
  uint64_t end = 0;
  for (size_t i = 0; i < MAX_PLANNING_RECORDS; ++i) {
    auto start = end + 1;
    end = start + i % 2;
    capture.push_back(listed({File::SMALL_LOG, start, end, first}));
  }
  File merge{File::MERGED_LOG, 1, end, first};
  capture.push_back(listed(merge));
  unsigned calls = 0;
  auto result = VerifiedHistory::resolve(db, capture, [&](const FileKey& id, const ListedObject&) {
    expect(id.file == merge, "lost the merge on a repeated planning pass");
    ++calls;
    return AppliedFile{{true, 0, 42, 42}, 512, 1, 1};
  });
  expect(calls == 1 && std::get<VerifiedHistory>(result).plan().through == end,
      "incomplete capture at the planning window");
}
}  // namespace

int main() {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  replay(wait);
  coverage();
  incompleteResize();
  pinSelected();
  repeatCapture();
}
