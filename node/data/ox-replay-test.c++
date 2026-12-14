#include "commit-publication.h"
#include "recovered-position.h"
#include "test-bucket-replay.h"

#include <array>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <map>
#include <stdexcept>
#include <utility>
#include <vector>

namespace {
using namespace coworkerd;
using namespace coworkerd::data;

const Database db{{std::string(64, 'a'), std::string(64, 'b')}, 0};
constexpr Term first{WRITE_GENERATION, 1}, next{WRITE_GENERATION, 2};

void expect(bool ok, const char* why) {
  if (!ok) throw std::runtime_error(why);
}

void invalid(auto action) {
  try { action(); } catch (const std::invalid_argument&) { return; }
  throw std::runtime_error("accepted an unverified position");
}

struct Store {
  std::map<std::string, std::string> files;
  unsigned scans = 0;
  kj::Promise<bool> exists(std::string) { KJ_FAIL_REQUIRE("unexpected root deletion check"); }
  kj::Promise<ObjectListingPage> listPage(std::string prefix, uint32_t, std::string cursor) {
    expect(prefix == databasePrefix(db), "unrelated prefix");
    if (cursor.empty()) ++scans;
    auto it = cursor.empty() ? files.begin() : files.find(cursor);
    expect(it != files.end(), "wrong continuation");
    ObjectListingPage page;
    page.dateUnixMs = 100;
    page.objects.push_back({it->first, 10, "\"pin\"", it->second.size()});
    if (++it != files.end()) page.nextToken = it->first;
    return page;
  }
  kj::Promise<ObjectResponse> getRange(std::string name, uint64_t at, uint64_t size, std::string etag) {
    expect(etag == "\"pin\"" && size && !files.at(name).empty(), "unselected or unpinned read");
    return ObjectResponse{206, files.at(name).substr(at, size), 0, 0, etag};
  }
};

void open(const std::filesystem::path& samples, kj::WaitScope& wait) {
  Store store;
  auto add = [&](File file, const char* name) {
    std::ifstream input(samples / name, std::ios::binary);
    expect(input.good(), "missing reference LTX");
    store.files[key(FileKey{db, file})] = std::string(std::istreambuf_iterator<char>(input), {});
  };
  add({File::SNAPSHOT, 1, 1, first}, "snapshot.ltx");
  add({File::SMALL_LOG, 2, 3, first}, "log.ltx");
  store.files[key(FileKey{db, {File::CUT, 1, 1, first}})] = {};
  store.files[key(FileKey{db, {File::CUT, 4, 4, next, first}})] = {};
  store.files[key(FileKey{db, {File::SMALL_LOG, 4, 4, first}})] = {};  // excluded late PUT

  auto image = test::replayDatabase(store, db, wait);
  std::string a(512, 'A'), c(512, 0);
  for (unsigned i = 0; i < c.size(); ++i) c[i] = char(i * i >> 3);
  expect(store.scans == 2 && image.history.plan().through == 3 && image.pageSize == 512 &&
      image.pages == std::vector{a, c}, "wrong selected reference history");
  LocalPosition position{next, image.history.plan().through, image.history.checksum()};
  unsigned scans = 0;
  auto pinned = [&](const ltx::Page& page) {
    ++scans;
    page(1, image.pages[0]);
    page(2, image.pages[1]);
  };
  const auto& sums = ltx::checksums();
  std::vector slots{sums.pageChecksum(1, a), sums.pageChecksum(2, c)};
  auto check = [&](ltx::Sidecar cache) {
    scans = 0;
    auto result = recoverImage(position, 512, 2, pinned, std::move(cache));
    expect(scans && result.sidecar.pageSize == 512 && result.sidecar.checksums == slots &&
        result.database.through == 3 && result.database.checksum == position.checksum,
        "unverified owner handoff");
  };
  check({512, slots});
  expect(scans == 1, "rescanned a verified cache");
  check({4096, slots});
  check({512, {}});
  ltx::Sidecar swapped{512, {sums.pageChecksum(1, c), sums.pageChecksum(2, a)}};
  expect(swapped.checksums != slots && sums.databaseChecksum(512, swapped.checksums) == position.checksum,
      "control needs an equal aggregate with different slots");
  check(swapped);
  auto missing = recoverImage(position, 512, 2, pinned);
  expect(missing.sidecar.checksums == slots && missing.database.pageSize == 512 &&
      missing.database.pageCount == 2, "failed to rebuild missing cache");
  invalid([&] { recoverImage(position, 512, 2, {}, swapped); });
  auto damaged = position;
  damaged.checksum ^= 1;
  invalid([&] { recoverImage(damaged, 512, 2, pinned); });

  // The first successor commit shrinks the image. Bound the very codec
  // that writes the file and replay both terms through the ordinary planner.
  std::string body;
  auto format = ltx::codec().outputFormat();
  std::array finalSlots{slots.front()};
  auto post = sums.databaseChecksum(512, finalSlots);
  ltx::codec().write({format.version, format.flags, 512, 1, 4, 4, position.checksum, 1000}, post,
      [&](const ltx::Page& page) { page(1, a); },
      [&](std::string_view chunk) { body.append(chunk); });
  auto bound = commitPublication(512, 24 + 512, ltxBlockEncoder(68ull << 20));
  expect(bound && body.size() <= bound->encodedBytes && bound->singleRequestBytes == (68ull << 20),
      "writer not covered by admission bound");
  store.files[key(FileKey{db, {File::SMALL_LOG, 4, 4, next}})] = std::move(body);
  auto after = test::replayDatabase(store, db, wait);
  expect(after.history.plan().through == 4 && after.history.checksum() == post &&
      after.pages == std::vector{a}, "cut admitted predecessor or lost shrink");
}

void empty(kj::WaitScope& wait) {
  Store store;
  constexpr uint32_t size = 4096;
  constexpr uint64_t emptySum = uint64_t{1} << 63;
  auto pinned = [](const ltx::Page&) {};
  auto before = recoverImage({first, 0, 0}, size, 0, pinned);
  expect(!before.database.through && !before.database.checksum && before.sidecar.pageSize == size &&
      before.sidecar.checksums.empty(), "changed initial checksum");
  invalid([&] { recoverImage({first, 0, emptySum}, size, 0, pinned); });

  // Use both recovered pre-checksums in real files. The old term writes
  // a page and then truncates to zero. The next term grows it again.
  const auto& sums = ltx::checksums();
  const auto& codec = ltx::codec();
  const auto format = codec.outputFormat();
  auto append = [&](File file, uint64_t pre, const std::string& data) {
    auto count = data.empty() ? 0u : 1u;
    std::vector<uint64_t> slots;
    if (count) slots.push_back(sums.pageChecksum(1, data));
    auto post = sums.databaseChecksum(size, slots);
    auto& body = store.files[key(FileKey{db, file})];
    codec.write({format.version, format.flags, size, count, file.start, file.end, pre, 1000}, post,
        [&](const ltx::Page& page) { if (count) page(1, data); },
        [&](std::string_view chunk) { body.append(chunk); });
    return post;
  };
  store.files[key(FileKey{db, {File::CUT, 1, 1, first}})] = {};
  auto written = append({File::SMALL_LOG, 1, 1, first}, before.database.checksum, std::string(size, 'A'));
  append({File::SMALL_LOG, 2, 9, first}, written, {});
  store.files[key(FileKey{db, {File::CUT, 10, 10, next, first}})] = {};
  auto image = test::replayDatabase(store, db, wait);
  expect(image.pages.empty() && image.pageSize == size, "truncation retained pages");
  LocalPosition position{next, image.history.plan().through, image.history.checksum()};
  auto cleared = recoverImage(position, image.pageSize, 0, pinned, std::move(before.sidecar));
  expect(cleared.database.through == 9 && cleared.database.checksum == emptySum &&
      cleared.sidecar.checksums.empty(), "lost committed empty position");
  invalid([&] { recoverPosition({next, 9, 0}, size, 0, sums); });
  invalid([&] { recoverImage({next, 9, 0}, size, 0, pinned); });

  auto number = cleared.database.through + 1;
  std::string data(size, 'B');
  auto post = append({File::SMALL_LOG, number, number, next}, cleared.database.checksum, data);
  auto after = test::replayDatabase(store, db, wait);
  expect(after.history.plan().through == 10 && after.history.checksum() == post &&
      after.pages == std::vector{data}, "failed to resume after truncation");
}
}  // namespace

int main(int argc, char** argv) {
  expect(argc == 2, "expected reference file directory");
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  open(argv[1], wait);
  empty(wait);
}
