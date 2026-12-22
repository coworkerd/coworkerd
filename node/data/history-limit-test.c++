#include "bucket-history.h"
#include "lazy-open.h"
#include "upload-pruning.h"

#include <kj/async-io.h>
#include <kj/debug.h>

#include <chrono>
#include <sys/resource.h>

namespace {
using namespace coworkerd;
using namespace coworkerd::data;

const Database db{{std::string(64, 'a'), std::string(64, 'b')}, 0};
constexpr Term old{1}, current{2};
constexpr uint32_t width = 512;
constexpr uint32_t count = 70'000;

std::string page(uint32_t n) {
  auto bytes = std::to_string(n);
  bytes.resize(width, char(n));
  return bytes;
}

// A 0.7.2 directory with a cut and one log0 per commit. Each commit
// appends a distinct page, so checking the final image covers every file.
struct History final: OpenStore, LocalDatabase {
  mutable OpenScratch scratch{128 << 20, 64 << 20};
  uint32_t files, reads = 0, creates = 0;
  std::optional<File> intent, answered;
  std::vector<std::string> logs;
  std::string image;
  bool saved = false, served = false;

  explicit History(uint32_t files): files(files) {}
  uint64_t seed() {
    auto format = ltx::codec().outputFormat();
    uint64_t previous = 0;
    for (uint32_t n = 1; n <= files; ++n) {
      auto bytes = page(n);
      auto sum = ltx::replacePage(previous, 0, ltx::pageChecksum(n, bytes));
      auto& log = logs.emplace_back();
      ltx::codec().write({format.version, format.flags, width, n, n, n, previous, 1000 + 30000ll * n}, sum,
          [&](const ltx::Page& emit) { emit(n, bytes); }, [&](std::string_view chunk) { log += chunk; });
      previous = sum;
    }
    return previous;
  }

  ListingSpace listingSpace() const override { return {scratch, "tenant"}; }
  kj::Promise<ObjectListingPage> list(Database target, std::string token) override {
    KJ_REQUIRE(target == db);
    ObjectListingPage result;
    auto add = [&](File file, uint64_t size) {
      result.objects.push_back({key(FileKey{db, file}), 1, "\"v\"", size});
    };
    if (token.empty()) {
      add({File::CUT, 1, 1, old}, 3);
      if (creates) add(*intent, 3);
    }
    auto n = token.empty() ? 1ul : std::stoul(token);
    for (; n <= files && result.objects.size() < 1000; ++n)
      add({File::SMALL_LOG, n, n, old}, logs.empty() ? 1 : logs.at(n - 1).size());
    if (n <= files) result.nextToken = std::to_string(n);
    return result;
  }
  kj::Promise<std::optional<ltx::Metadata>> read(
      FileKey file, ListedObject item, const ltx::Codec& codec, ltx::Page emit) override {
    ++reads;
    const File expected{File::SMALL_LOG, reads, reads, old};
    KJ_REQUIRE(file.database == db && file.file == expected && item.key == key(file), "out of order replay");
    auto& log = logs.at(reads - 1);
    KJ_REQUIRE(log.size() == item.size);
    return std::optional(codec.read(log.size(), [&](auto at, auto size) { return log.substr(at, size); }, emit));
  }
  kj::Promise<bool> latest(Term term) override { return term == current; }
  kj::Promise<bool> facetDeleted(FacetKey) override { KJ_UNREACHABLE; }
  kj::Promise<FacetOpening> beforeFirstCut() override { KJ_UNREACHABLE; }
  kj::Promise<CreateResult> createCutOnce(FileKey cut) override {
    KJ_REQUIRE(cut.database == db && cut.file == intent && !creates);
    ++creates;
    return CreateResult{true, 200};
  }

  bool openAndLeased(Term term) const override { return term == current; }
  std::optional<File> sentCut(Term) const override { return intent; }
  void rememberCut(File file) override { intent = file; }
  void acknowledgeCut(File file) override { KJ_REQUIRE(intent == file && creates); answered = file; }
  std::optional<File> answeredCut() const override { return answered; }
  std::optional<LocalCheckpoint> recorded() override { return {}; }
  kj::Promise<std::optional<PinnedImage>> truncateAndVerify(LocalPosition) override { KJ_UNREACHABLE; }
  void reset() override { image.clear(); }
  void stagePage(uint32_t n, std::string_view bytes) override {
    KJ_REQUIRE(n == reads && image.size() == (n - 1) * width);
    image.append(bytes);
  }
  void finishFile(uint32_t size, uint32_t pages) override { KJ_REQUIRE(size == width && pages == reads); }
  kj::Promise<void> checkpoint() override { return kj::READY_NOW; }
  void save(LocalCheckpoint point, ltx::Sidecar sums) override {
    KJ_REQUIRE(point.position.through == files && sums.checksums.size() == files &&
        ltx::databaseChecksum(width, sums.checksums) == point.position.checksum);
    saved = true;
  }
  void evict() override { KJ_UNREACHABLE; }
  void serve() override { KJ_REQUIRE(saved && answered && !served); served = true; }

  kj::Promise<LocalPosition> open() {
    return openDatabase(*this, *this, db, current, Handoff::TAKEOVER, bucketReadRules(), ltx::codec(),
        [&](auto selected, const ReadPlan& plan) {
      KJ_REQUIRE(selected.size() == files && plan.logs.size() == files && !plan.snapshot);
    });
  }
};

void cold(kj::WaitScope& wait) {
  History store(count);
  auto checksum = store.seed();
  auto start = std::chrono::steady_clock::now();
  auto result = store.open().wait(wait);
  auto elapsed = std::chrono::duration<double>(std::chrono::steady_clock::now() - start).count();
  KJ_REQUIRE(store.served && store.reads == count && store.creates == 1 && result.through == count &&
      result.checksum == checksum && store.image.size() == count * width);
  for (unsigned n = 1; n <= count; ++n)
    KJ_REQUIRE(std::string_view(store.image).substr((n - 1) * width, width) == page(n), n);
  rusage stats{};
  KJ_SYSCALL(getrusage(RUSAGE_SELF, &stats));
  uint64_t peak = stats.ru_maxrss;
#ifndef __APPLE__
  peak *= 1024;
#endif
  fprintf(stderr, "%u one-page logs, cold open %.3f s, peak RSS %.1f MiB\n", count, elapsed, peak / 1048576.0);
  KJ_REQUIRE(peak < (256ull << 20), peak);
}
}  // namespace

int main() {
  auto io = kj::setupAsyncIo();
  cold(io.waitScope);
  History excess(262'145);
  auto error = kj::runCatchingExceptions([&] { excess.open().wait(io.waitScope); });
  auto& refusal = KJ_REQUIRE_NONNULL(error);
  KJ_REQUIRE(refusal.getType() == kj::Exception::Type::OVERLOADED &&
      refusal.getDescription().contains("database history exceeds planning resources"));
  KJ_REQUIRE(!excess.intent && !excess.creates && !excess.reads && !excess.served);
}
