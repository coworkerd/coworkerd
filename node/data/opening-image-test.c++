#include "partner-log.h"
#include "open-image.h"
#include "opening-image.h"
#include "ox-local.h"

#include <kj/compat/http.h>
#include <kj/thread.h>

#include <algorithm>
#include <fcntl.h>
#include <map>
#include <random>
#include <thread>
#include <unistd.h>

namespace {
using namespace coworkerd;
using namespace coworkerd::data;
const Database db{{std::string(64, 'a'), std::string(64, 'b')}, 0};
constexpr Term term{8}, old{7};
const File cut{File::CUT, 1, 1, term};

struct Source {
  std::string bytes;
  unsigned revision = 1, heads = 0, starts = 0, changes = 0;
  std::string tag() const { return "version-" + std::to_string(revision); }
};

// Keep the LIST on the holder loop. HEAD and every conditional range
// actually cross HTTP from an independent recovery worker.
struct Inputs final: kj::HttpService {
  kj::HttpHeaderTable table;
  std::map<std::string, Source> files;
  uint64_t post = 0;
  std::string expected;
  unsigned scans = 0;
  bool changeBeforeHead = false, forbidden = false, wrongSize = false, weak = false;
  bool quote = false, denyHead = false;
  std::function<void()> onRange;

  bool returning;
  std::string firstImage;
  uint64_t firstSum = 0;

  explicit Inputs(bool returning): returning(returning) {
    auto format = ltx::codec().outputFormat();
    std::mt19937 generator(9);
    for (uint64_t i: {1, 2}) {
      auto& file = files[key(FileKey{db, {File::SMALL_LOG, i, i, returning ? old : term}})];
      // Larger than the page stream and several conditional ranges.
      constexpr uint32_t size = 4096, count = 100;
      expected.resize(size * count);
      for (auto& byte: expected) byte = char(generator());
      auto pages = [&](const ltx::Page& visit) {
        for (uint32_t n = 1; n <= count; ++n)
          visit(n, std::string_view(expected).substr((n - 1) * size, size));
      };
      auto sums = ltx::buildSidecar(size, count, pages);
      auto next = ltx::databaseChecksum(size, sums.checksums);
      ltx::codec().write({format.version, format.flags, size, count, i, i, post, 1000},
          next, pages, [&](auto bytes) { file.bytes += bytes; });
      post = next;
      if (i == 1 && returning) {
        firstImage = expected;
        firstSum = post;
      }
    }
  }

  kj::Promise<ObjectListingPage> listPage(std::string prefix, uint32_t, std::string cursor) {
    KJ_REQUIRE(prefix == databasePrefix(db) && cursor.empty());
    ++scans;
    ObjectListingPage page;
    page.dateUnixMs = 5000;
    if (returning) {
      page.objects.push_back({key(FileKey{db, {File::CUT, 1, 1, old}}), 1, "old", 10});
      page.objects.push_back({key(FileKey{db, {File::CUT, 3, 3, term, old}}), 1, "cut", 10});
    } else {
      page.objects.push_back({key(FileKey{db, cut}), 1, "cut", 10});
    }
    for (auto& [name, file]: files)
      page.objects.push_back({name, 1000, quote ? "\"" + file.tag() + "\"" : file.tag(),
          file.bytes.size() + wrongSize});
    std::ranges::sort(page.objects, {}, &ListedObject::key);
    if (std::exchange(changeBeforeHead, false)) ++files.begin()->second.revision;
    co_return page;
  }
  kj::Promise<ObjectResponse> get(std::string) { KJ_FAIL_REQUIRE("unexpected marker"); }
  kj::Promise<CreateResult> createOnce(std::string, std::string) { KJ_FAIL_REQUIRE("cut already listed"); }

  kj::Promise<void> request(kj::HttpMethod method, kj::StringPtr url, const kj::HttpHeaders& headers,
      kj::AsyncInputStream&, Response& response) override {
    auto path = std::string(url.cStr());
    if (auto query = path.find('?'); query != std::string::npos) path.resize(query);
    KJ_REQUIRE(path.starts_with("/unit/"));
    auto& file = files.at(path.substr(6));
    auto tag = "\"" + file.tag() + "\"";
    kj::HttpHeaders reply(table);
    reply.addPtr("ETag", kj::str(weak ? "W/" : "", tag.c_str()));
    if (method == kj::HttpMethod::HEAD) {
      ++file.heads;
      response.send(denyHead ? 403 : 200, "HEAD", reply, file.bytes.size());
      co_return;
    }
    std::string pin;
    headers.forEach([&](kj::StringPtr name, kj::StringPtr value) {
      if (strcasecmp(name.cStr(), "if-match") == 0) pin = value.cStr();
    });
    KJ_REQUIRE(method == kj::HttpMethod::GET && pin == tag);
    auto range = std::string(KJ_REQUIRE_NONNULL(headers.get(kj::HttpHeaderId::RANGE)).cStr());
    auto start = std::stoull(range.substr(6));
    auto end = std::stoull(range.substr(range.find('-') + 1));
    KJ_REQUIRE(range.starts_with("bytes=") && end >= start && end < file.bytes.size());
    if (!start) ++file.starts;
    if (onRange) std::exchange(onRange, {})();
    if (start && (file.changes || forbidden)) {
      if (!forbidden) {
        --file.changes;
        ++file.revision;
      }
      response.send(forbidden ? 403 : 412, "Failed", reply, uint64_t(0));
      co_return;
    }
    reply.set(kj::HttpHeaderId::CONTENT_RANGE,
        kj::str("bytes ", start, "-", end, "/", file.bytes.size()));
    auto output = response.send(206, "Partial Content", reply, end - start + 1);
    co_await output->write(kj::arrayPtr(file.bytes.data() + start, end - start + 1).asBytes());
  }
};

struct Test {
  kj::AsyncIoContext& io;
  Inputs source;
  kj::Own<kj::ConnectionReceiver> listener;
  kj::HttpServer server;
  kj::Promise<void> serve;
  ObjectStoreConfig config;
  // A KJ fulfiller has a potentially throwing destructor. libstdc++
  // requires noexcept destruction for its std::thread state.
  std::vector<kj::Own<kj::Thread>> workers;
  OpenScratch scratch{4u << 20, 2u << 20};
  ShardOpenings holder{{db.object.namespaceId, 0}, 1, term};
  ProbeSlot slot;
  state::Bucket bucket{1, std::string(32, 'a')};
  std::shared_ptr<const Member> epoch = std::make_shared<const Member>(Member{"a", 1});
  unsigned checkpoints = 0, installs = 0, files = 0;
  bool expire = false, swap = false, damage = false, cutShort = false;
  std::optional<kj::PromiseFulfillerPair<void>> pause;
  std::weak_ptr<const Database> pending;

  std::filesystem::path directory = std::filesystem::temp_directory_path();
  explicit Test(kj::AsyncIoContext& io, bool returning = false): io(io), source(returning),
      listener(io.provider->getNetwork().parseAddress("127.0.0.1", 0).wait(io.waitScope)->listen()),
      server(io.provider->getTimer(), source.table, source),
      serve(server.listenHttp(*listener).eagerlyEvaluate(nullptr)) {
    config.endpoint = "http://127.0.0.1:" + std::to_string(listener->getPort());
    config.bucket = config.accessKey = config.secretKey = "unit";
    config.max503Retries = 0;
    slot.term = term;
    if (returning) epoch = std::make_shared<const Member>(Member{"a", 2});
  }

  kj::Promise<std::shared_ptr<const ReplayReply>> submit(std::shared_ptr<const ReplayJob> job) {
    if (job->input) {
      ++files;
      if (job->input->file.start == 1) {
        KJ_REQUIRE(!job->staging, "fallback kept private prefix");
      }
      if (job->input->measure) {
        KJ_REQUIRE(!job->staging);
      }
    } else {
      ++checkpoints;
      if (damage || cutShort) {
        auto image = kj::newDiskFile(KJ_SYSCALL_FD(fcntl(*job->staging, F_DUPFD_CLOEXEC, 0)));
        if (damage) image->zero(0, 4096);
        if (cutShort) image->truncate(4096);
      }
    }
    auto pair = kj::newPromiseAndCrossThreadFulfiller<std::shared_ptr<const ReplayReply>>();
    workers.push_back(kj::heap<kj::Thread>([job, config = config, directory = directory, done = kj::mv(pair.fulfiller)]() mutable {
      try {
        done->fulfill(replayDatabase(*job, std::move(config), directory,
            [] { return true; }));
      } catch (...) {
        done->reject(kj::getCaughtExceptionAsKj());
      }
    }));
    auto result = co_await pair.promise;
    if (pause) {
      pending = job->attempt;
      pause->fulfiller->fulfill();
      co_await kj::Promise<void>(kj::NEVER_DONE);
    }
    if (expire) slot.term++;
    if (swap && result->verified) {
      auto copy = std::make_shared<ReplayReply>(*result);
      auto& sums = copy->verified->checksums;
      std::swap(sums.at(0), sums.at(1));
      co_return copy;
    }
    co_return result;
  }

  kj::Promise<LocalPosition> open(bool cold) {
    auto attempt = std::make_shared<const Database>(db);
    OpeningImage image(slot, holder, {db, term, *epoch, epoch, attempt}, 4096, cold,
        [] { return true; }, [&](auto job) { return submit(std::move(job)); });
    auto main = std::this_thread::get_id();
    auto read = [&](FileKey file, ListedObject item, const ltx::Codec& codec, ltx::Page page) {
      return image.read(*io.lowLevelProvider, std::move(file), std::move(item), codec,
          [main, page = std::move(page)](uint32_t n, std::string_view bytes) {
        KJ_REQUIRE(std::this_thread::get_id() == main);
        page(n, bytes);
      });
    };
    BucketOpenStore store(source, image, db, term, bucket,
        [](Term t) -> kj::Promise<bool> { return t == term; }, holder, OpenInputs{{scratch, "tenant"}, read});
    if (cold) {
      auto measured = co_await measureDatabase(store, image, db, term,
          Handoff::SAME_PROCESS, bucketReadRules(), ltx::codec());
      KJ_REQUIRE(measured.cut == cut && measured.pageCount == 100 && measured.pageSize == 4096);
      co_return measured.position;
    }
    auto pos = co_await openDatabase(store, image, db, term,
        Handoff::SAME_PROCESS,
        bucketReadRules(), ltx::codec(), [&](auto logs, const auto& plan) {
      KJ_REQUIRE(logs.size() == 2 && logs[0].pageDateUnixMs == 5000 && logs[1].pageDateUnixMs == 5000);
      image.install(logs, plan);
      ++installs;
    });
    auto result = image.result(pos);
    KJ_REQUIRE(image.window()->size() == 2 && image.window()->front().key == source.files.begin()->first &&
        image.window()->back().key == source.files.rbegin()->first && image.window()->front().pageDateUnixMs == 5000);
    auto bytes = result->reader()->readAllBytes();
    KJ_REQUIRE(bytes.size() == source.expected.size() &&
        std::string_view(bytes.asChars().begin(), bytes.size()) == source.expected);
    KJ_REQUIRE(result->history.checksum() == source.post && result->history.plan().through == 2);
    auto& ends = result->history.fileEnds();
    KJ_REQUIRE(ends.at(2).pageSize == 4096 && ends.at(2).checksum == source.post);
    KJ_REQUIRE(ends.at(1).pageSize == 4096);
    image.publish();
    slot.serve();
    co_return pos;
  }

  void reject() {
    auto error = kj::runCatchingExceptions([&] { open(false).wait(io.waitScope); });
    KJ_REQUIRE(error != kj::none && !installs && !slot.served && !slot.recorded());
  }
};
void partnerHistory(kj::AsyncIoContext& io, File::Kind kind) {
  Test t(io, true);
  auto& s = t.source;
  auto& object = s.files[key(FileKey{db, {kind, 1, 2, term}})];
  auto format = ltx::codec().outputFormat();
  ltx::codec().write({format.version, format.flags, 4096, 100, 1, 2, 0, 1000}, s.post,
      [&](const ltx::Page& page) {
    for (uint32_t n = 1; n <= 100; ++n)
      page(n, std::string_view(s.expected).substr((n - 1) * 4096, 4096));
  }, [&](auto bytes) { object.bytes += bytes; });
  ObjectStore store(t.config, io.provider->getNetwork(), io.provider->getTimer());
  auto run = [&](uint64_t before = 1, uint64_t held = 3, uint64_t boundary = 3, Term named = old) {
    auto prefix = databasePrefix(db);
    auto page = s.listPage(prefix, 1000, "").wait(io.waitScope);
    std::vector<PartnerListedFile> files;
    for (auto& item: page.objects)
      files.push_back({item.key.substr(prefix.size()), item.etag, item.size});
    auto fs = kj::newDiskFilesystem();
    auto scratch = fs->getRoot().openSubdir(fs->getCurrentPath().evalNative(t.directory.c_str()),
        kj::WriteMode::MODIFY);
    if (boundary != 3 || named != old) {
      for (auto& item: files)
        if (item.name == fileName({File::CUT, 3, 3, term, old}))
          item.name = fileName({File::CUT, boundary, boundary, term, named});
    }
    return stagePartnerPrefix(db, old, before, files, store, *scratch->createTemporary(), io.waitScope, [] {}, held);
  };
  // The old uploader can include commit 3 even when this partner
  // stopped at 2. Check both a selected endpoint at 3 and a hidden one.
  {
    auto original = s.files.extract(key(FileKey{db, {File::SMALL_LOG, 2, 2, old}}));
    auto replacement = s.files.extract(key(FileKey{db, {kind, 1, 2, term}}));
    const File batch{File::SMALL_LOG, 2, 3, old};
    auto install = [&](File file) {
      auto& bytes = s.files[key(FileKey{db, file})].bytes;
      ltx::codec().write({format.version, format.flags, 4096, 100, file.start, file.end,
          file.start == 2 ? s.firstSum : 0, 1000}, s.post, [&](const ltx::Page& page) {
        for (uint32_t n = 1; n <= 100; ++n)
          page(n, std::string_view(s.expected).substr((n - 1) * 4096, 4096));
      }, [&](auto chunk) { bytes += chunk; });
    };
    install(batch);
    for (uint64_t end: {3, 5}) {
      File compacted{kind, 1, end, term};
      install(compacted);
      auto partial = run(1, 2, 4);
      KJ_REQUIRE(partial.has_value() && partial->originals.size() == 1, "missed a partially held batch");
      auto& checked = partial->originals.front();
      KJ_REQUIRE(checked.file == batch && checked.preChecksum == s.firstSum &&
          checked.agreesWithReplay && checked.replayEnd == (end == 3));
      s.files.erase(key(FileKey{db, compacted}));
    }
    s.files.erase(key(FileKey{db, batch}));
    s.files.insert(std::move(original));
    s.files.insert(std::move(replacement));
  }
  auto result = run();
  KJ_REQUIRE(result.has_value(), "lost partner evidence behind compaction");
  if (kind == File::SNAPSHOT) {
    KJ_REQUIRE(result->snapshot && result->supersededFrom == 1 && result->originals.size() == 1);
    KJ_REQUIRE(result->originals.front().checksum == s.post && result->originals.front().agreesWithReplay);
    auto& earlier = s.files.at(key(FileKey{db, {File::SMALL_LOG, 2, 2, old}}));
    ++earlier.revision;
    earlier.bytes.clear();
    ltx::codec().write({format.version, format.flags, 4096, 100, 2, 2, s.firstSum, 1000}, s.firstSum,
        [&](const ltx::Page& page) {
      for (uint32_t n = 1; n <= 100; ++n)
        page(n, std::string_view(s.firstImage).substr((n - 1) * 4096, 4096));
    }, [&](auto bytes) { earlier.bytes += bytes; });
    auto conflict = run();
    KJ_REQUIRE(conflict.has_value() && conflict->snapshot && conflict->originals.size() == 1 &&
        !conflict->originals.front().agreesWithReplay);
    s.files.erase(key(FileKey{db, {File::SMALL_LOG, 2, 2, old}}));
    auto pruned = run();
    KJ_REQUIRE(pruned.has_value() && pruned->snapshot && pruned->originals.empty());
  } else {
    KJ_REQUIRE(result->supersededFrom == 3 && result->originals.size() == 1);
    auto& published = result->originals.front();
    KJ_REQUIRE(published.file.term == old && published.file.end == 2 &&
        published.checksum == s.post && published.pageCount == 100 && published.pageSize == 4096);
    auto original = s.files.extract(key(FileKey{db, {File::SMALL_LOG, 2, 2, old}}));
    // Cleanup removes it once the merge holds it. At 2 the merge of the later
    // term wins over any file of this one, and the cut excludes 3.
    auto merged = run();
    KJ_REQUIRE(merged.has_value() && merged->merged && !merged->snapshot && merged->supersededFrom == 2 &&
        merged->originals.empty());
    // With the original of 3 still there and the cut behind it, the merge
    // proves the boundary at 2 only. The rest goes by its original.
    auto rest = key(FileKey{db, {File::SMALL_LOG, 3, 3, old}});
    ltx::codec().write({format.version, format.flags, 4096, 100, 3, 3, s.post, 1000}, s.post,
        [&](const ltx::Page& page) {
      for (uint32_t n = 1; n <= 100; ++n)
        page(n, std::string_view(s.expected).substr((n - 1) * 4096, 4096));
    }, [&](auto bytes) { s.files[rest].bytes += bytes; });
    auto partly = run(1, 3, 4);
    KJ_REQUIRE(partly.has_value() && !partly->merged && !partly->supersededFrom && partly->through == 2 &&
        partly->checksum == s.post && partly->pageSize == 4096 && partly->originals.empty());
    auto whole = run(1, 2, 4);
    KJ_REQUIRE(whole.has_value() && whole->merged && whole->supersededFrom == 2);
    // A merge that reaches over 3 proves that, too. Cleanup has removed the
    // original of 2 and not yet the one of 3.
    const auto wide = key(FileKey{db, {kind, 1, 3, term}});
    ltx::codec().write({format.version, format.flags, 4096, 100, 1, 3, 0, 1000}, s.post,
        [&](const ltx::Page& page) {
      for (uint32_t n = 1; n <= 100; ++n)
        page(n, std::string_view(s.expected).substr((n - 1) * 4096, 4096));
    }, [&](auto bytes) { s.files[wide].bytes += bytes; });
    auto half = run(1, 3, 4);
    KJ_REQUIRE(half.has_value() && half->merged && half->supersededFrom == 2 && half->originals.empty(),
        "an original that is not removed yet spoils the proof");
    s.files.erase(wide);
    auto after = run(2, 3, 4);
    KJ_REQUIRE(after.has_value() && !after->merged && after->originals.size() == 1);
    s.files.erase(rest);
    auto excluded = run(2);
    KJ_REQUIRE(excluded.has_value() && excluded->supersededFrom == 3 && excluded->originals.empty());
    s.files.insert(std::move(original));
    s.files.erase(key(FileKey{db, {kind, 1, 2, term}}));
    // At 1 is a file of an earlier term, so the later one at 2 does not
    // reach back to what this partner has proven.
    auto first = s.files.extract(key(FileKey{db, {File::SMALL_LOG, 1, 1, old}}));
    auto second = s.files.extract(key(FileKey{db, {File::SMALL_LOG, 2, 2, old}}));
    const auto earlier = key(FileKey{db, {File::SMALL_LOG, 1, 1, old - 1}}), apart = key(FileKey{db, {kind, 2, 2, term}});
    s.files[earlier].bytes = first.mapped().bytes;
    s.files[apart].bytes = second.mapped().bytes;
    auto reached = run(1, 2, 3, old - 1);
    KJ_REQUIRE(reached.has_value() && reached->merged);
    KJ_REQUIRE(!run(0, 2, 3, old - 1).has_value(), "took a merge behind a break as proof");
    s.files.erase(earlier);
    s.files.erase(apart);
    s.files.insert(std::move(second));
    KJ_REQUIRE(!run().has_value() && !run(2).has_value(), "a gap invalidates even the cut proof");
  }
}

}  // namespace

int main() {
  auto io = kj::setupAsyncIo();
  auto& wait = io.waitScope;
  partnerHistory(io, File::MERGED_LOG);
  partnerHistory(io, File::SNAPSHOT);
  {
    Test t(io);
    auto& first = t.source.files.begin()->second;
    auto& last = t.source.files.rbegin()->second;
    first.changes = last.changes = 1;
    auto p = t.open(false).wait(wait);
    KJ_REQUIRE(t.slot.served && t.slot.recorded()->position == p && p.checksum == t.source.post &&
        t.checkpoints == 1 && t.installs == 1 && t.source.scans == 3 &&
        first.starts == 3 && last.starts == 2 && first.heads == 3 && last.heads == 2);
  }
  {
    Test t(io);
    auto& file = t.source.files.begin()->second;
    file.changes = 2;
    t.reject();
    KJ_REQUIRE(file.starts == 2 && t.source.scans == 2 && !t.checkpoints && t.holder.answeredCut(db) == cut);
    t.source.changeBeforeHead = true;
    t.source.quote = true;
    auto p = t.open(true).wait(wait);
    KJ_REQUIRE(file.heads == 4 && file.starts == 3 && p.checksum == t.source.post &&
        !t.checkpoints && !t.installs && !t.slot.served && !t.slot.position);
    KJ_REQUIRE(t.open(false).wait(wait) == p && t.installs == 1);
  }
  {
    Test t(io);
    t.source.forbidden = true;
    t.reject();
    KJ_REQUIRE(t.files == 1 && t.source.scans == 1 && !t.checkpoints);
  }
  {
    Test t(io);
    t.expire = true;
    t.reject();
    KJ_REQUIRE(t.files == 1 && !t.checkpoints && t.slot.term > term);
  }
  {
    Test t(io);
    t.pause.emplace(kj::newPromiseAndFulfiller<void>());
    {
      auto dropped = t.open(false).eagerlyEvaluate(nullptr);
      t.pause->promise.wait(wait);
      KJ_REQUIRE(!t.pending.expired() && !t.slot.served);
    }
    t.pause.reset();
    KJ_REQUIRE(t.pending.expired() && t.holder.answeredCut(db) == cut && !t.slot.recorded());
    KJ_REQUIRE(t.open(false).wait(wait).through == 2 && t.installs == 1 && t.slot.served);
  }
  for (auto field: {&Inputs::weak, &Inputs::wrongSize, &Inputs::denyHead}) {
    Test t(io);
    t.source.*field = true;
    t.reject();
    auto& first = t.source.files.begin()->second;
    KJ_REQUIRE(t.files == 1 && first.heads == 1 && !first.starts && t.source.scans == 1);
  }
  for (auto field: {&Test::swap, &Test::damage, &Test::cutShort}) {
    Test t(io);
    t.*field = true;
    t.reject();
    KJ_REQUIRE(t.files == 2 && t.checkpoints == 1);
  }
}
