#include "owner-handover.h"
#include "bucket-open.h"
#include "retained-put.h"
#include "replay-job.h"
#include "settlement-links.h"
#include "support.h"

#include <kj/compat/http.h>
#include <kj/thread.h>

#include <algorithm>
#include <csignal>
#include <fstream>
#include <map>
#include <random>
#include <sys/resource.h>
#include <unistd.h>

namespace {
using namespace coworkerd;
using namespace coworkerd::data;

// As a file worker that has just started.
OwnerIndexReply runIndex(const std::filesystem::path& stack, const OwnerIndexJob& job) {
  OwnerReceiptNames names;
  return OwnerIndexReply::run(stack, job, names);
}

const Database db{{std::string(64, 'a'), std::string(64, 'b')}, 0};
const Term term{7};
const FileKey cut{db, {File::CUT, 1, 1, term}};
const FileKey first{db, {File::SMALL_LOG, 1, 1, term}};

// Run the production prior reader on its own worker. Only the bucket
// is simulated. Count starts of pinned files separately from listings.
struct Bucket final: kj::HttpService {
  kj::HttpHeaderTable table;
  std::map<std::string, std::string> files{{key(cut), "cut"}};
  Database target = db;
  std::map<std::string, std::string> registry;
  std::vector<bool> visibility;
  unsigned lists = 0, heads = 0, reads = 0, puts = 0;
  unsigned omitOnList = 0;
  std::string noSize, noTag;
  bool delay = false;
  std::filesystem::path spool;
  unsigned publishAfter = 0, misses = 0, probes = 0;
  std::map<std::string, std::string> pending;
  std::vector<uint64_t> hints;
  std::function<void()> duringReplay;
  std::function<void()> duringFirstList;
  unsigned pages = 1;

  kj::Promise<void> request(kj::HttpMethod method, kj::StringPtr url, const kj::HttpHeaders& headers,
      kj::AsyncInputStream& input, Response& response) override {
    auto path = std::string(url.cStr());
    kj::HttpHeaders out(table);
    if (path.contains("list-type=2")) {
      KJ_REQUIRE(method == kj::HttpMethod::GET && path.contains("prefix=do%2F"));
      // A missing HEAD is confirmed with an exact-name LIST.
      bool probe = misses > probes;
      if (probe) {
        KJ_REQUIRE(path.contains("max-keys=1") && !path.contains("max-keys=1000"));
        ++probes;
      } else {
        ++lists;
      }
      bool visible = lists > visibility.size() || visibility[lists - 1];
      std::string xml = "<ListBucketResult><IsTruncated>false</IsTruncated>";
      if (lists == 1 && duringFirstList) duringFirstList();
      if (lists < pages) {
        xml = "<ListBucketResult><IsTruncated>true</IsTruncated><NextContinuationToken>" +
            std::to_string(lists) + "</NextContinuationToken>";
      }
      bool requests = path.contains(".delete-");
      for (auto& [name, value]: requests ? registry : files) {
        if (requests && !name.starts_with(facetIntentPrefix(target))) continue;
        if (!visible && name == key(first)) continue;
        if (probe || lists < pages) continue;
        xml += "<Contents><Key>" + name + "</Key><LastModified>2026-03-01T12:34:00.987Z</LastModified>";
        if (lists != omitOnList || name != noSize) {
          xml += "<Size>" + std::to_string(value.size()) + "</Size>";
        }
        if (lists != omitOnList || name != noTag) xml += "<ETag>v1</ETag>";
        xml += "</Contents>";
      }
      xml += "</ListBucketResult>";
      if (!probe && publishAfter == lists) files.merge(pending);
      auto output = response.send(200, "OK", out, xml.size());
      co_await output->write(kj::arrayPtr(xml.data(), xml.size()).asBytes());
      co_return;
    }
    if (auto query = path.find('?'); query != std::string::npos) path.resize(query);
    KJ_REQUIRE(path.starts_with("/unit/"));
    if (method == kj::HttpMethod::GET && path.contains("/facets/")) {
      auto entry = registry.find(path.substr(6));
      bool found = entry != registry.end();
      std::string body = found ? entry->second : "<Error><Code>NoSuchKey</Code></Error>";
      auto output = response.send(found ? 200 : 404, found ? "OK" : "Not Found", out, body.size());
      co_await output->write(kj::arrayPtr(body.data(), body.size()).asBytes());
      co_return;
    }
    if (method == kj::HttpMethod::PUT) {
      ++puts;
      auto name = path.substr(6);
      auto body = co_await input.readAllBytes();
      auto id = std::get<FileKey>(*parseKey(name));
      KJ_REQUIRE(!files.contains(name) && id.database == target && id.file.term == term &&
          id.file.kind == File::SMALL_LOG && (target.number ? hints.empty() :
              !hints.empty() && hints.back() >= id.file.end),
          "repeated upload or missing hint");
      auto& destination = delay ? pending : files;
      if (spool.empty()) {
        destination.emplace(name, std::string(reinterpret_cast<const char*>(body.begin()), body.size()));
      } else {
        auto& path = pending[name];
        path = (spool / std::to_string(puts)).string();
        std::ofstream file(path, std::ios::binary);
        file.write(reinterpret_cast<const char*>(body.begin()), body.size());
        file.close();
        KJ_REQUIRE(file.good());
      }
      if (delay) kj::throwFatalException(KJ_EXCEPTION(DISCONNECTED, "lost PUT response"));
      response.send(200, "OK", out, uint64_t(0));
      co_return;
    }
    if (method == kj::HttpMethod::HEAD && pending.contains(path.substr(6))) {
      ++misses;
      response.send(404, "Not Found", out, uint64_t(0));
      co_return;
    }
    const auto& bytes = files.at(path.substr(6));
    out.addPtr("ETag", kj::str("\"v1\""));
    if (method == kj::HttpMethod::HEAD) {
      ++heads;
      response.send(200, "OK", out, bytes.size());
      co_return;
    }
    std::string pin;
    headers.forEach([&](kj::StringPtr name, kj::StringPtr value) {
      if (!strcasecmp(name.cStr(), "if-match")) pin = value.cStr();
    });
    KJ_REQUIRE(method == kj::HttpMethod::GET && pin == "\"v1\"");
    auto range = std::string(KJ_REQUIRE_NONNULL(headers.get(kj::HttpHeaderId::RANGE)).cStr());
    auto start = std::stoull(range.substr(6));
    auto end = std::stoull(range.substr(range.find('-') + 1));
    KJ_REQUIRE(range.starts_with("bytes=") && end >= start && end < bytes.size());
    if (!start) ++reads;
    if (start >= 128 * 1024 && duringReplay) std::exchange(duringReplay, {})();
    out.set(kj::HttpHeaderId::CONTENT_RANGE, kj::str("bytes ", start, "-", end, "/", bytes.size()));
    auto output = response.send(206, "Partial Content", out, end - start + 1);
    co_await output->write(kj::arrayPtr(bytes.data() + start, end - start + 1).asBytes());
  }
};

struct Fixture {
  kj::AsyncIoContext& io;
  Bucket bucket;
  kj::Own<kj::ConnectionReceiver> listener;
  kj::HttpServer server;
  kj::Promise<void> serve;
  ObjectStoreConfig config;
  std::shared_ptr<const Member> epoch = std::make_shared<const Member>(Member{"owner", 2});
  std::shared_ptr<const Database> attempt = std::make_shared<const Database>(db);

  explicit Fixture(kj::AsyncIoContext& io): io(io),
      listener(io.provider->getNetwork().parseAddress("127.0.0.1", 0).wait(io.waitScope)->listen()),
      server(io.provider->getTimer(), bucket.table, bucket),
      serve(server.listenHttp(*listener).eagerlyEvaluate(nullptr)) {
    config.endpoint = "http://127.0.0.1:" + std::to_string(listener->getPort());
    config.bucket = config.accessKey = config.secretKey = "unit";
    config.max503Retries = 0;
  }

  kj::Promise<std::shared_ptr<const PriorHistory>> capture(
      std::filesystem::path stack = std::filesystem::temp_directory_path(), bool liveMerge = false) {
    ReplayJob job{*attempt, term, *epoch, epoch, attempt};
    job.prior = true;
    job.liveMerge = liveMerge;
    auto pair = kj::newPromiseAndCrossThreadFulfiller<std::shared_ptr<const ReplayReply>>();
    kj::Thread worker([job, config = config, stack = std::move(stack), done = kj::mv(pair.fulfiller)]() mutable {
      try {
        done->fulfill(replayDatabase(job, std::move(config), stack, [] { return true; }));
      } catch (...) {
        done->reject(kj::getCaughtExceptionAsKj());
      }
    });
    auto reply = co_await pair.promise;
    co_return reply->prior;
  }
};

void stoppedMergeReplay(kj::AsyncIoContext& io) {
  Fixture f(io);
  f.bucket.pages = 15;
  // The HTTP server drops the same weak attempt as a cancelled LOG
  // request while the real replay worker is still awaiting page one.
  f.bucket.duringFirstList = [&] { f.attempt.reset(); };
  auto error = kj::runCatchingExceptions([&] { f.capture({}, true).wait(io.waitScope); });
  auto& failure = KJ_REQUIRE_NONNULL(error);
  KJ_REQUIRE(failure.getDescription().contains("cancelled database recovery"));
  KJ_REQUIRE(f.bucket.lists == 1 && !f.bucket.heads && !f.bucket.reads);
}

void boundedReplay(kj::AsyncIoContext& io) {
  Fixture f(io);
  auto temp = (std::filesystem::temp_directory_path() / "owner-replay-XXXXXX").string();
  KJ_REQUIRE(::mkdtemp(temp.data()) != nullptr);
  KJ_DEFER({ std::error_code ignored; std::filesystem::remove_all(temp, ignored); });
  auto fs = kj::newDiskFilesystem();
  auto path = fs->getCurrentPath().evalNative(temp.c_str()).eval("owner-records");
  auto dir = fs->getRoot().openSubdir(path, kj::WriteMode::CREATE);
  Database other{{std::string(64, 'e'), db.object.objectId}, 0};
  state::NamespaceRegistration space{other.object.namespaceId, "other", state::NamespaceRegistration::CLASS, 1, 1};
  RecoveryJournal(*dir, other, term).registered(space);
  OwnerFiles writer(*dir, other, term, 0);
  std::string page(4096, 0);
  std::mt19937 noise(71);
  for (auto& byte: page) byte = char(noise());
  auto pages = [&](const ltx::Page& visit) {
    for (uint32_t n = 1; n <= 128; ++n) visit(n, page);
  };
  auto sum = ltx::databaseChecksum(4096, ltx::buildSidecar(4096, 128, pages).checksums);
  auto format = ltx::codec().outputFormat();
  ltx::codec().write({format.version, format.flags, 4096, 128, 1, 1, 0, 1000}, sum, pages,
      [&](auto bytes) { f.bucket.files[key(first)] += bytes; });

  KJ_REQUIRE(f.bucket.files.at(key(first)).size() > 384 * 1024, "fixture needs multiple ranges");
  // Scale the 512:384 case down to KiB. Refuse a large temporary
  // file in this process without consuming the host's free space.
  struct rlimit original;
  KJ_SYSCALL(getrlimit(RLIMIT_FSIZE, &original));
  auto limit = original;
  limit.rlim_cur = 384 * 1024;
  auto handler = std::signal(SIGXFSZ, SIG_IGN);
  KJ_REQUIRE(handler != SIG_ERR);
  KJ_DEFER(std::signal(SIGXFSZ, handler));
  KJ_SYSCALL(setrlimit(RLIMIT_FSIZE, &limit));
  KJ_DEFER(KJ_SYSCALL(setrlimit(RLIMIT_FSIZE, &original)));
  f.bucket.duringReplay = [&] {
    // Hold a range response on the HTTP loop while a different tenant
    // flushes on the same stack. The recovery worker is still reading.
    std::string frame(536, 0);
    frame[3] = frame[7] = 1;
    writer.append({other, 0, term, 1, 0, 1, {1001, 512, frame}});
  };
  auto history = f.capture(temp).wait(io.waitScope);
  KJ_REQUIRE(writer.read(1).has_value() && writer.evidence().exposed == 1 &&
      history->history.checksum() == sum && history->history.boundary()->pageCount == 128,
      "retained replay blocked a neighbouring flush");
}

void movingListing(kj::AsyncIoContext& io) {
  Fixture f(io);
  std::string page(512, 'a');
  auto pages = [&](const ltx::Page& visit) { visit(1, page); };
  auto sum = ltx::databaseChecksum(512, ltx::buildSidecar(512, 1, pages).checksums);
  auto format = ltx::codec().outputFormat();
  ltx::codec().write({format.version, format.flags, 512, 1, 1, 1, 0, 1000},
      sum, pages, [&](auto bytes) { f.bucket.files[key(first)] += bytes; });

  // The exposed PUT appears between scans A and B. B must be repeated
  // exactly once before any replay, even if both scans had valid plans.
  f.bucket.visibility = {false, true, true};
  auto found = f.capture().wait(io.waitScope);
  KJ_REQUIRE(f.bucket.lists == 3 && f.bucket.reads == 1 && found->history.plan().through == 1 &&
      found->history.checksum() == sum, "missed the late publication");
  f.bucket.lists = 0;
  f.bucket.visibility = {true, false, true, true};
  auto again = f.capture().wait(io.waitScope);
  KJ_REQUIRE(f.bucket.lists == 4 && f.bucket.reads == 2 && again->history.checksum() == sum,
      "accepted nonconsecutive owner listings");

  // A complete HEAD cannot supply either missing LIST field. Once
  // the snapshot wins, the skipped log no longer needs a validator.
  auto incomplete = [&](std::string name) {
    for (auto field: {&f.bucket.noTag, &f.bucket.noSize}) {
      *field = name;
      // The first scan is complete. Only the selecting scan omits a field.
      f.bucket.omitOnList = f.bucket.lists + 2;
      auto heads = f.bucket.heads;
      auto reads = f.bucket.reads;
      auto error = kj::runCatchingExceptions([&] { f.capture().wait(io.waitScope); });
      KJ_REQUIRE(error != kj::none && isStorageFailure(KJ_ASSERT_NONNULL(error)) &&
          f.bucket.heads == heads && f.bucket.reads == reads, "pinned an incomplete owner listing");
      field->clear();
    }
  };
  incomplete(key(first));
  auto snapshot = key(FileKey{db, {File::SNAPSHOT, 1, 1, term}});
  f.bucket.files[snapshot] = f.bucket.files.at(key(first));
  incomplete(snapshot);
  f.bucket.omitOnList = f.bucket.lists + 2;
  f.bucket.noTag = key(first);
  auto covered = f.capture().wait(io.waitScope);
  KJ_REQUIRE(covered->history.plan().snapshot.has_value() && covered->history.checksum() == sum,
      "required metadata for a skipped owner log");
}

uint64_t sumOf(std::string_view page) {
  auto sum = ltx::pageChecksum(1, page);
  return ltx::databaseChecksum(page.size(), {&sum, 1});
}

// Exercise the last free planning slot without making two HTTP
// requests per log. Resolve every selected predecessor with the real planner,
// checking the actual uploaded LTX against its independent page checksum.
std::shared_ptr<const PriorHistory> fullPlan(const Bucket& bucket, unsigned& reads, uint64_t base) {
  std::vector<ListedObject> listing{{key(cut), 0, "\"cut\"", 3}};
  for (uint64_t n = 1; n <= base; ++n) {
    listing.push_back({key(FileKey{db, {File::SMALL_LOG, n, n, term}}), 0, "\"old\"", 1});
  }
  for (auto& [name, bytes]: bucket.files) {
    if (name != key(cut)) listing.push_back({name, 0, "\"v1\"", bytes.size()});
  }
  auto before = sumOf(std::string(512, 'a'));
  std::vector<uint64_t> slots{ltx::pageChecksum(1, std::string(512, 'a'))};
  auto selected = VerifiedHistory::resolve(db, listing, [&](const FileKey& id, const ListedObject& item) {
    ++reads;
    if (id.file.end <= base) {
      return AppliedFile{{true, id.file.start == 1 ? 0 : before, before, before}, 512, 1, 1};
    }
    const auto& bytes = bucket.files.at(item.key);
    auto result = ltx::codec().read(bytes.size(), [&](uint64_t offset, uint64_t size) {
      return bytes.substr(offset, size);
    }, [&](uint32_t n, std::string_view page) {
      KJ_REQUIRE(n == 1 || n == 2);
      if (n > slots.size()) slots.resize(n);
      slots[n - 1] = ltx::pageChecksum(n, page);
    });
    KJ_REQUIRE(result.header.first == id.file.start && result.header.last == id.file.end);
    return AppliedFile{{true, result.header.preChecksum, result.trailer.postChecksum,
        ltx::databaseChecksum(512, slots)}, 512, result.header.pageCount, result.index.size()};
  });
  return std::make_shared<const PriorHistory>(PriorHistory{
      std::get<VerifiedHistory>(std::move(selected)), std::move(listing)});
}

uint64_t peakBytes() {
  rusage usage{};
  KJ_SYSCALL(getrusage(RUSAGE_SELF, &usage));
#ifdef __APPLE__
  return usage.ru_maxrss;
#else
  return uint64_t(usage.ru_maxrss) * 1024;
#endif
}

enum class Case {
  PRESSURE,
  EARLIER, BOUNDED, NOISE, PACK, SPLIT, REWRITE, SHRINK, DISTINCT, RETRY, LONGER, PARTIAL, MISMATCH, LAST_SLOT, TWO_SLOTS, NO_ROOM
};

enum class Facet { ROOT, LIVE, MARKED, REQUESTED, PARENT_MARKED, LATE_MARK };

void recover(kj::AsyncIoContext& io, Case which, Facet facet = Facet::ROOT) {
  Fixture f(io);
  auto& bucket = f.bucket;
  auto& wait = io.waitScope;
  if (facet != Facet::ROOT) {
    bucket.target.number = 2;
    f.attempt = std::make_shared<const Database>(bucket.target);
    Database parent{bucket.target.object, 1};
    bucket.registry[key(FacetKey{parent, false})] = encodeFacet({0, "parent"}, 2);
    bucket.registry[key(FacetKey{bucket.target, false})] = encodeFacet({1, "page"}, 2);
    if (facet == Facet::MARKED) bucket.registry[key(FacetKey{bucket.target, true})] = "deleted";
    if (facet == Facet::PARENT_MARKED) bucket.registry[key(FacetKey{parent, true})] = "deleted";
    // The term-7 cut excludes the old request only.
    auto requested = facet == Facet::REQUESTED ? term : term - 1;
    bucket.registry[key(FacetIntentKey{bucket.target, requested})] = "request";
  }
  const auto& db = bucket.target;
  const FileKey cut{db, ::cut.file}, first{db, ::first.file};
  bucket.files = {{key(cut), "cut"}};
  auto temp = (std::filesystem::temp_directory_path() / "owner-handover-XXXXXX").string();
  KJ_REQUIRE(::mkdtemp(temp.data()) != nullptr);
  KJ_DEFER({ std::error_code ignored; std::filesystem::remove_all(temp, ignored); });
  auto fs = kj::newDiskFilesystem();
  auto path = fs->getCurrentPath().evalNative(temp.c_str()).eval("owner-records");
  auto dir = fs->getRoot().openSubdir(path, kj::WriteMode::CREATE);
  state::NamespaceRegistration space{db.object.namespaceId, "tenant", state::NamespaceRegistration::CLASS, 1, 1};
  RecoveryJournal journal(*dir, db, term);
  OwnerFiles records(*dir, db, term, 0);
  journal.registered(space);
  bool random = which == Case::NOISE;
  if (random) bucket.spool = temp;
  bool bounded = which == Case::BOUNDED || random;
  bool twoSlots = which == Case::TWO_SLOTS || which == Case::NO_ROOM;
  const uint64_t base = which == Case::PRESSURE ? 65'536 :
      (which == Case::LAST_SLOT || which == Case::NO_ROOM) ? MAX_PLANNING_RECORDS - 1 :
      (twoSlots ? MAX_PLANNING_RECORDS - 2 : 1);
  const uint64_t end = base + (random ? 32 : bounded ? 16 : which == Case::LAST_SLOT || which == Case::PARTIAL ? 3 :
      (which == Case::LONGER || which == Case::DISTINCT ? 2 : 4));
  journal.published({db, {File::SMALL_LOG, 1, base, term}});
  std::string initial(512, 'a');
  auto pre = sumOf(initial);
  auto format = ltx::codec().outputFormat();
  if (base == 1) {
    ltx::codec().write({format.version, format.flags, 512, 1, 1, 1, 0, 1000}, pre,
        [&](const ltx::Page& visit) { visit(1, initial); },
        [&](auto bytes) { bucket.files[key(first)] += bytes; });
  }
  auto sample = [](uint64_t number) { return int64_t(1000 + 7 * number); };
  uint64_t total = 0;
  std::mt19937 noise(19);
  std::vector<uint64_t> sums;
  for (uint64_t n = base + 1; n <= end; ++n) {
    if (bounded) {
      // Keep 32 MiB disjoint in both cases. Halve the commit and request
      // widths for noise so the in-process HTTP copies also fit.
      unsigned pages = random ? 256 : 512;
      std::string frames;
      frames.reserve(pages * (4096 + 24));
      for (uint32_t i = 0; i < pages; ++i) {
        uint32_t number = sums.size() + 1;
        std::string page(4096, char(n));
        if (random) for (auto& byte: page) byte = char(noise());
        sums.push_back(ltx::pageChecksum(number, page));
        std::string header(24, 0);
        header[2] = char(number >> 8);
        header[3] = char(number);
        if (i + 1 == pages) header.replace(4, 4, header, 0, 4);
        frames += header;
        frames += page;
      }
      auto post = ltx::databaseChecksum(4096, sums);
      total += ownerRecordBytes(frames.size());
      records.append({db, 0, term, n, pre, post, {sample(n), 4096, std::move(frames), n == end ? 0 : n}});
      pre = post;
      continue;
    }
    uint32_t size = which == Case::SPLIT && n > base + 2 ? 1024 : 512;
    std::string page(size, char('a' + n - base));
    auto post = sumOf(page);
    std::string frame(24, 0);
    // An oversized intermediate log can still fit after a rewrite.
    bool shrink = which == Case::SHRINK;
    uint32_t number = which == Case::DISTINCT ? n - base :
        (shrink ? 1 + (n - base - 1) % 2 : (twoSlots && n == end ? 2 : 1));
    if (which == Case::DISTINCT || twoSlots || shrink) {
      if (!shrink || n <= base + 2) {
        for (auto& byte: page) byte = char(noise());
      }
      if (sums.size() < number) sums.resize(number);
      sums[number - 1] = ltx::pageChecksum(number, page);
      post = ltx::databaseChecksum(size, sums);
    }
    frame[3] = number;
    frame[7] = shrink ? sums.size() : number;
    frame += page;
    total += ownerRecordBytes(frame.size());
    CommitFrames payload{sample(n), size, std::move(frame)};
    if (!db.number) payload.alarmDueUnixMs = n == end ? 0 : n;
    records.append({db, 0, term, n, pre, post, std::move(payload)});
    pre = post;
  }

  auto startup = OwnerInventory::load(temp);
  auto budget = makeNodeUploadBudget(total);
  startup.restore(*budget);
  auto& saved = startup.streams.at(0);
  TermRecord old{{space.namespaceId, 0}, term, {"owner", 1}, "original",
      std::string(32, 'a'), {}, 0};
  OwnerIndexJob index{*f.epoch, f.epoch, space, old, {}};
  auto roster = runIndex(temp, index).index;
  auto stream = roster->page(old, 0).streams.at(0);
  Handover frozen{1,
    [&](TermRecord holder, size_t offset) -> kj::Promise<std::optional<Handover::Page>> {
      return std::optional{roster->page(holder, offset)};
    },
    [&](Database database, Term epoch) -> kj::Promise<OwnerEvidence> {
      auto job = index;
      job.read = OwnerIndexJob::Read{roster, database, epoch};
      return runIndex(temp, job).evidence.value();
    }, [&](std::string mark) -> kj::Promise<bool> {
      KJ_REQUIRE(db.number && mark == key(FacetKey{db, true}));
      return bucket.registry.contains(mark);
    }};
  ObjectStore objects(f.config, io.provider->getNetwork(), io.provider->getTimer());
  auto store = makeUploadStore(objects, "unit");
  // Check the peak before storing any HTTP request body. Scale the
  // 512:384 MiB case by 16 and include the encoder's private page copies.
  auto baseline = peakBytes();
  auto ceiling = baseline + (24u << 20);
  bool partial = which == Case::PARTIAL;
  bool loseSave = which == Case::RETRY || which == Case::LONGER || partial;
  std::vector<OwnerCoverage> trims;
  unsigned captures = 0, exposures = 0;
  std::weak_ptr<const OwnerFileReply> borrowed;
  unsigned dispatches = 0;
  RetainedPut put(*store, objects, stream, [] { return true; }, [&](auto send) -> kj::Promise<void> {
    ++dispatches;
    if (facet == Facet::LATE_MARK) bucket.registry[key(FacetKey{db, true})] = "deleted";
    co_await send();
  });
  RetainedOwner worker{*budget, put, {30000, 64, 32u << 20, 4u << 20, 300000, 0, 68u << 20},
    [&](OwnerAction action) -> kj::Promise<std::shared_ptr<const OwnerFileReply>> {
      OwnerFileJob job{*f.epoch, f.epoch, space, db, term, 0, action};
      if (auto file = std::get_if<OwnerCoverage>(&action)) trims.push_back(*file);
      if (auto file = std::get_if<OwnerCoverage>(&action); file && loseSave) {
        journal.published(file->accepted);
        if (partial) {
          // Stop after removing 2, before removing 3 or syncing the directory.
          for (auto& name: dir->listNames()) {
            if (std::string_view(name.begin(), name.size()).ends_with("-2.commit")) {
              dir->remove(kj::Path::parse(name));
            }
          }
        }
        loseSave = false;
        KJ_FAIL_REQUIRE("interrupted trim");
      }
      co_await kj::yield();
      auto result = job.run(temp);
      job.verify(result);
      auto reply = std::make_shared<const OwnerFileReply>(std::move(result));
      if (auto get = std::get_if<RetainedCommit>(&action)) {
        if (get->expose) {
          ++exposures;
        } else {
          KJ_REQUIRE(borrowed.expired(), "kept previous WAL frames");
          borrowed = reply;
        }
      }
      co_return reply;
    },
    [&]() -> kj::Promise<std::shared_ptr<const PriorHistory>> {
      ++captures;
      if (random && captures == 2) {
        // The HTTP fixture shares the process. Only load its saved PUT
        // bodies for verification after measuring the entire upload.
        auto peak = peakBytes();
        fprintf(stderr, "recovered peak=%llu growth=%llu PUTs=%u\n",
            static_cast<unsigned long long>(peak), static_cast<unsigned long long>(peak - baseline), bucket.puts);
        KJ_REQUIRE(bucket.puts == 32 && peak < ceiling, peak, ceiling);
        for (auto& [name, path]: bucket.pending) {
          std::ifstream file(path, std::ios::binary);
          auto& data = bucket.files[name];
          data.resize(std::filesystem::file_size(path));
          file.read(data.data(), data.size());
          KJ_REQUIRE(file.good());
        }
        bucket.pending.clear();
      }
      if (base != 1) co_return fullPlan(bucket, bucket.reads, base);
      if ((which == Case::MISMATCH && captures == 2) || (which == Case::RETRY && captures == 3)) {
        // A self-consistent LTX can still describe another owner image.
        auto& body = bucket.files.at(key(FileKey{db, {File::SMALL_LOG, 2, end, term}}));
        auto original = std::exchange(body, {});
        KJ_DEFER(body = std::move(original));
        std::string other(512, 'z');
        ltx::codec().write({format.version, format.flags, 512, 1, 2, end, sumOf(initial), 1000},
            sumOf(other), [&](const ltx::Page& visit) { visit(1, other); },
            [&](auto bytes) { body += bytes; });
        co_return co_await f.capture();
      }
      co_return co_await f.capture();
    },
    [&](AlarmHint hint) -> kj::Promise<void> {
      KJ_REQUIRE(hint.dueUnixMs == (hint.commit == end ? 0 : hint.commit) &&
          hint.commit > (bucket.hints.empty() ? base : bucket.hints.back()), "wrong alarm order");
      if (bounded && bucket.hints.empty()) {
        KJ_REQUIRE(peakBytes() < ceiling, peakBytes(), ceiling, "unbounded retained page storage");
      }
      bucket.hints.push_back(hint.commit);
      // Unlike a real worker, the synthetic large plan runs on this
      // loop. Poll through its elapsed time before starting the PUT timer.
      co_await io.provider->getTimer().atTime(kj::systemPreciseMonotonicClock().now());
    }, [] { return true; }, [&](const Database& target, const ReadPlan& plan) {
      return put.verifyFacet(target, plan, 2);
    }};
  if (which == Case::EARLIER) {
    // The partner published the old suffix, but this owner stopped
    // before receiving coverage. Read it back with the production codec.
    File range{File::SMALL_LOG, base + 1, end, term};
    std::string page(512, char('a' + end - base));
    ltx::codec().write({format.version, format.flags, 512, 1, base + 1, end, sumOf(initial), 1000},
        sumOf(page), [&](const ltx::Page& visit) { visit(1, page); },
        [&](auto bytes) { bucket.files[key(FileKey{db, range})] += bytes; });
    auto verified = f.capture().wait(wait);
    std::vector<ReplayedFile> files{{first.file, {512, 1, sumOf(initial)}},
        {range, {512, 1, verified->history.checksum()}}};
    ShardOpenings holder{{db.object.namespaceId, 0}, 1, term + 1};
    auto settle = [&] {
      settleReplayedOwner(saved, term + 1, holder, verified->history,
          files, *budget, worker.local, worker.live).wait(wait);
    };
    files.back().second.checksum ^= 1;
    KJ_REQUIRE(kj::runCatchingExceptions(settle) != kj::none && trims.empty() &&
        records.read(end) && !budget->reserve(db, term, 1));
    files.back().second.checksum ^= 1;
    settle();
    KJ_REQUIRE(trims.size() == 1 && trims[0].accepted.file == range && journal.read().published == end &&
        !records.read(end) && budget->reserve(db, term, total));
    return;
  }
  if (which == Case::REWRITE || which == Case::SHRINK || which == Case::DISTINCT)
    worker.policy.singleRequestBytes = 1024;
  if (which == Case::LAST_SLOT) worker.policy.singleRequestBytes = 696;
  if (twoSlots) worker.policy.singleRequestBytes = 1100;
  if (bounded) worker.policy.singleRequestBytes = (68u << 20) / (random ? 64 : 16);
  auto run = [&] { worker.recover(stream, saved, frozen).wait(wait); };
  auto blocked = [&] {
    KJ_REQUIRE(kj::runCatchingExceptions(run) != kj::none && records.read(end).has_value() &&
        !budget->reserve(db, term, 1), "returned credit without durable proof");
  };
  if (db.number && facet != Facet::LIVE) {
    blocked();
    KJ_REQUIRE(!bucket.puts && journal.read().published == base && trims.empty() &&
        dispatches == (facet == Facet::LATE_MARK ? 1 : 0) &&
        exposures == (facet == Facet::LATE_MARK ? end - base : 0), "unexpected retained facet exposure");
    return;
  }
  if (which == Case::NO_ROOM) {
    auto error = kj::runCatchingExceptions(run);
    KJ_REQUIRE(error != kj::none && KJ_ASSERT_NONNULL(error).getType() == kj::Exception::Type::OVERLOADED &&
        !bucket.puts && bucket.hints.empty() && records.read(end) && !budget->reserve(db, term, 1),
        "spent the last slot without a complete partition");
    return;
  }
  if (which == Case::RETRY || which == Case::LONGER || partial) {
    bucket.delay = true;
    blocked();
    KJ_REQUIRE(journal.read().published == base && bucket.puts == 1 && bucket.pending.size() == 1 &&
        bucket.misses == 1 && bucket.probes == 1 && captures == 1 && loseSave, "missing initial probe");
    if (which == Case::RETRY) {
      // The first listing of the next attempt races the pending create.
      bucket.publishAfter = bucket.lists + 1;
      blocked();
      KJ_REQUIRE(bucket.lists == 5 && bucket.puts == 1 && !loseSave && journal.read().published == end,
          "missed late publication on settlement retry");
      // Even after the journal advanced, a different replayed image
      // cannot spend the original term's startup charge.
      blocked();
    } else {
      // The old single-commit create wins the first race. Lose the
      // trim reply, then let the wider upload win the next selection.
      uint64_t last = partial ? 3 : 2;
      auto shorter = key(FileKey{db, {File::SMALL_LOG, 2, last, term}});
      std::string second(512, partial ? 'c' : 'b');
      ltx::codec().write({format.version, format.flags, 512, 1, 2, last, sumOf(initial), sample(last)},
          sumOf(second), [&](const ltx::Page& visit) { visit(1, second); },
          [&](auto bytes) { bucket.files[shorter] += bytes; });
      blocked();
      KJ_REQUIRE(!loseSave && journal.read().published == last && records.read(2).has_value() == !partial &&
          records.read(last).has_value() &&
          bucket.pending.size() == 1, "missed shorter publication");
      bucket.files.merge(bucket.pending);
    }
  }
  if (which == Case::MISMATCH) {
    blocked();
    KJ_REQUIRE(journal.read().published == base && bucket.puts == 1, "trusted another owner image");
  }
  run();
  if (which == Case::PACK) {
    // Compare the actual request path independently of key() and parseKey().
    auto prefix = "do/" + std::string(64, 'a') + "/objects/" + std::string(64, 'b') +
        (facet == Facet::LIVE ? "/00000002/" : "/00000000/");
    auto suffix = "0000000000000002-0000000000000005-00000007.ltx";
    KJ_REQUIRE(bucket.files.contains(prefix + "log0-" + suffix) &&
        !bucket.files.contains(prefix + "log/0/" + suffix), "wrong retained log key");
  }
  if (partial) {
    KJ_REQUIRE(trims.size() == 3 && trims[0].previous == 1 && trims[1].previous == 1 &&
        trims[0].accepted == trims[1].accepted && trims[1].accepted.file.end == 3 &&
        trims[2].previous == 3 && trims[2].accepted.file.start == 2 && trims[2].accepted.file.end == 4,
        "replaced a partial trim with wider coverage");
    // Another root on the same shard may fail after this one finishes.
    run();
    KJ_REQUIRE(trims.size() == 3, "repeated a settled root trim");
  }
  frozen.verify(old).wait(wait);
  KJ_REQUIRE(journal.read().published == end && !records.read(base + 1) && !records.read(end) &&
      budget->reserve(db, term, total) != nullptr, "did not settle exact startup debt");
  KJ_REQUIRE(borrowed.expired() && exposures == end - base, "repeated exposure during split");
  auto logs = random ? 32u : twoSlots || which == Case::SPLIT || which == Case::DISTINCT ? 2u : 1u;
  KJ_REQUIRE(bucket.puts == logs && bucket.hints.size() == (db.number ? 0 : logs), "lost upload batching");
  for (auto& [name, bytes]: bucket.files) {
    if (name == key(cut) || name == key(first)) continue;
    auto log = std::get<FileKey>(*parseKey(name));
    if (twoSlots) {
      KJ_REQUIRE((log.file.start == base + 1 && log.file.end == end - 1) ||
          (log.file.start == end && log.file.end == end), "wasted final planning slots");
    }
    ltx::LogSize layout;
    auto encoded = ltx::codec().read(bytes.size(), [&](uint64_t offset, uint64_t size) {
      return bytes.substr(offset, size);
    }, [&](uint32_t number, std::string_view page) {
      layout.put(number, ltx::compressPage(page).size());
    });
    KJ_REQUIRE(layout.fits(bytes.size()) && !layout.fits(bytes.size() - 1), "incorrect retained log size");
    KJ_REQUIRE(encoded.header.timestampMs == sample(log.file.end), "resampled retained commit");
  }
  if (!partial && which != Case::RETRY && which != Case::LONGER && which != Case::MISMATCH) {
    KJ_REQUIRE(captures == 2 && bucket.reads == 2 * base + logs, "replayed prefix per commit");
  }
}

// Construct the complete listing in memory. No network or prior owner
// publisher participates in a later grant's replay.
const Term serving{8};

VerifiedHistory selected(std::vector<File> files, std::vector<ReplayedFile>& replay) {
  std::vector<ListedObject> listing;
  for (auto& file: files) listing.push_back({key(FileKey{db, file}), 0, "\"v1\"", 1});
  std::ranges::sort(listing, {}, &ListedObject::key);
  uint64_t before = 0;
  auto history = VerifiedHistory::resolve(db, listing, [&](const FileKey& id, const ListedObject&) {
    auto after = sumOf(std::string(512, char('a' + id.file.end)));
    replay.push_back({id.file, {512, 1, after}});
    return AppliedFile{{true, std::exchange(before, after), after, after}, 512, 1, 1};
  });
  return std::get<VerifiedHistory>(std::move(history));
}

// Three partner logs end at 54. The old owner has one more record.
// Check the decoded page and both independent journal positions.
void partnerPrefix(kj::WaitScope& wait, std::optional<File> cover = {}, bool renewed = false) {
  auto temp = (std::filesystem::temp_directory_path() / "owner-prefix-XXXXXX").string();
  KJ_REQUIRE(::mkdtemp(temp.data()) != nullptr);
  KJ_DEFER({ std::error_code ignored; std::filesystem::remove_all(temp, ignored); });
  auto fs = kj::newDiskFilesystem();
  auto root = fs->getRoot().openSubdir(fs->getCurrentPath().evalNative(temp.c_str()), kj::WriteMode::MODIFY);
  auto dir = root->openSubdir(kj::Path({"owner-records"}), kj::WriteMode::CREATE);
  RecoveryJournal journal(*dir, db, term);
  journal.registered({db.object.namespaceId, "tenant", state::NamespaceRegistration::CLASS, 1, 1});
  OwnerFiles records(*dir, db, term, 0);
  File opening{File::CUT, 55, 55, serving, term};
  std::map<std::string, std::string> bucket{{key(cut), "cut"}, {key(FileKey{db, opening}), "cut"}};
  OwnerInventory inventory;
  auto& stream = inventory.streams.emplace_back(OwnerInventory::Retained{journal.read(), 0, {}});
  auto format = ltx::codec().outputFormat();
  std::string page(4096, 0);
  uint64_t pre = 0, base = 0;
  std::string differentPre;
  for (uint64_t n = 1; n <= 55; ++n) {
    page[n] = char(n);
    std::string frame(24, 0);
    frame[3] = frame[7] = 1;
    Commit entry{db, 0, term, n, pre, sumOf(page), {1000, 4096, frame + page}};
    records.append(entry);
    stream.images.push_back(OwnerInventory::Retained::Image::from(entry));
    stream.bytes.push_back(ownerRecordBytes(entry.payload.frames.size()));
    pre = entry.postChecksum;
    if (n % 18 == 0) {
      File file{File::SMALL_LOG, n - 17, n, term};
      auto& body = bucket[key(FileKey{db, file})];
      ltx::codec().write({format.version, format.flags, 4096, 1, file.start, n, base, 1000}, pre,
          [&](const ltx::Page& visit) { visit(1, page); }, [&](auto bytes) { body += bytes; });
      if (n == 36) {
        // A valid file checksum and the correct end do not excuse a
        // different predecessor within the local suffix.
        ltx::codec().write({format.version, format.flags, 4096, 1, file.start, n, base ^ 1, 1000}, pre,
            [&](const ltx::Page& visit) { visit(1, page); }, [&](auto bytes) { differentPre += bytes; });
      }
      base = pre;
    }
  }
  File next{File::SMALL_LOG, 55, 55, serving};
  if (cover) {
    // Two terms reuse 55. The late term-7 log is fenced out even if its
    // endpoint matches. Only the term-8 file can settle the second stream.
    auto write = [&](File file) {
      auto& body = bucket[key(FileKey{db, file})];
      ltx::codec().write({format.version, format.flags, 4096, 1, 55, 55, base, 1001}, sumOf(page),
          [&](const ltx::Page& visit) { visit(1, page); }, [&](auto bytes) { body += bytes; });
    };
    write({File::SMALL_LOG, 55, 55, term});
    page[55] = 0;
    auto& merged = bucket[key(FileKey{db, {File::MERGED_LOG, 1, 54, term}})];
    ltx::codec().write({format.version, format.flags, 4096, 1, 1, 54, 0, 1000}, base,
        [&](const ltx::Page& visit) { visit(1, page); }, [&](auto bytes) { merged += bytes; });
    page[55] = 'z';
    write(next);
    auto& body = bucket[key(FileKey{db, *cover})];
    ltx::codec().write({format.version, format.flags, 4096, 1, 1, 55, 0, 1001}, sumOf(page),
        [&](const ltx::Page& visit) { visit(1, page); }, [&](auto bytes) { body += bytes; });
    opening = {File::CUT, 56, 56, Term{10}, serving};
    bucket[key(FileKey{db, opening})] = "cut";
  }
  stream.evidence = records.evidence();
  auto total = stream.bytes.front() * 55;
  auto budget = makeNodeUploadBudget(total);
  inventory.restore(*budget);
  std::vector<ListedObject> listing;
  for (auto& [name, bytes]: bucket) listing.push_back({name, 0, "\"v1\"", bytes.size()});
  std::vector<ReplayedFile> replay;
  std::string image;
  auto selection = VerifiedHistory::resolve(db, listing, [&](const FileKey& id, const ListedObject& item) {
    auto& bytes = bucket.at(item.key);
    auto result = ltx::codec().read(bytes.size(), [&](uint64_t offset, uint64_t length) {
      return bytes.substr(offset, length);
    }, [&](uint32_t n, std::string_view data) {
      KJ_REQUIRE(n == 1);
      image = data;
    });
    auto& h = result.header;
    KJ_REQUIRE(h.first == id.file.start && h.last == id.file.end);
    auto post = result.trailer.postChecksum;
    replay.push_back({id.file, {h.pageSize, h.pageCount, post}});
    return AppliedFile{{true, h.preChecksum, post, sumOf(image)}, h.pageSize, h.pageCount, 1};
  });
  auto& history = std::get<VerifiedHistory>(selection);
  KJ_REQUIRE(history.plan().through == (cover ? 55 : 54) &&
      replay.size() == (cover ? 1 : 3) && stream.evidence.exposed == 55);
  ShardOpenings holder{{db.object.namespaceId, 0}, 1, opening.term};
  holder.answered({db, opening}, opening.term);
  RetainedListing originals;
  originals.streams.emplace(term, RetainedListing::Stream{0, 55});
  originals.streams.emplace(serving, RetainedListing::Stream{54, 55});
  originals.add(db, {listing, {}, {}}, true);
  auto expectedTerm = term;
  unsigned reads = 0, large = 0;
  bool different = false, wrongPredecessor = false;
  originals.read = [&](FileKey id, ListedObject item) -> kj::Promise<std::optional<ltx::Metadata>> {
    KJ_REQUIRE(id.file.term == expectedTerm && item.key == key(id));
    if (id.file.kind != File::SMALL_LOG) ++large;
    ++reads;
    auto& bytes = wrongPredecessor && id.file.start == 19 ? differentPre : bucket.at(item.key);
    auto metadata = ltx::codec().read(bytes.size(), [&](uint64_t at, uint64_t length) {
      return bytes.substr(at, length);
    }, [](auto, auto) {});
    if (different && id.file.end == 54) metadata.trailer.postChecksum ^= 1;
    return std::optional(metadata);
  };
  auto local = [&](OwnerAction action) -> kj::Promise<std::shared_ptr<const OwnerFileReply>> {
    if (auto proof = std::get_if<OwnerCoverage>(&action)) {
      records.published(proof->accepted, proof->previous);
    } else {
      records.reclaim(std::get<SelectedOwnerCut>(action), *root);
    }
    return std::make_shared<const OwnerFileReply>(OwnerFileReply{records.evidence()});
  };
  auto current = opening.term;
  auto settle = [&] {
    reads = 0;
    settleReplayedOwner(stream, current, holder, history, replay, *budget, local,
        [] { return true; }, &originals).wait(wait);
  };
  auto refuse = [&] {
    KJ_REQUIRE(kj::runCatchingExceptions(settle) != kj::none && !journal.read().published &&
        !stream.pendingTrim && !stream.trimmed && records.read(1) && !budget->reserve(db, current, 1));
  };
  if (cover) {
    different = true;
    refuse();
    different = false;
    wrongPredecessor = true;
    refuse();
    wrongPredecessor = false;
    auto missing = listing;
    std::erase_if(missing, [&](auto& item) {
      return item.key == key(FileKey{db, {File::SMALL_LOG, 19, 36, term}});
    });
    auto gap = missing;
    std::erase_if(gap, [&](auto& item) {
      return item.key == key(FileKey{db, {File::MERGED_LOG, 1, 54, term}});
    });
    originals.add(db, {gap, {}, {}}, true);
    // The later term's file covers the hole. A different original
    // beyond it must still stop settlement before the first trim.
    different = true;
    refuse();
    KJ_REQUIRE(reads == 2);
    different = false;
    KJ_REQUIRE(!large);
    // A lost trim reply must retry exactly this file. With a gap the old
    // merge is read too.
    // Under the merge, that file and the old merge have been removed since.
    auto& inputs = cover->kind == File::SNAPSHOT ? missing : listing;
    if (cover->kind != File::SNAPSHOT) std::erase_if(inputs, [&](auto& item) {
      return item.key == key(FileKey{db, {File::SMALL_LOG, 1, 18, term}}) ||
          item.key == key(FileKey{db, {File::MERGED_LOG, 1, 54, term}});
    });
    originals.add(db, {inputs, {}, {}}, true);
    stream.pendingTrim = OwnerCoverage{{db, {File::SMALL_LOG, 1, 18, term}}, 0};
    records.published(stream.pendingTrim->accepted, 0);
  }
  if (renewed) {
    // Fail the first attempt after answering, before any trim.
    stream.images[53].checksum ^= 1;
    refuse();
    stream.images[53].checksum ^= 1;
    holder.partnersChanged(current, current + 1);
    ++current;
  }
  settle();
  bool fallback = cover && cover->kind == File::SNAPSHOT;
  KJ_REQUIRE(large == unsigned(fallback) && reads == (cover ? 2 : 0));
  for (int n = 1; n <= 54; ++n) KJ_REQUIRE(image.at(n) == n);
  auto saved = journal.read();
  KJ_REQUIRE(image.at(55) == (cover ? 'z' : 0) && saved.exposed == 55 && saved.published == 54 &&
      saved.settled == 55 && saved.deletion == DeletionBasis::SUPERSEDED && !records.read(55) &&
      budget->reserve(db, serving, total));
  if (!cover) return;

  expectedTerm = serving;
  reads = 0;
  OwnerInventory second;
  auto& later = second.streams.emplace_back(OwnerInventory::Retained{
      {db, serving, true, 55, 54}, 0, {100}, {{4096, 1, sumOf(page)}}});
  later.firstPreChecksum = base;
  auto laterBudget = makeNodeUploadBudget(100);
  second.restore(*laterBudget);
  settleReplayedOwner(later, current, holder, history, replay, *laterBudget,
      [&](OwnerAction action) -> kj::Promise<std::shared_ptr<const OwnerFileReply>> {
    auto& proof = std::get<OwnerCoverage>(action);
    KJ_REQUIRE(proof.accepted.file == next && proof.previous == 54);
    return std::make_shared<const OwnerFileReply>(OwnerFileReply{{db, serving, true, 55, 55}});
  }, [] { return true; }, &originals).wait(wait);
  KJ_REQUIRE(reads == 1 && later.trimmed == 55 && laterBudget->reserve(db, current, 100));
}

enum class Upgrade { MERGE, SNAPSHOT, NO_CUT, CONFLICT, NO_LINE, LATE_CUT, FRONT };

void upgrade(kj::WaitScope& wait, Upgrade which) {
  auto temp = (std::filesystem::temp_directory_path() / "owner-upgrade-XXXXXX").string();
  KJ_REQUIRE(::mkdtemp(temp.data()) != nullptr);
  KJ_DEFER({ std::error_code ignored; std::filesystem::remove_all(temp, ignored); });
  auto fs = kj::newDiskFilesystem();
  auto root = fs->getRoot().openSubdir(fs->getCurrentPath().evalNative(temp.c_str()), kj::WriteMode::MODIFY);
  auto dir = root->openSubdir(kj::Path({"owner-records"}), kj::WriteMode::CREATE);
  state::NamespaceRegistration space{db.object.namespaceId, "tenant", state::NamespaceRegistration::CLASS, 1, 1};
  auto epoch = std::make_shared<const Member>(Member{"returning", 2});
  OwnerFiles records(*dir, db, term, 0);
  RecoveryJournal journal(*dir, db, term);
  journal.registered(space);
  uint64_t pre = 0;
  for (uint64_t n = 1; n <= 3; ++n) {
    std::string page(512, char('a' + n));
    std::string frame(24, 0);
    frame[3] = frame[7] = 1;
    Commit entry{db, 0, term, n, pre, sumOf(page), {1000, 512, frame + page}};
    records.append(entry);
    pre = entry.postChecksum;
  }
  records.published(first, 0);
  auto inventory = OwnerInventory::load(temp);
  auto& stream = inventory.streams.at(0);
  auto total = 2 * ownerRecordBytes(536);
  auto budget = makeNodeUploadBudget(total);
  inventory.restore(*budget);

  // Term 7 retained 2 and 3. A 0.7.2 owner pruned their original
  // publications under the new image. Only the replay is available.
  bool snapshot = which == Upgrade::SNAPSHOT || which == Upgrade::NO_CUT || which == Upgrade::CONFLICT;
  // FRONT: the merge took only record 2. The original of 3 is still there.
  uint64_t end = which == Upgrade::LATE_CUT ? 2 : 3;
  File cover{snapshot ? File::SNAPSHOT : File::MERGED_LOG, 1, which == Upgrade::FRONT ? 2 : end, serving};
  File head{File::CUT, end + 1, end + 1, 9, term};
  std::vector<File> files{cover};
  if (which == Upgrade::MERGE) {
    files.push_back({File::CUT, 2, 2, serving, term});
    head.previousCut = serving;
  }
  if (which == Upgrade::NO_CUT) {
    // The same holder answered a cut which its snapshot then replaced.
    head.term = serving;
  } else {
    files.push_back(cut.file);
    if (which != Upgrade::NO_LINE) files.push_back(head);
  }
  if (which == Upgrade::CONFLICT || which == Upgrade::FRONT) files.push_back({File::SMALL_LOG, 3, 3, term});
  std::vector<ReplayedFile> replay;
  auto history = selected(files, replay);
  KJ_REQUIRE(replay.size() == (which == Upgrade::FRONT ? 2 : 1) && replay.front().first == cover);
  ShardOpenings holder{{db.object.namespaceId, 0}, 1, head.term};
  holder.answered({db, head}, head.term);
  RetainedListing originals;
  originals.streams.emplace(term, RetainedListing::Stream{1, 3});
  ObjectListingPage page;
  for (auto file: files) page.objects.push_back({key(FileKey{db, file}), 0, "\"v1\"", 1});
  std::ranges::sort(page.objects, {}, &ListedObject::key);
  originals.add(db, page, true);
  unsigned reads = 0;
  originals.read = [&](FileKey id, ListedObject) -> kj::Promise<std::optional<ltx::Metadata>> {
    KJ_REQUIRE(which == Upgrade::CONFLICT && id.file.end == 3);
    ++reads;
    auto format = ltx::codec().outputFormat();
    return std::optional(ltx::Metadata{{format.version, format.flags, 512, 1, 3, 3,
        stream.images[0].checksum, 1000}, {}, {stream.images[1].checksum ^ 1, 1}});
  };
  auto settle = [&] {
    settleReplayedOwner(stream, head.term, holder, history, replay, *budget,
        [&](OwnerAction action) -> kj::Promise<std::shared_ptr<const OwnerFileReply>> {
      OwnerFileJob job{*epoch, epoch, space, db, term, 0, action};
      auto reply = job.run(temp);
      job.verify(reply);
      return std::make_shared<const OwnerFileReply>(std::move(reply));
    }, [] { return true; }, &originals).wait(wait);
  };
  auto archive = std::filesystem::path(temp) / OwnerFiles::SUPERSEDED;
  if (which == Upgrade::NO_LINE || which == Upgrade::CONFLICT) {
    auto error = kj::runCatchingExceptions(settle);
    KJ_REQUIRE(error != kj::none && reads == unsigned(which == Upgrade::CONFLICT) &&
        journal.read() == stream.evidence && records.read(2) && records.read(3) &&
        !budget->reserve(db, head.term, 1) && !std::filesystem::exists(archive));
    return;
  }
  if (which == Upgrade::FRONT) {
    replay.back().second.checksum ^= 1;
    KJ_REQUIRE(kj::runCatchingExceptions(settle) != kj::none && journal.read() == stream.evidence &&
        !std::filesystem::exists(archive));
    replay.back().second.checksum ^= 1;
  }
  auto name = [](unsigned n) { return ownerStem(db, term) + "-" + std::to_string(n) + ".commit"; };
  auto day = SettlementLinks::today();
  if (which == Upgrade::SNAPSHOT) {
    // A conflicting destination for 2 leaves the first link (3) in
    // place. Neither the durable receipt nor a charge may change.
    SettlementLinks links(*root, OwnerFiles::SUPERSEDED, day);
    auto conflict = std::filesystem::path(temp) / links.sync() / name(2);
    std::ofstream(conflict) << "unrelated";
    KJ_REQUIRE(kj::runCatchingExceptions(settle) != kj::none && journal.read() == stream.evidence &&
        records.read(2) && records.read(3) && !budget->reserve(db, head.term, 1));
    KJ_REQUIRE(std::filesystem::equivalent(conflict.parent_path() / name(3),
        std::filesystem::path(temp) / "owner-records" / name(3)));
    std::filesystem::remove(conflict);
  }
  settle();
  auto saved = journal.read();
  KJ_REQUIRE(saved.published == 1 && saved.settled == 3 && saved.deletion == DeletionBasis::SUPERSEDED);
  KJ_REQUIRE(!records.read(2) && !records.read(3) && budget->reserve(db, head.term, total));
  settle();  // lost reply cannot require the original names again
  auto restored = OwnerInventory::load(temp);
  KJ_REQUIRE(restored.streams.at(0).evidence == saved && restored.streams.front().bytes.empty());
  KJ_REQUIRE(std::filesystem::exists(archive), "missing retained owner records");
  auto folder = std::filesystem::directory_iterator(archive)->path();
  auto copy = fs->getRoot().openSubdir(fs->getCurrentPath().evalNative(folder.c_str()), kj::WriteMode::MODIFY);
  for (auto n: {2, 3}) {
    auto record = journal::read(*copy, kj::Path::parse(name(n).c_str()), db, 0, term, n);
    KJ_REQUIRE(record.has_value() && record->postChecksum == stream.images.at(n - 2).checksum);
  }
  std::filesystem::last_write_time(folder / name(2),
      std::filesystem::file_time_type::clock::now() - std::chrono::days(30));
  SettlementLinks::expire(temp, OwnerFiles::SUPERSEDED, day + std::chrono::days(7));
  KJ_REQUIRE(std::filesystem::exists(folder / name(2)));
  SettlementLinks::expire(temp, OwnerFiles::SUPERSEDED, day + std::chrono::days(8));
  KJ_REQUIRE(!std::filesystem::exists(folder));
}

void firstHigherLine() {
  // The answered head stays at 4. Its predecessor at 2 is the first
  // higher-term line for the term-7 owner, even after term 8 wrote 2–3.
  Term current{9};
  File head{File::CUT, 4, 4, current, serving};
  File line{File::CUT, 2, 2, serving, term};
  std::vector<ReplayedFile> replay;
  auto history = selected({cut.file, first.file, line, {File::SMALL_LOG, 2, 3, serving}, head}, replay);
  auto& chain = history.plan().cutChain;
  KJ_REQUIRE(chain.size() == 3 && chain[0] == head && chain[1] == line && history.plan().through == 3);
  ShardOpenings holder{{db.object.namespaceId, 0}, 1, current};
  holder.answered({db, head}, current);
  auto verify = [&](uint64_t published) {
    return SelectedOwnerCut::verify(history, current, holder, {db, term, true, 3, published}, 3);
  };
  KJ_REQUIRE(verify(1).receipt().settled == 3);
  for (uint64_t published: {0, 2}) {
    auto error = kj::runCatchingExceptions([&] { verify(published); });
    KJ_REQUIRE(error != kj::none &&
        KJ_ASSERT_NONNULL(error).getDescription().contains("unproved owner exclusion"));
  }
  holder.partnersChanged(current, current + 1);
  KJ_REQUIRE(kj::runCatchingExceptions([&] { verify(1); }) != kj::none);
  ++current;
  KJ_REQUIRE(verify(1).receipt().settled == 3);
  holder.release();
  holder.acquire(++current);
  KJ_REQUIRE(kj::runCatchingExceptions([&] { verify(1); }) != kj::none);
  holder.answered({db, {File::CUT, 4, 4, current, serving}}, current);
  KJ_REQUIRE(kj::runCatchingExceptions([&] { verify(1); }) != kj::none);
}

void laterLogs() {
  // Term 8 began at 4. Record 2 of term 7 was in the bucket, and record 3 as
  // well, and the owner of term 8 has merged and removed both.
  File line{File::CUT, 4, 4, serving, term};
  auto verify = [&](std::vector<File> files, uint64_t published, uint64_t last) {
    std::vector<ReplayedFile> replay;
    files.insert(files.end(), {cut.file, line});
    auto history = selected(std::move(files), replay);
    ShardOpenings holder{{db.object.namespaceId, 0}, 1, serving};
    holder.answered({db, line}, serving);
    return SelectedOwnerCut::verify(history, serving, holder, {db, term, true, last, published}, last).receipt();
  };
  auto refused = [&](std::vector<File> files, uint64_t published, uint64_t last) {
    auto error = kj::runCatchingExceptions([&] { verify(std::move(files), published, last); });
    KJ_REQUIRE(error != kj::none &&
        KJ_ASSERT_NONNULL(error).getDescription().contains("unproved owner exclusion"));
  };
  const File merged{File::MERGED_LOG, 2, 5, serving}, second{File::SMALL_LOG, 2, 2, term};
  const File third{File::SMALL_LOG, 3, 3, term}, later{File::SMALL_LOG, 4, 4, serving};
  for (uint64_t last: {2, 3, 4}) {
    // 4 is past the line. It never counted.
    auto receipt = verify({first.file, merged}, 1, last);
    KJ_REQUIRE(receipt.settled == last && receipt.published == 1 && receipt.deletion == DeletionBasis::SUPERSEDED);
  }
  // Two later logs, one after the other.
  KJ_REQUIRE(verify({first.file, {File::MERGED_LOG, 2, 2, serving}, {File::MERGED_LOG, 3, 4, serving}}, 1, 3).settled == 3);
  // The first merge ended before the line. The rest is there as it was.
  KJ_REQUIRE(verify({first.file, {File::MERGED_LOG, 2, 2, serving}, third, later}, 1, 3).settled == 3);
  // The originals are there. They were not credited, so something is wrong.
  refused({first.file, second, third, later}, 1, 3);
  // The later log leaves a hole that only a file of this term fills.
  refused({first.file, second, {File::MERGED_LOG, 3, 4, serving}}, 1, 3);
  // A merge of this term is no better than its originals.
  refused({first.file, {File::MERGED_LOG, 2, 3, term}, later}, 1, 3);
}

void snapshotLine() {
  // The higher snapshot fences the cut at 2. A later opening at 4
  // cannot by itself explain why the old owner lost records 2 and 3.
  File line{File::CUT, 2, 2, serving, term};
  File snapshot{File::SNAPSHOT, 1, 1, 9};
  File head{File::CUT, 4, 4, 10, serving};
  std::vector<ReplayedFile> replay;
  auto history = selected({cut.file, first.file, line, snapshot, {File::SMALL_LOG, 2, 3, 9}, head}, replay);
  ShardOpenings holder{{db.object.namespaceId, 0}, 1, head.term};
  holder.answered({db, head}, head.term);
  KJ_REQUIRE(history.plan().snapshot == snapshot && history.plan().cutChain.size() == 1);
  auto verify = [&](uint64_t published) {
    return SelectedOwnerCut::verify(history, head.term, holder, {db, term, true, 3, published}, 3);
  };
  KJ_REQUIRE(verify(1).receipt().settled == 3);
  for (uint64_t wrong: {0, 2}) {
    KJ_REQUIRE(kj::runCatchingExceptions([&] { verify(wrong); }) != kj::none);
  }

  // A later, selected snapshot cannot erase the earlier line.
  replay.clear();
  File latest{File::SNAPSHOT, 1, 3, head.term};
  auto replaced = selected({cut.file, first.file, line, snapshot, latest, head}, replay);
  KJ_REQUIRE(replaced.plan().snapshot == latest);
  RetainedListing inputs;
  inputs.streams.emplace(term, RetainedListing::Stream{1, 3});
  inputs.streams.emplace(serving, RetainedListing::Stream{1, 3});
  inputs.add(db, {{{key(FileKey{db, snapshot}), 0, "\"v1\"", 1}}, {}, "more"}, true);
  inputs.add(db, {{{key(FileKey{db, latest}), 0, "\"v1\"", 1}}, {}, {}}, false);
  auto earlier = inputs.streams.at(term).higherSnapshot;
  KJ_REQUIRE(earlier == snapshot);
  auto proof = SelectedOwnerCut::verify(replaced, head.term, holder, {db, term, true, 3, 1}, 3, earlier);
  KJ_REQUIRE(proof.receipt().settled == 3);

  // The answered cut itself can leave the chain after renewal.
  replay.clear();
  auto renewed = selected({cut.file, first.file, line, snapshot}, replay);
  ShardOpenings original{{db.object.namespaceId, 0}, 1, serving};
  original.answered({db, line}, serving);
  original.partnersChanged(serving, 9);
  KJ_REQUIRE(SelectedOwnerCut::verify(renewed, 9, original, {db, term, true, 3, 1}, 3).receipt().settled == 3);
}

enum class Cleanup { NORMAL, PARTIAL, INDEX_ONLY };

void selectedSuffix(kj::WaitScope& wait, Cleanup cleanup) {
  bool partial = cleanup != Cleanup::NORMAL;
  auto temp = (std::filesystem::temp_directory_path() / "owner-selected-XXXXXX").string();
  KJ_REQUIRE(::mkdtemp(temp.data()) != nullptr);
  KJ_DEFER({ std::error_code ignored; std::filesystem::remove_all(temp, ignored); });
  auto fs = kj::newDiskFilesystem();
  auto path = fs->getCurrentPath().evalNative(temp.c_str()).eval("owner-records");
  auto dir = fs->getRoot().openSubdir(path, kj::WriteMode::CREATE);
  state::NamespaceRegistration space{db.object.namespaceId, "tenant", state::NamespaceRegistration::CLASS, 1, 1};
  auto epoch = std::make_shared<const Member>(Member{"returning", 2});
  OwnerFiles records(*dir, db, term, 0);
  RecoveryJournal journal(*dir, db, term);
  journal.registered(space);
  auto stem = databasePrefix(db);
  std::replace(stem.begin(), stem.end(), '/', '-');
  stem += termDigits(term);
  auto last = kj::Path::parse(kj::str(stem.c_str(), "-3.commit"));
  auto ranges = kj::Path::parse(kj::str(stem.c_str(), ".ranges"));
  auto body = stem + ".ranges\n" + fileName(first.file) + "\n";
  body += sha256Hex(body);
  auto index = dir->openFile(ranges, kj::WriteMode::CREATE);
  index->writeAll(kj::arrayPtr(body.data(), body.size()).asBytes());
  index->sync();
  dir->sync();
  uint64_t pre = 0;
  for (uint64_t n = 1; n <= 3; ++n) {
    std::string page(512, char('a' + n));
    std::string frame(24, 0);
    frame[3] = frame[7] = 1;
    Commit entry{db, 0, term, n, pre, sumOf(page), {1000, 512, frame + page}};
    if (partial && n == 3) journal::install(*dir, last, entry, {}, true);
    else records.append(entry);
    pre = entry.postChecksum;
  }

  auto startup = OwnerInventory::load(temp);
  const auto& stream = startup.streams.at(0);
  const auto charge = ownerRecordBytes(536);
  auto budget = makeNodeUploadBudget(3 * charge);
  startup.restore(*budget);
  File opening{File::CUT, 2, 2, serving, term};
  std::vector<ReplayedFile> replay;
  // The new term reuses position 2. Even identical image bytes there
  // cannot prove publication of the previous term's second record.
  auto history = selected({cut.file, first.file, opening, {File::SMALL_LOG, 2, 2, serving}}, replay);
  OwnerEvidence expected{db, term, true, 3, 1, 3, DeletionBasis::SUPERSEDED};
  if (partial) {
    // Construct the durable state between two removals. The terminal
    // position outlives the only file that established admission 3.
    records.published(first, 0);
    ShardOpenings holder{{db.object.namespaceId, 0}, 1, serving};
    holder.answered({db, opening}, serving);
    auto proof = SelectedOwnerCut::verify(history, serving, holder, journal.read(), 3);
    journal.settle(proof);
    auto shorter = expected;
    shorter.settled = 0;
    shorter.deletion = DeletionBasis::NONE;
    KJ_REQUIRE(kj::runCatchingExceptions([&] {
      journal.settle(SelectedOwnerCut::verify(history, serving, holder, shorter, 2));
    }) != kj::none);
    dir->remove(last);
    if (cleanup == Cleanup::INDEX_ONLY) dir->remove(kj::Path::parse(kj::str(stem.c_str(), "-2.commit")));
    dir->sync();
    KJ_REQUIRE(records.read(2).has_value() == (cleanup == Cleanup::PARTIAL) &&
        !records.read(3) && journal.read() == expected && dir->exists(ranges));
  } else {
    unsigned calls = 0;
    auto settle = [&](const VerifiedHistory& selected, const File& answered) {
      ShardOpenings holder{{db.object.namespaceId, 0}, 1, answered.term};
      holder.answered({db, answered}, answered.term);
      settleReplayedOwner(stream, serving, holder, selected, replay, *budget,
          [&](OwnerAction action) -> kj::Promise<std::shared_ptr<const OwnerFileReply>> {
        ++calls;
        OwnerFileJob job{*epoch, epoch, space, db, term, 0, action};
        if (std::holds_alternative<SelectedOwnerCut>(action)) {
          KJ_REQUIRE(journal.read().published == 1 && !records.read(1));
          KJ_REQUIRE(dir->exists(ranges) == !journal.read().settled);
          if (!journal.read().settled) {
            KJ_REQUIRE(records.read(2).has_value() && records.read(3) && !budget->reserve(db, serving, charge + 1));
          }
        } else {
          KJ_REQUIRE(std::get<OwnerCoverage>(action).accepted == first);
        }
        auto reply = job.run(temp);
        job.verify(reply);
        if (calls == 2) {
          KJ_REQUIRE(reply.evidence == expected && !dir->exists(ranges) &&
              !budget->reserve(db, serving, charge + 1));
        }
        return std::make_shared<const OwnerFileReply>(std::move(reply));
      }, [] { return true; }).wait(wait);
    };
    auto reject = [&](const VerifiedHistory& selected, const File& answer) {
      KJ_REQUIRE(kj::runCatchingExceptions([&] { settle(selected, answer); }) != kj::none &&
          !calls && !journal.read().published && !budget->reserve(db, serving, 1));
    };
    reject(history, cut.file);
    auto complete = std::exchange(replay, {});
    auto missing = selected({cut.file, first.file}, replay);
    reject(missing, opening);
    replay.clear();
    auto gap = selected({cut.file, first.file, {File::SMALL_LOG, 2, 2, term},
        {File::CUT, 3, 3, serving, term}}, replay);
    reject(gap, opening);
    replay = std::move(complete);
    settle(history, opening);
    KJ_REQUIRE(calls == 2 && journal.read() == expected && !records.read(2) && !records.read(3));
    settle(history, opening);
    auto wrong = expected;
    wrong.published = 2;
    KJ_REQUIRE(kj::runCatchingExceptions([&] { budget->recoverSuperseded(wrong); }) != kj::none);
    KJ_REQUIRE(calls == 3 && !budget->reserve(db, term, 1) && budget->reserve(db, serving, 3 * charge));
    KJ_REQUIRE(kj::runCatchingExceptions([&] {
      journal.published({db, {File::SMALL_LOG, 2, 3, term}});
    }) != kj::none);
  }
  for (unsigned pass = 0; pass < 2; ++pass) {
    auto restored = OwnerInventory::load(temp);
    KJ_REQUIRE(restored.streams.size() == 1 && restored.streams[0].evidence == expected &&
        restored.streams[0].bytes.empty() && !records.read(2) && !records.read(3) && !dir->exists(ranges));
    auto fresh = makeNodeUploadBudget(3 * charge);
    restored.restore(*fresh);
    KJ_REQUIRE(!fresh->reserve(db, term, 1) && fresh->reserve(db, serving, 3 * charge));
  }
  // Reopen the frozen journals as departure does. The selected cut for
  // db cannot discharge the sibling that has not opened in the new term.
  Database sibling{{space.namespaceId, std::string(64, 'a')}, 0};
  RecoveryJournal cold(*dir, sibling, term);
  cold.registered(space);
  cold.endsAt(1);
  TermRecord old{{space.namespaceId, 0}, term, {epoch->nodeId, 1}, "original",
      std::string(32, 'a'), {"peer"}, 1};
  TermRecord next = old;
  next.number = serving;
  next.owner = *epoch;
  OwnerIndexJob job{*epoch, epoch, space, old, {}};
  unsigned reads = 0;
  Handover handover{1,
    [&](TermRecord holder, size_t offset) -> kj::Promise<std::optional<Handover::Page>> {
      KJ_REQUIRE(holder == old && offset < 2);
      return std::optional{Handover::Page{2, {{offset ? sibling : db, term, offset ? 1u : 3u}}}};
    },
    [&](Database database, Term t) -> kj::Promise<OwnerEvidence> {
      ++reads;
      return RecoveryJournal(*dir, database, t).read();
    }, {}};
  KJ_REQUIRE(kj::runCatchingExceptions([&] { handover.verify(old, next).wait(wait); }) != kj::none &&
      reads == 2, "selected cut supplied a sibling publication");
  cold.published({sibling, {File::SMALL_LOG, 1, 1, term}});
  auto frozen = runIndex(temp, job).index;
  handover.page = [&](TermRecord holder, size_t offset) -> kj::Promise<std::optional<Handover::Page>> {
    return std::optional{frozen->page(holder, offset)};
  };
  KJ_REQUIRE(frozen->page(old, 0).total == 2);
  KJ_REQUIRE(kj::runCatchingExceptions([&] { handover.verify(old).wait(wait); }) != kj::none,
      "selected cut authorized a release");
  handover.verify(old, next).wait(wait);
}

// The later merge hides 11 only. Validate its original before crediting
// the still-selected 12, without reading either 10 or 12 again.
void partialMerge(kj::WaitScope& wait) {
  File base{File::SMALL_LOG, 1, 10, term};
  File hidden{File::SMALL_LOG, 11, 11, term};
  File visible{File::SMALL_LOG, 12, 12, term};
  File merge{File::MERGED_LOG, 1, 11, serving};
  File head{File::CUT, 13, 13, 9, term};
  std::vector<File> files{cut.file, base, hidden, visible, merge, head};
  std::vector<ReplayedFile> replay;
  auto history = selected(files, replay);
  KJ_REQUIRE(replay.size() == 2 && replay[0].first == merge && replay[1].first == visible);
  auto dir = kj::newInMemoryDirectory(kj::systemPreciseCalendarClock());
  RecoveryJournal journal(*dir, db, term);
  journal.registered({db.object.namespaceId, "tenant", state::NamespaceRegistration::CLASS, 1, 1});
  journal.endsAt(12);
  journal.published({db, base});
  OwnerInventory inventory;
  auto& stream = inventory.streams.emplace_back(OwnerInventory::Retained{
      journal.read(), 0, {100, 100}, {replay[0].second, replay[1].second}});
  stream.firstPreChecksum = sumOf(std::string(512, 'a' + 10));
  auto budget = makeNodeUploadBudget(200);
  inventory.restore(*budget);
  ShardOpenings holder{{db.object.namespaceId, 0}, 1, head.term};
  holder.answered({db, head}, head.term);
  ObjectListingPage page;
  for (auto& file: files) page.objects.push_back({key(FileKey{db, file}), 0, "\"v1\"", 1});
  std::ranges::sort(page.objects, {}, &ListedObject::key);
  RetainedListing originals;
  originals.streams.emplace(term, RetainedListing::Stream{10, 12});
  originals.add(db, page, true);
  unsigned reads = 0;
  originals.read = [&](FileKey id, ListedObject) -> kj::Promise<std::optional<ltx::Metadata>> {
    KJ_REQUIRE(id.file == hidden && ++reads == 1);
    auto format = ltx::codec().outputFormat();
    return std::optional(ltx::Metadata{{format.version, format.flags, 512, 1, 11, 11,
        stream.firstPreChecksum, 1000}, {}, {stream.images.front().checksum, 1}});
  };
  settleReplayedOwner(stream, head.term, holder, history, replay, *budget,
      [&](OwnerAction action) -> kj::Promise<std::shared_ptr<const OwnerFileReply>> {
    auto& proof = std::get<OwnerCoverage>(action);
    KJ_REQUIRE(proof.previous == journal.read().published &&
        proof.accepted.file == (proof.previous == 10 ? hidden : visible));
    journal.published(proof.accepted);
    return std::make_shared<const OwnerFileReply>(OwnerFileReply{journal.read()});
  }, [] { return true; }, &originals).wait(wait);
  KJ_REQUIRE(reads == 1 && journal.read().published == 12 && stream.trimmed == 12 &&
      budget->reserve(db, head.term, 200));
}

void selectedReplay(kj::WaitScope& wait) {
  std::vector<ReplayedFile> replay;
  auto history = selected({cut.file, first.file, {File::SMALL_LOG, 2, 2, term},
      {File::CUT, 3, 3, serving, term}}, replay);
  auto dir = kj::newInMemoryDirectory(kj::systemPreciseCalendarClock());
  RecoveryJournal journal(*dir, db, term);
  journal.registered({db.object.namespaceId, "tenant", state::NamespaceRegistration::CLASS, 1, 1});
  journal.endsAt(2);
  OwnerInventory inventory;
  auto& stream = inventory.streams.emplace_back(OwnerInventory::Retained{
      journal.read(), 0, {100, 100}, {replay.at(0).second, replay.at(1).second}});
  auto budget = makeNodeUploadBudget(200);
  inventory.restore(*budget);
  auto settle = [&] {
    ShardOpenings holder{{db.object.namespaceId, 0}, 1, serving};
    holder.answered({db, history.plan().cutChain.front()}, serving);
    settleReplayedOwner(stream, serving, holder, history, replay, *budget,
        [&](OwnerAction action) -> kj::Promise<std::shared_ptr<const OwnerFileReply>> {
      journal.published(std::get<OwnerCoverage>(action).accepted);
      return std::make_shared<const OwnerFileReply>(OwnerFileReply{journal.read()});
    }, [] { return true; }).wait(wait);
  };
  stream.images.back().checksum ^= 1;
  KJ_REQUIRE(kj::runCatchingExceptions(settle) != kj::none && !journal.read().published &&
      !stream.pendingTrim && !stream.trimmed && !budget->reserve(db, serving, 1));
  stream.images.back().checksum ^= 1;
  settle();
  KJ_REQUIRE(journal.read().published == 2 && stream.trimmed == 2 && budget->reserve(db, serving, 200));
}

// This machine has lost record 3 with its power, and the partners have
// brought it to the bucket.
void bucketAhead(kj::WaitScope& wait) {
  File one{File::SMALL_LOG, 1, 1, term}, two{File::SMALL_LOG, 2, 2, term}, three{File::SMALL_LOG, 3, 3, term};
  File both{File::SMALL_LOG, 2, 3, term}, merge{File::MERGED_LOG, 1, 3, serving};
  File head{File::CUT, 4, 4, Term{9}, term};
  std::vector<ReplayedFile> images;
  selected({cut.file, one, two, three, head}, images);
  for (auto& files: std::vector<std::vector<File>>{{one, two, three}, {one, both}, {one, both, merge}}) {
    auto dir = kj::newInMemoryDirectory(kj::systemPreciseCalendarClock());
    RecoveryJournal journal(*dir, db, term);
    journal.registered({db.object.namespaceId, "tenant", state::NamespaceRegistration::CLASS, 1, 1});
    journal.endsAt(2);
    OwnerInventory inventory;
    auto& stream = inventory.streams.emplace_back(OwnerInventory::Retained{
        journal.read(), 0, {100, 100}, {images.at(0).second, images.at(1).second}});
    auto budget = makeNodeUploadBudget(200);
    inventory.restore(*budget);
    auto all = files;
    all.push_back(cut.file);
    all.push_back(head);
    std::vector<ReplayedFile> replay;
    auto history = selected(all, replay);
    ObjectListingPage page;
    for (auto& file: all) page.objects.push_back({key(FileKey{db, file}), 0, "\"v1\"", 1});
    std::ranges::sort(page.objects, {}, &ListedObject::key);
    RetainedListing originals;
    originals.streams.emplace(term, RetainedListing::Stream{0, 2});
    originals.add(db, page, true);
    originals.read = [&](FileKey id, ListedObject) -> kj::Promise<std::optional<ltx::Metadata>> {
      auto format = ltx::codec().outputFormat();
      auto& file = id.file;
      return std::optional(ltx::Metadata{{format.version, format.flags, 512, 1, file.start, file.end,
          file.start > 1 ? images.at(file.start - 2).second.checksum : 0, 1000}, {},
          {images.at(file.end - 1).second.checksum, 1}});
    };
    ShardOpenings holder{{db.object.namespaceId, 0}, 1, head.term};
    holder.answered({db, head}, head.term);
    settleReplayedOwner(stream, head.term, holder, history, replay, *budget,
        [&](OwnerAction action) -> kj::Promise<std::shared_ptr<const OwnerFileReply>> {
      auto& proof = std::get<OwnerCoverage>(action);
      OwnerFiles(*dir, db, term, 0).published(proof.accepted, proof.previous);
      return std::make_shared<const OwnerFileReply>(OwnerFileReply{journal.read()});
    }, [] { return true; }, &originals).wait(wait);
    KJ_REQUIRE(stream.trimmed == 2 && journal.read().published >= 2 && budget->reserve(db, head.term, 200));
  }
}

}  // namespace

int main(int argc, char** argv) {
  auto io = kj::setupAsyncIo();
  if (argc == 2 && std::string_view(argv[1]) == "noise") {
    recover(io, Case::NOISE);
    return 0;
  }
  if (argc == 2 && std::string_view(argv[1]) == "selected-replay") {
    selectedReplay(io.waitScope);
    partialMerge(io.waitScope);
    bucketAhead(io.waitScope);
    partnerPrefix(io.waitScope);
    partnerPrefix(io.waitScope, File{File::MERGED_LOG, 1, 55, Term{9}});
    partnerPrefix(io.waitScope, File{File::SNAPSHOT, 1, 55, Term{9}});
    partnerPrefix(io.waitScope, {}, true);
    for (auto which: {Upgrade::MERGE, Upgrade::SNAPSHOT, Upgrade::NO_CUT, Upgrade::CONFLICT,
             Upgrade::NO_LINE, Upgrade::LATE_CUT, Upgrade::FRONT}) upgrade(io.waitScope, which);
    firstHigherLine();
    snapshotLine();
    laterLogs();
    selectedSuffix(io.waitScope, Cleanup::NORMAL);
    selectedSuffix(io.waitScope, Cleanup::PARTIAL);
    selectedSuffix(io.waitScope, Cleanup::INDEX_ONLY);
    return 0;
  }
  KJ_REQUIRE(argc == 1);
  recover(io, Case::BOUNDED);
  for (auto facet: {Facet::LIVE, Facet::MARKED, Facet::REQUESTED, Facet::PARENT_MARKED, Facet::LATE_MARK}) {
    recover(io, Case::PACK, facet);
  }
  boundedReplay(io);
  stoppedMergeReplay(io);
  movingListing(io);
  for (auto which: {Case::EARLIER, Case::PRESSURE, Case::TWO_SLOTS, Case::NO_ROOM, Case::PACK, Case::SPLIT,
           Case::LAST_SLOT, Case::REWRITE, Case::SHRINK, Case::DISTINCT, Case::RETRY, Case::LONGER,
           Case::PARTIAL, Case::MISMATCH}) {
    recover(io, which);
  }
}
