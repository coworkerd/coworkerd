#include "owner-handover.h"
#include "replay-job.h"

#include <kj/compat/http.h>
#include <kj/thread.h>

#include <map>
#include <unistd.h>

namespace {
using namespace coworkerd;
using namespace coworkerd::data;

const Database db{{std::string(64, 'a'), std::string(64, 'b')}, 0};
const Term term{WRITE_GENERATION, 7};
const FileKey cut{db, {File::CUT, 1, 1, term}};
const FileKey first{db, {File::SMALL_LOG, 1, 1, term}};

// Run the production prior reader on its own worker. Only the bucket
// is simulated. Count starts of pinned files separately from listings.
struct Bucket final: kj::HttpService {
  kj::HttpHeaderTable table;
  std::map<std::string, std::string> files{{key(cut), "cut"}};
  std::vector<bool> visibility;
  unsigned lists = 0, heads = 0, reads = 0, puts = 0;
  unsigned omitOnList = 0;
  std::string noSize, noTag;
  unsigned hideThrough = 0;
  std::vector<uint64_t> hints;

  kj::Promise<void> request(kj::HttpMethod method, kj::StringPtr url, const kj::HttpHeaders& headers,
      kj::AsyncInputStream& input, Response& response) override {
    auto path = std::string(url.cStr());
    kj::HttpHeaders out(table);
    if (path.contains("list-type=2")) {
      KJ_REQUIRE(method == kj::HttpMethod::GET && path.contains("prefix=do%2F"));
      bool visible = lists >= visibility.size() || visibility[lists];
      ++lists;
      std::string xml = "<ListBucketResult><IsTruncated>false</IsTruncated>";
      for (auto& [name, value]: files) {
        if (!visible && name == key(first)) continue;
        if (lists <= hideThrough && name != key(first) && name != key(cut)) continue;
        xml += "<Contents><Key>" + name + "</Key><LastModified>2026-03-01T12:34:00.987Z</LastModified>";
        if (lists != omitOnList || name != noSize) {
          xml += "<Size>" + std::to_string(value.size()) + "</Size>";
        }
        if (lists != omitOnList || name != noTag) xml += "<ETag>v1</ETag>";
        xml += "</Contents>";
      }
      xml += "</ListBucketResult>";
      auto output = response.send(200, "OK", out, xml.size());
      co_await output->write(kj::arrayPtr(xml.data(), xml.size()).asBytes());
      co_return;
    }
    if (auto query = path.find('?'); query != std::string::npos) path.resize(query);
    KJ_REQUIRE(path.starts_with("/unit/"));
    if (method == kj::HttpMethod::PUT) {
      auto name = path.substr(6);
      auto body = co_await input.readAllBytes();
      auto id = std::get<FileKey>(*parseKey(name));
      KJ_REQUIRE(!files.contains(name) && id.database == db && id.file.term == term &&
          id.file.kind == File::SMALL_LOG && !hints.empty() && hints.back() >= id.file.end,
          "repeated upload or missing hint");
      ++puts;
      files.emplace(name, std::string(reinterpret_cast<const char*>(body.begin()), body.size()));
      response.send(200, "OK", out, uint64_t(0));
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

  kj::Promise<std::shared_ptr<const PriorHistory>> capture() {
    ReplayJob job{db, term, *epoch, epoch, attempt};
    job.prior = true;
    auto pair = kj::newPromiseAndCrossThreadFulfiller<std::shared_ptr<const ReplayReply>>();
    kj::Thread worker([job, config = config, done = kj::mv(pair.fulfiller)]() mutable {
      try {
        done->fulfill(replayDatabase(job, std::move(config), std::filesystem::temp_directory_path(),
            [] { return true; }));
      } catch (...) {
        done->reject(kj::getCaughtExceptionAsKj());
      }
    });
    auto reply = co_await pair.promise;
    co_return reply->prior;
  }
};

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

// Exercise the last free planning slot without making 131,071 HTTP
// requests. Resolve every selected predecessor with the real planner,
// checking the actual uploaded LTX against its independent page checksum.
std::shared_ptr<const PriorHistory> fullPlan(const Bucket& bucket, unsigned& reads) {
  std::vector<ListedObject> listing{{key(cut), 0, "\"cut\"", 3}};
  for (uint64_t n = 1; n < MAX_PLANNING_RECORDS; ++n) {
    listing.push_back({key(FileKey{db, {File::SMALL_LOG, n, n, term}}), 0, "\"old\"", 1});
  }
  for (auto& [name, bytes]: bucket.files) {
    if (name != key(cut)) listing.push_back({name, 0, "\"v1\"", bytes.size()});
  }
  auto before = sumOf(std::string(512, 'a'));
  auto selected = VerifiedHistory::resolve(db, listing, [&](const FileKey& id, const ListedObject& item) {
    ++reads;
    if (id.file.end < MAX_PLANNING_RECORDS) {
      return AppliedFile{{true, id.file.start == 1 ? 0 : before, before, before}, 512, 1, 1};
    }
    const auto& bytes = bucket.files.at(item.key);
    uint64_t actual = 0;
    auto result = ltx::codec().read(bytes.size(), [&](uint64_t offset, uint64_t size) {
      return bytes.substr(offset, size);
    }, [&](uint32_t n, std::string_view page) {
      KJ_REQUIRE(n == 1);
      actual = sumOf(page);
    });
    KJ_REQUIRE(result.header.first == id.file.start && result.header.last == id.file.end);
    return AppliedFile{{true, result.header.preChecksum, result.trailer.postChecksum, actual}, 512, 1, 1};
  });
  return std::make_shared<const PriorHistory>(PriorHistory{
      std::get<VerifiedHistory>(std::move(selected)), std::move(listing)});
}

enum class Case { PACK, SPLIT, WINDOW, RETRY, MISMATCH, LAST_SLOT };

void recover(kj::AsyncIoContext& io, Case which) {
  Fixture f(io);
  auto& bucket = f.bucket;
  auto& wait = io.waitScope;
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
  const uint64_t base = which == Case::LAST_SLOT ? MAX_PLANNING_RECORDS - 1 : 1;
  const uint64_t end = base + (which == Case::LAST_SLOT ? 2 : 4);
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
  for (uint64_t n = base + 1; n <= end; ++n) {
    uint32_t size = which == Case::SPLIT && n > base + 2 ? 1024 : 512;
    std::string page(size, char('a' + n - base));
    auto post = sumOf(page);
    std::string frame(24, 0);
    frame[3] = frame[7] = 1;
    frame += page;
    total += ownerRecordBytes(frame.size());
    records.append({db, 0, term, n, pre, post, {sample(n), size, frame, n == end ? 0 : n}});
    pre = post;
  }

  auto startup = OwnerInventory::load(temp);
  auto budget = makeNodeUploadBudget(total);
  startup.restore(*budget);
  auto& saved = startup.streams.at(0);
  TermRecord old{{space.namespaceId, 0}, term.number, {"owner", 1}, "original",
      std::string(32, 'a'), "restart", 1, {}, 0, {}, 0};
  OwnerIndexJob index{*f.epoch, f.epoch, space, old, {}};
  auto roster = OwnerIndexReply::run(temp, index).index;
  auto stream = roster->page(old, 0).streams.at(0);
  Handover frozen{1,
    [&](TermRecord holder, size_t offset) -> kj::Promise<std::optional<Handover::Page>> {
      return std::optional{roster->page(holder, offset)};
    },
    [&](Database database, Term epoch) -> kj::Promise<OwnerEvidence> {
      auto job = index;
      job.read = OwnerIndexJob::Read{roster, database, epoch};
      return OwnerIndexReply::run(temp, job).evidence.value();
    }, {}};
  ObjectStore objects(f.config, io.provider->getNetwork(), io.provider->getTimer());
  auto store = makeUploadStore(objects, "unit");
  bool loseSave = which == Case::RETRY;
  unsigned captures = 0;
  RetainedOwner worker{*budget, *store, {30000, 64, 32u << 20, 4u << 20, 300000, 0, 68u << 20},
    [&](OwnerAction action) -> kj::Promise<std::shared_ptr<const OwnerFileReply>> {
      OwnerFileJob job{*f.epoch, f.epoch, space, db, term, 0, action};
      if (auto file = std::get_if<OwnerCoverage>(&action); file && loseSave) {
        journal.published(file->accepted);
        loseSave = false;
        KJ_FAIL_REQUIRE("interrupted trim");
      }
      auto result = job.run(temp);
      job.verify(result);
      return std::make_shared<const OwnerFileReply>(std::move(result));
    },
    [&]() -> kj::Promise<std::shared_ptr<const PriorHistory>> {
      ++captures;
      if (which == Case::LAST_SLOT) co_return fullPlan(bucket, bucket.reads);
      if ((which == Case::MISMATCH && captures == 2) || (which == Case::RETRY && captures == 4)) {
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
          hint.commit == base + bucket.hints.size() + 1, "wrong alarm order");
      bucket.hints.push_back(hint.commit);
      return kj::READY_NOW;
    }, [] { return true; }};
  if (which == Case::WINDOW) worker.policy.singleRequestBytes = 1024;
  if (which == Case::LAST_SLOT) worker.policy.singleRequestBytes = 696;
  auto run = [&] { worker.recover(stream, saved, frozen).wait(wait); };
  auto blocked = [&] {
    KJ_REQUIRE(kj::runCatchingExceptions(run) != kj::none && records.read(end).has_value() &&
        !budget->reserve(db, term, 1), "returned credit without durable proof");
  };
  if (which == Case::RETRY) {
    // Two scans before upload and two missing the PUT. On retry
    // the new log arrives between scans five and six (A/B/B).
    bucket.hideThrough = 5;
    blocked();
    KJ_REQUIRE(journal.read().published == base && bucket.puts == 1 && loseSave, "trusted PUT reply");
    blocked();
    KJ_REQUIRE(bucket.lists == 7 && bucket.puts == 1 && !loseSave && journal.read().published == end,
        "missed late publication on settlement retry");
    // The journal is ahead of the refund. Even here, a different
    // replayed image cannot spend the original term's startup charge.
    blocked();
  }
  if (which == Case::MISMATCH) {
    blocked();
    KJ_REQUIRE(journal.read().published == base && bucket.puts == 1, "trusted another owner image");
  }
  run();
  frozen.verify(old).wait(wait);
  KJ_REQUIRE(journal.read().published == end && !records.read(base + 1) && !records.read(end) &&
      budget->reserve(db, term, total) != nullptr, "did not settle exact startup debt");
  auto logs = which == Case::SPLIT || which == Case::WINDOW ? 2u : 1u;
  KJ_REQUIRE(bucket.puts == logs && bucket.hints.size() == end - base, "lost upload batching");
  for (auto& [name, bytes]: bucket.files) {
    if (name == key(cut) || name == key(first)) continue;
    auto log = std::get<FileKey>(*parseKey(name));
    auto encoded = ltx::codec().read(bytes.size(), [&](uint64_t offset, uint64_t size) {
      return bytes.substr(offset, size);
    }, [](auto, auto) {});
    KJ_REQUIRE(encoded.header.timestampMs == sample(log.file.end), "resampled retained commit");
  }
  if (which != Case::RETRY && which != Case::MISMATCH) {
    KJ_REQUIRE(captures == 2 && bucket.reads == 2 * base + logs, "replayed prefix per commit");
  }
}

}  // namespace

int main() {
  auto io = kj::setupAsyncIo();
  movingListing(io);
  for (auto which: {Case::PACK, Case::SPLIT, Case::WINDOW, Case::RETRY, Case::MISMATCH, Case::LAST_SLOT}) {
    recover(io, which);
  }
}
