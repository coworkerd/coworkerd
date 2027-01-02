#include "uploader.h"
#include "upload-scratch.h"
#include "upload-pruning.h"
#include "object-store.h"

#include <set>
#include <kj/debug.h>

#include <algorithm>
#include <array>
#include <map>

namespace {
using namespace coworkerd::data;

constexpr uint64_t MiB = 1024 * 1024;
constexpr UploadPolicy policy{30000, 64, 32 * MiB, 4 * MiB, 5 * 60 * 1000, 0, 32 * MiB};

void thresholds() {
  using enum UploadAction;
  UploadState state{64 * MiB};
  auto expect = [&](UploadAction action) { KJ_REQUIRE(nextUpload(policy, state) == action); };
  state.sinceUploadMs = policy.intervalMs;
  expect(NONE);
  state.dirty = true;
  --state.sinceUploadMs;
  expect(NONE);
  ++state.sinceUploadMs;
  expect(SMALL_LOG);
  state.dirty = false;
  state.smallCount = 63;
  state.selectedLogBytes = state.smallBytes = 63 * 4096;
  expect(NONE);
  ++state.smallCount;
  expect(MERGE);
  state.smallCount = 8;
  state.selectedLogBytes = state.smallBytes = 32 * MiB - 1;
  expect(NONE);
  state.selectedLogBytes = ++state.smallBytes;
  expect(MERGE);
  state.mergeOrSnapshotActive = true;
  expect(NONE);
  state.mergeOrSnapshotActive = false;
  state.smallBytes = 4096;
  state.smallCount = 1;
  state.selectedLogBytes = state.databaseBytes - 1;
  expect(NONE);
  ++state.selectedLogBytes;
  expect(SNAPSHOT);
  state.databaseBytes = 4096;
  state.selectedLogBytes = 4 * MiB - 1;
  expect(NONE);
  ++state.selectedLogBytes;
  expect(SNAPSHOT);
  state.mergeOrSnapshotActive = true;
  expect(NONE);
  state.dirty = true;
  expect(SMALL_LOG);
  state.dirty = state.mergeOrSnapshotActive = false;
  state.selectedLogBytes = state.smallBytes;
  state.idleMs = policy.idleMs - 1;
  expect(NONE);
  ++state.idleMs;
  expect(MERGE);
  state.smallCount = state.smallBytes = state.selectedLogBytes = 0;
  expect(NONE);
  state.databaseBytes = 64 * MiB;
  state.mergedCount = 1;
  state.selectedLogBytes = state.mergedBytes = policy.mergeBytes;
  expect(NONE);
  ++state.mergedCount;
  expect(MERGE);
  state.idleMs = 0;
  expect(MERGE);
  --state.mergedBytes;
  expect(NONE);
  state.idleMs = policy.idleMs;  // Idleness merges small logs only.
  expect(NONE);
  state.mergedCount = 63;
  expect(NONE);
  ++state.mergedCount;
  expect(MERGE);
  state = {256 * MiB};
  state.selectedSmallLogs = 128;
  expect(NONE);
  ++state.selectedSmallLogs;
  expect(SNAPSHOT);
  ++state.databaseBytes;
  expect(NONE);
}

template <typename F>
void rejects(F operation) {
  KJ_REQUIRE(kj::runCatchingExceptions(operation) != kj::none, "unsafe operation succeeded");
}

// Check the real adapter at its boundary with the store client.
class Wire final: public kj::HttpService {
public:
  kj::HttpHeaderTable::Builder builder;
  kj::HttpHeaderId absent = builder.add("If-None-Match");
  kj::HttpHeaderId etag = builder.add("ETag");
  kj::HttpHeaderId date = builder.add("Date");
  kj::Own<kj::HttpHeaderTable> table = builder.build();
  uint status = 200;
  std::string reply;
  std::string path, body, condition;
  size_t storedSize = 0;
  kj::HttpMethod verb{};
  unsigned requests = 0;

  kj::Promise<void> request(kj::HttpMethod method, kj::StringPtr url, const kj::HttpHeaders& headers,
      kj::AsyncInputStream& input, Response& response) override {
    ++requests;
    verb = method;
    path = url.cStr();
    condition = headers.get(absent).orDefault("").cStr();
    body = (co_await input.readAllText()).cStr();
    if (method == kj::HttpMethod::PUT) storedSize = body.size();
    kj::HttpHeaders out(*table);
    out.setPtr(date, "Mon, 02 Mar 2026 12:34:00 GMT");
    out.setPtr(etag, "\"version\"");
    auto stream = response.send(status == 404 && method == kj::HttpMethod::GET ? 200 : status,
        "test", out, method == kj::HttpMethod::HEAD && status == 200 ? storedSize : reply.size());
    if (method != kj::HttpMethod::HEAD && !reply.empty())
      co_await stream->write(kj::arrayPtr(reply.data(), reply.size()).asBytes());
  }
};

void transport(kj::AsyncIoContext& io) {
  using kj::HttpMethod;
  auto& wait = io.waitScope;
  auto& network = io.provider->getNetwork();
  auto& timer = io.provider->getTimer();
  Wire wire;
  kj::HttpServer server(timer, *wire.table, wire);
  auto listener = network.parseAddress("127.0.0.1", 0).wait(wait)->listen();
  auto serving = server.listenHttp(*listener).eagerlyEvaluate(nullptr);
  coworkerd::ObjectStoreConfig config;
  config.endpoint = "http://127.0.0.1:" + std::to_string(listener->getPort());
  config.accessKey = config.secretKey = "test-only";
  coworkerd::ObjectStore store(config, network, timer);
  const std::string formatBody = R"({"format":17})";
  auto adapter = makeUploadStore(store, formatBody);
  const Database facet{{std::string(64, 'a'), std::string(64, 'b')}, 12};
  auto root = facet;
  root.number = 0;
  const auto prefix = databasePrefix(facet);
  const FacetKey mark{facet, true};
  rejects([&] { adapter->markFacetDeleted({facet, false}).wait(wait); });
  rejects([&] { adapter->facetDeleted({root, true}).wait(wait); });
  wire.status = 200;
  wire.reply.clear();
  const FacetIntentKey intent{facet, uint64_t{0xabcdef12}};
  rejects([&] { adapter->markFacetIntent({root, uint64_t{0xabcdef12}}).wait(wait); });
  KJ_REQUIRE(adapter->markFacetIntent(intent).wait(wait).created);
  KJ_REQUIRE(wire.condition == "*" && wire.path == "/coworkerd/" + key(intent) && wire.body == formatBody);
  KJ_REQUIRE(adapter->facetIntentPresent(intent).wait(wait));
  KJ_REQUIRE(wire.verb == HttpMethod::HEAD && wire.path.starts_with("/coworkerd/" + key(intent)));
  KJ_REQUIRE(adapter->markFacetDeleted(mark).wait(wait).created);
  KJ_REQUIRE(wire.condition == "*" && wire.path == "/coworkerd/" + key(mark) && wire.body == formatBody);
  KJ_REQUIRE(adapter->facetDeleted(mark).wait(wait));
  KJ_REQUIRE(wire.verb == HttpMethod::HEAD && wire.path.starts_with("/coworkerd/" + key(mark)));
  wire.status = 404;
  wire.reply = "<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>";
  KJ_REQUIRE(!adapter->facetDeleted(mark).wait(wait));
  KJ_REQUIRE(!adapter->facetIntentPresent(intent).wait(wait));
  wire.reply.clear();
  wire.status = 204;
  adapter->removeFacetIntent(intent).wait(wait);
  KJ_REQUIRE(wire.verb == HttpMethod::DELETE && wire.path == "/coworkerd/" + key(intent));
  adapter->removeFacetObject(facet, prefix).wait(wait);
  KJ_REQUIRE(wire.verb == HttpMethod::DELETE && wire.path == "/coworkerd/" + prefix);
  adapter->removeFacetObject(facet, prefix + "future/a+b c%2F").wait(wait);
  KJ_REQUIRE(wire.verb == HttpMethod::DELETE && wire.path == "/coworkerd/" + prefix + "future/a%2Bb%20c%252F");
  adapter->removeFacetObject(facet, prefix + "a//.././%2E").wait(wait);
  KJ_REQUIRE(wire.verb == HttpMethod::DELETE && wire.path == "/coworkerd/" + prefix + "a//%2E%2E/%2E/%252E");
  wire.status = 503;
  wire.reply = "<Error><Code>SlowDown</Code></Error>";
  auto prior = wire.requests;
  rejects([&] { adapter->removeFacetObject(facet, prefix + "unknown").wait(wait); });
  KJ_REQUIRE(wire.requests == prior + 1);
  auto count = wire.requests;
  for (auto bad : {databasePrefix(Database{facet.object, 13}) + "x", key(mark), databasePrefix(root) + "x"})
    rejects([&] { adapter->removeFacetObject(facet, bad).wait(wait); });
  rejects([&] { adapter->removeFacetObject(root, databasePrefix(root) + "x").wait(wait); });
  KJ_REQUIRE(wire.requests == count);
  const FileKey cover{facet, {File::SNAPSHOT, 1, 2, 7}};
  wire.status = 404;
  wire.reply = "<Error><Code>NoSuchBucket</Code></Error>";
  rejects([&] { adapter->removeFacetObject(facet, key(cover)).wait(wait); });
  wire.reply = "<Error><Code>NoSuchKey</Code></Error>";
  adapter->removeFacetObject(facet, key(cover)).wait(wait);
  KJ_REQUIRE(wire.verb == HttpMethod::DELETE && wire.path == "/coworkerd/" + key(cover));
  wire.status = 200;
  wire.reply = "<CompleteMultipartUploadResult><Key>" + key(cover) +
      "</Key><ETag>complete</ETag></CompleteMultipartUploadResult>";
  adapter->complete(cover, "two", {"\"part\""}).wait(wait);
  KJ_REQUIRE(wire.verb == HttpMethod::POST && wire.condition == "*" &&
      wire.path == "/coworkerd/" + key(cover) + "?uploadId=two");
  wire.reply = "<ListMultipartUploadsResult><IsTruncated>false</IsTruncated><Upload><Key>" +
      key(cover) + "</Key><UploadId>test</UploadId><Initiated>2026-03-01T12:34:00.001Z</Initiated>"
      "</Upload></ListMultipartUploadsResult>";
  auto uploads = adapter->multipart(facet, {}, {}).wait(wait).uploads;
  KJ_REQUIRE(uploads.size() == 1 && uploads[0].key == cover &&
      uploads[0].pageDateUnixMs == uploads[0].initiatedUnixMs + 86399999);
}

const Database db{{std::string(64, 'a'), std::string(64, 'b')}, 0};
constexpr Term oldTerm{1}, term{2};
constexpr uint32_t pageSize = 512;
using Pages = std::map<uint32_t, std::string>;

std::string frame(uint32_t number, char value, uint32_t count = 0, uint32_t size = pageSize) {
  std::string result(24, '\0');
  for (int i = 0; i < 4; ++i) {
    result[3 - i] = static_cast<char>(number >> (8 * i));
    result[7 - i] = static_cast<char>(count >> (8 * i));
  }
  return result + std::string(size, value);
}

constexpr uint64_t checksumFlag = uint64_t{1} << 63;

uint64_t checksum(const Pages& pages) {
  uint64_t result = 0;
  for (auto& [number, bytes] : pages) {
    uint64_t sum = number;
    for (unsigned char byte : bytes) sum = sum * 31 + byte;
    result ^= sum;
  }
  return result | checksumFlag;
}

struct Image {
  ltx::Header header;
  uint64_t post;
  Pages pages;

  void apply(Pages& dbPages) const {
    if (!dbPages.empty() && dbPages.begin()->second.size() != header.pageSize) dbPages.clear();
    for (const auto& [number, page] : pages) dbPages[number] = page;
    dbPages.erase(dbPages.upper_bound(header.pageCount), dbPages.end());
    KJ_REQUIRE(checksum(dbPages) == post, "wrong post-apply checksum");
  }
};

// Independent, deliberately slow directory reader for the tiny histories.
// First exclude late files using all higher-term boundaries, then apply
// the newest snapshot and the winning log at each successive position.
ReadPlan plan(std::span<const std::string_view> names, ReadFailure* gap = nullptr) {
  ReadPlan result{};
  std::vector<File> all, logs, boundaries;
  for (auto name : names) if (auto file = parseFileName(name)) all.push_back(*file);
  std::map<Term, File> cuts;
  for (const auto& file : all) {
    if (file.kind == File::CUT) { KJ_REQUIRE(cuts.emplace(file.term, file).second); }
    if (file.kind == File::CUT || file.kind == File::SNAPSHOT) boundaries.push_back(file);
  }
  while (!cuts.empty()) {
    auto cut = std::prev(cuts.end());
    if (!result.cutChain.empty()) {
      auto previous = result.cutChain.back().previousCut;
      if (!previous) break;
      cut = cuts.find(*previous);
      if (cut == cuts.end()) break;
    }
    bool excluded = std::any_of(boundaries.begin(), boundaries.end(), [&](const File& b) {
      return b.kind == File::SNAPSHOT && b.term > cut->first && b.end < cut->second.start;
    });
    if (excluded) {
      if (!result.cutChain.empty()) break;
      result.outsideChain.push_back(cut->second);
      cuts.erase(cut);
      continue;
    }
    result.cutChain.push_back(cut->second);
    cuts.erase(cut);
  }
  for (auto& [writer, cut] : cuts) result.outsideChain.push_back(cut);
  Term highest{};
  uint64_t earliest = UINT64_MAX;
  for (const auto& file : boundaries) {
    highest = std::max(highest, file.term);
    earliest = std::min(earliest, file.kind == File::CUT ? file.start - 1 : file.end);
  }
  for (const auto& file : all) {
    if (file.kind == File::CUT) continue;
    auto excludes = [&](const File& other) {
      if (other.kind == File::CUT &&
          std::find(result.cutChain.begin(), result.cutChain.end(), other) == result.cutChain.end()) return false;
      return other.term > file.term && ((other.kind == File::CUT && file.end >= other.start) ||
          (other.kind == File::SNAPSHOT && file.end > other.end));
    };
    auto boundary = file.term >= highest || file.end <= earliest ? boundaries.end() :
        std::find_if(boundaries.begin(), boundaries.end(), excludes);
    if (boundary != boundaries.end()) {
      result.excluded.push_back({file, *boundary});
    } else if (file.kind == File::SNAPSHOT) {
      if (!result.snapshot || file.end > result.through ||
          (file.end == result.through && file.term > result.snapshot->term)) {
        result.snapshot = file;
        result.through = file.end;
      }
    } else {
      logs.push_back(file);
    }
  }
  for (;;) {
    std::optional<File> best;
    bool later = false;
    for (const auto& log : logs) {
      if (log.end <= result.through) continue;
      later = true;
      auto next = result.through + 1;
      if (log.start <= next && (!best || preferLog(log, *best) || (log.term == best->term &&
          log.end == best->end && (log.start > best->start || (log.start == best->start &&
          log.kind == File::MERGED_LOG && best->kind == File::SMALL_LOG))))) best = log;
    }
    if (!best) {
      if (later && gap) {
        *gap = {ReadFailure::GAP, result.through, logs.back()};
        return result;
      }
      KJ_REQUIRE(!later, "gap in the bucket");
      return result;
    }
    result.logs.push_back(*best);
    result.through = best->end;
  }
}

// The fake codec stores page sets by token. The token length models the
// exact encoded size, including 64 bytes of header and trailer overhead.
struct Files {
  std::map<std::string, Image> images;

  std::string encode(const ltx::Header& header, uint64_t post, const ltx::Pages& pages) {
    Image image{header, post, {}};
    pages([&](uint32_t number, std::string_view data) {
      KJ_REQUIRE(image.pages.empty() || number > image.pages.rbegin()->first);
      KJ_REQUIRE(number && number <= header.pageCount && data.size() == header.pageSize);
      image.pages[number] = data;
    });
    std::string token = std::to_string(images.size() + 1);
    token.resize(64 + image.pages.size() * header.pageSize, '.');
    images.emplace(token, std::move(image));
    return token;
  }
};

struct History {
  std::vector<Pages> states{{}};
  std::vector<uint32_t> sizes{0};
  std::vector<Commit> commits;

  void add(Term writer, uint32_t page, char value, uint32_t count, uint32_t size = pageSize) {
    auto pages = states.back();
    if (!pages.empty() && pages.begin()->second.size() != size) pages.clear();
    pages[page] = std::string(size, value);
    pages.erase(pages.upper_bound(count), pages.end());
    auto position = states.size();
    commits.push_back({db, 7, writer, position, position == 1 ? 0 : checksum(states.back()), checksum(pages),
        {1000 + static_cast<int64_t>(position), size, frame(page, value, count, size)}});
    states.push_back(std::move(pages));
    sizes.push_back(size);
  }

  void check(const ReadPlan& read, const std::function<const Image&(const File&)>& image) const {
    Pages pages;
    uint64_t through = 0;
    auto apply = [&](const File& file) {
      const auto& input = image(file);
      KJ_REQUIRE(input.header.first == file.start && input.header.last == file.end);
      if (file.start == through + 1) { KJ_REQUIRE(input.header.preChecksum == (through ? checksum(pages) : 0)); }
      input.apply(pages);
      through = file.end;
      KJ_REQUIRE(pages == states.at(through));
    };
    if (read.snapshot) apply(*read.snapshot);
    for (const auto& log : read.logs) apply(log);
    KJ_REQUIRE(through == read.through);
  }
};

struct Codec final: ltx::Codec {
  mutable Files files;
  bool logFits(const ltx::LogSize& size, uint32_t width, uint64_t limit) const override {
    return 64 + size.pageCount() * width <= limit;
  }
  ltx::Format outputFormat() const override { return {91, 17}; }
  ltx::Trailer write(const ltx::Header& h, uint64_t post, const ltx::Pages& pages,
      const ltx::Chunk& chunk) const override {
    KJ_REQUIRE(h.version == 91 && h.flags == 17);
    KJ_REQUIRE((post & checksumFlag) && (h.first == 1 || (h.preChecksum & checksumFlag)));
    if (h.pageSize == 65536) {
      unsigned count = 0;
      pages([&](uint32_t page, std::string_view) {
        KJ_REQUIRE(page != 16385);
        ++count;
      });
      KJ_REQUIRE(count == 16385);
      chunk(std::string(8 * MiB, 'a'));
      chunk("end");
      return {post, 1};
    }
    auto token = files.encode(h, post, pages);
    chunk(std::string_view(token).substr(0, 32));
    chunk(std::string_view(token).substr(32));
    return {post, 19};
  }
  ltx::Metadata read(uint64_t size, const ltx::ReadRange& range, const ltx::Page& page) const override {
    auto token = range(0, size);
    const auto& image = files.images.at(token);
    for (auto& [number, bytes] : image.pages) page(number, bytes);
    return {image.header, {}, {image.post, 19}};
  }
};

struct Store;
struct Source final: UploadSource {
  bool allowed = true;
  bool compactionAllowed() const override { return allowed; }
  Source() { cleanup.recordOnly = false; }
  Store* backend = nullptr;
  // The node's queue. What it accepts is gone at once here.
  bool removing = true;
  size_t room = SIZE_MAX;
  std::vector<File>* held = nullptr;  // sent, and not yet at the store
  std::function<void()> afterListing;
  bool superseded = false;  // known to the store alone, not yet to the lease
  struct Removed { uint64_t listed, removed; bool more; };
  std::vector<Removed> passes;
  bool removes() const override { return removing; }
  bool removalsWaiting() const override { return room == 0; }
  kj::Promise<bool> owns(Term t) override {
    if (afterListing) afterListing();
    co_return !superseded && t == owner;
  }
  bool remove(const FileKey&) override;
  void removedCovered(uint64_t listed, uint64_t removed, bool more) override {
    passes.push_back({listed, removed, more});
  }
  Database assigned = db;
  Term owner = term;
  History history;
  uint64_t now = 0;
  bool leased = true;
  std::vector<std::string> events;
  std::map<std::string, std::string> cache;
  std::vector<File> publishedFiles;
  std::vector<SmallLogWarning> warnings;
  void warnSmallLogs(SmallLogWarning warning) override { warnings.push_back(warning); }
  unsigned snapshots = 0, preparations = 0;
  bool unavailable = false;
  kj::Promise<void>* pin = nullptr;
  kj::Promise<void>* replay = nullptr;
  unsigned mergeAttempts = 0;
  kj::Promise<bool> prepareMerge(uint64_t, std::span<const File>) override {
    ++mergeAttempts;
    if (replay) co_await *std::exchange(replay, nullptr);
    co_return true;
  }
  std::optional<uint64_t> pinned;
  kj::Promise<Snapshot> prepareSnapshot(const Database& database, uint64_t minimum) override {
    ++preparations;
    if (pin) co_await *std::exchange(pin, nullptr);
    if (unavailable) co_return Snapshot{};
    co_return co_await UploadSource::prepareSnapshot(database, minimum);
  }
  uint64_t snapshotPre = 0;
  std::function<void()> onSnapshot, afterCommits;
  bool corrupt = false, largeImage = false;
  bool cut = true, failHint = false;
  std::optional<Term> heldCut;
  unsigned recordsRead = 0;
  bool released = true, prefixConfirmed = true;
  uint64_t uploadedThrough = 0;
  std::optional<uint64_t> liveBytes;
  void resample(uint64_t& bytes, uint64_t& committed, uint64_t&) const override {
    if (liveBytes) {
      bytes = *liveBytes;
      committed = history.commits.size();
    }
  }
  std::vector<AlarmHint> hints;
  kj::Promise<void>* holdHint = nullptr;
  kj::Promise<void>* holdHintReply = nullptr;
  bool cutAnswered(const Database& database, Term t) const override {
    return cut && database == assigned && (t == owner || heldCut == t);
  }
  bool prefixInBucket(const Database& database, Term t, uint64_t through) const override {
    return prefixConfirmed && database == assigned && t == owner && through <= uploadedThrough;
  }
  kj::Promise<void> ensureHint(AlarmHint hint) override {
    KJ_REQUIRE(leased && cut && assigned.number == 0);
    if (holdHint) co_await kj::mv(*std::exchange(holdHint, nullptr));
    if (failHint) coworkerd::failStorage("hint not confirmed");
    events.push_back("hint " + std::to_string(hint.commit));
    hints.push_back(std::move(hint));
    if (holdHintReply) co_await kj::mv(*std::exchange(holdHintReply, nullptr));
  }
  bool localOnly = false;
  bool abandoned(const MultipartCandidate& item) const override {
    if (localOnly) return item.stoppedBeforeComplete;
    return item.id != "live" && item.initiatedUnixMs < nowUnixMs();
  }

  uint64_t monotonicMs() const override { return now; }
  uint64_t nowUnixMs() const { return 1000000000 + now; }
  RecordReader records(const FileKey& file) override {
    return [this, end = file.file.end](uint64_t number) -> std::shared_ptr<const Commit> {
      ++recordsRead;
      if (!released) return nullptr;
      auto found = std::ranges::find(history.commits, number, &Commit::number);
      if (number == end && afterCommits) afterCommits();
      return found == history.commits.end() ? nullptr : std::make_shared<const Commit>(*found);
    };
  }
  std::optional<AlarmHint> lastAlarm(const FileKey& file) override {
    KJ_REQUIRE(released, "owner flush or registration pending");
    std::optional<AlarmHint> result;
    auto& db = file.database;
    for (auto& commit : history.commits) {
      if (commit.number < file.file.start || commit.number > file.file.end || !commit.payload.alarmDueUnixMs) continue;
      result = AlarmHint{{db.object.namespaceId, commit.shard}, db.object.objectId, commit.term, commit.number,
          *commit.payload.alarmDueUnixMs};
    }
    if (afterCommits) afterCommits();
    return result;
  }
  std::optional<std::string> localLog(const FileKey& file) override {
    if (auto it = cache.find(key(file)); it != cache.end()) return it->second;
    return std::nullopt;
  }
  void cacheLog(const FileKey& file, std::string bytes) override { cache[key(file)] = std::move(bytes); }
  void evictLog(const FileKey& file) override { cache.erase(key(file)); }
  uint64_t chainChecksum(const Database& database, uint64_t position) override {
    KJ_REQUIRE(database == assigned);
    if (position == 0) return 0;
    if (largeImage && position == 1) return checksumFlag | (16384 ^ 16386);
    return checksum(history.states.at(position));
  }
  uint32_t chainPageSize(const Database& database, uint64_t through) override {
    KJ_REQUIRE(database == assigned && through > 0 && through < history.sizes.size());
    return history.sizes[through];
  }
  void snapshot(const Database& database,
      const std::function<void(const ltx::Header&, const ltx::Pages&)>& consume) override {
    KJ_REQUIRE(database == assigned);
    ++snapshots;
    if (largeImage) {
      consume({0, 0, 65536, 16386, 1, pinned.value_or(1), 0, 1001}, [](const ltx::Page& emit) {
        std::string page(65536, 'a');
        for (unsigned i = 1; i <= 16386; ++i) emit(i, page);
      });
      return;
    }
    auto through = pinned.value_or(history.commits.size());
    const auto last = history.commits.at(through - 1);
    auto pages = history.states.at(through);
    if (corrupt) pages.at(1)[0] ^= 1;
    consume({0, 0, last.payload.pageSize, uint32_t(pages.size()), 1, last.number, snapshotPre, last.payload.unixMs},
        [&](const ltx::Page& emit) {
      if (onSnapshot) onSnapshot();
      for (auto& [number, bytes] : pages) emit(number, bytes);
    });
  }
  bool leaseValid(Term t) const override { return leased && t == owner; }
  kj::Promise<bool> latest(Term t) override { return owner == t; }
  void published(const FileKey& file) override {
    KJ_REQUIRE(file.database == assigned && file.file.term == owner);
    publishedFiles.push_back(file.file);
    uploadedThrough = std::max(uploadedThrough, file.file.end);
  }
};

struct Store final: UploadStore {
  Source& source;
  std::map<std::string, std::string> objects, uploads;
  std::function<void()> onProbe, onBegin, afterPart, onRead;
  unsigned lists = 0, reads = 0, creates = 0, begins = 0, completes = 0, aborts = 0;
  enum Race { NONE, CONFLICT, LOST_CREATE, LOST_COMPLETE, LATE, MISSING, NO_SUCH,
      LOST_ABORT, COMPETING, OTHER_FIRST, CONFLICT_ABSENT } race = NONE;
  std::function<void(const File&, const std::string&)> onCreate;
  std::map<std::string, kj::Promise<void>*> completions;
  unsigned pageSizeLimit = 1;
  unsigned cycleScan = 0, scan = 0, cyclicPages = 0, multipartCycle = 0;
  std::string etag = "\"one\"";
  uint64_t modified = 1000000000, date = 1000000000, headDate = 1000000000;
  std::function<void(const PruningContext&, std::span<const ListedFile>, const CoverageState&)> onPrune;
  std::optional<File> wronglyCovered;
  std::vector<File> readFiles;
  kj::Promise<void>* holdCreate = nullptr;
  std::function<kj::Promise<bool>(PruningContext, ListedFile, const CoverageState&, const ReplayCovers&)> onWide;
  std::map<std::string, std::pair<uint64_t, uint64_t>> clocks;
  std::map<std::string, uint64_t> encodedSizes;
  bool interrupted = false;
  unsigned forbidden = 0;
  std::vector<std::string> finalTags;
  kj::Promise<void>* hold = nullptr;
  kj::Promise<void>* holdReply = nullptr;
  std::vector<kj::Promise<void>*> abortWaits;
  std::vector<std::pair<std::string, std::string>> discards;
  bool loseDiscard = false, wrongName = false;
  std::function<void()> changed, beginListing;
  std::function<kj::Promise<void>(coworkerd::ObjectListingPage&)> afterPage;
  explicit Store(Source& source): source(source) { source.backend = this; }

  void mutate(std::string event) {
    if (!source.leased) ++forbidden;
    KJ_REQUIRE(source.leased, "mutation without a lease");
    source.events.push_back(std::move(event));
  }
  static void uncertain() {
    auto error = coworkerd::storageFailure(kj::Exception::Type::DISCONNECTED, kj::str("lost reply"));
    coworkerd::markWriteOutcomeUnknown(error);
    kj::throwFatalException(kj::mv(error));
  }
  coworkerd::ListedObject metadata(const std::string& name) const {
    auto it = clocks.find(name);
    auto length = encodedSizes.find(name);
    auto size = length == encodedSizes.end() ? objects.at(name).size() : length->second;
    if (it != clocks.end()) return {name, it->second.first, etag, size, it->second.second};
    return {name, modified, etag, size, date};
  }
  kj::Promise<coworkerd::ObjectListingPage> list(Database database, std::string token) override {
    KJ_REQUIRE(database == listed);
    if (token.empty()) {
      ++scan;
      if (beginListing) beginListing();
    }
    ++lists;
    auto item = objects.upper_bound(token);
    coworkerd::ObjectListingPage page;
    page.dateUnixMs = date;
    if (cycleScan == scan) {
      KJ_REQUIRE(++cyclicPages < 5);
      page.nextToken = cyclicPages % 2 ? "A" : "B";
      co_return page;
    }
    while (item != objects.end() && page.objects.size() < pageSizeLimit) {
      page.objects.push_back(metadata(item->first));
      ++item;
    }
    if (item != objects.end()) page.nextToken = page.objects.back().key;
    if (afterPage) co_await afterPage(page);
    co_return page;
  }
  kj::Promise<std::optional<coworkerd::ListedObject>> probe(FileKey file) override {
    if (onProbe) onProbe();
    source.events.push_back("probe " + fileName(file.file));
    if (objects.contains(key(file))) {
      auto item = metadata(key(file));
      // Range reads serve the fake codec's lookup token. Only LIST
      // models a separate encoded length for scheduling tests.
      item.size = objects.at(item.key).size();
      item.lastModifiedUnixMs -= item.lastModifiedUnixMs % 1000;
      item.pageDateUnixMs = headDate;
      if (wrongName) item.key += "0";
      co_return item;
    }
    co_return std::nullopt;
  }
  kj::Promise<std::string> range(FileKey file, uint64_t offset, uint64_t count, std::string pin) override {
    ++reads;
    readFiles.push_back(file.file);
    KJ_REQUIRE(pin == etag && !pin.empty(), "changed object");
    auto bytes = objects.at(key(file)).substr(offset, interrupted ? count - 1 : count);
    if (onRead) onRead();
    co_return bytes;
  }
  kj::Promise<coworkerd::CreateResult> createSmallLog(FileKey file, std::string bytes) override {
    mutate("create");
    ++creates;
    if (holdCreate) co_await kj::mv(*std::exchange(holdCreate, nullptr));
    if (onCreate) onCreate(file.file, bytes);
    if (race == CONFLICT) co_return coworkerd::CreateResult{false, 409};
    auto inserted = objects.emplace(key(file), std::move(bytes)).second;
    if (changed) changed();
    if (race == LOST_CREATE) uncertain();
    if (holdReply) co_await kj::mv(*std::exchange(holdReply, nullptr));
    co_return coworkerd::CreateResult{inserted, inserted ? 200u : 412u};
  }
  kj::Promise<std::string> begin(FileKey file) override {
    mutate("begin");
    KJ_REQUIRE(!objects.contains(key(file)) && (uploads.empty() || race == COMPETING), "old upload still active");
    auto id = std::to_string(++begins);
    if (onBegin) onBegin();
    uploads[id] = {};
    co_return id;
  }
  kj::Promise<std::string> part(FileKey, std::string id, uint32_t number, std::string bytes) override {
    mutate("part");
    uploads.at(id) += bytes;
    if (afterPart) afterPart();
    if (hold) co_await kj::mv(*std::exchange(hold, nullptr));
    co_return std::to_string(number);
  }
  bool finish(FileKey file, const std::string& bytes, const std::string& version, uint64_t when) {
    if (!objects.emplace(key(file), bytes).second) return false;
    etag = version;
    modified = when;
    if (changed) changed();
    return true;
  }
  kj::Promise<void> complete(FileKey file, std::string id, std::vector<std::string> tags) override {
    mutate("complete");
    KJ_REQUIRE(!tags.empty());
    finalTags = tags;
    ++completes;
    if (auto gate = completions.find(id); gate != completions.end()) co_await kj::mv(*gate->second);
    if (!uploads.contains(id)) coworkerd::failStorage("NoSuchUpload");
    if (completes == 1 && (race == LATE || race == MISSING || race == NO_SUCH || race == LOST_ABORT))
      uncertain();
    if (race == CONFLICT_ABSENT) coworkerd::failConflict("completion in flight");
    if (race == OTHER_FIRST) {
      KJ_REQUIRE(finish(file, uploads.at(id), "winner", 1000000123));
      uploads.emplace("live", "unrelated");
    }
    auto version = race == COMPETING ? "winner-" + id : etag;
    auto when = race == COMPETING && id == "2" ? 1000050000 : modified;
    if (!finish(file, uploads.at(id), version, when)) coworkerd::failConflict("already created");
    uploads.erase(id);
    if (race == LOST_COMPLETE) uncertain();
    if (holdReply) co_await kj::mv(*std::exchange(holdReply, nullptr));
    co_return;
  }
  kj::Promise<bool> abort(FileKey file, std::string id) override {
    mutate("abort");
    ++aborts;
    discards.emplace_back(key(file), id);
    if (std::exchange(loseDiscard, false)) uncertain();
    if (aborts <= abortWaits.size()) co_await kj::mv(*abortWaits.at(aborts - 1));
    if (race == LOST_ABORT) {
      uploads.erase(id);
      race = NO_SUCH;
      uncertain();
    }
    if (race == LATE) objects[key(file)] = uploads.at(id);
    auto found = uploads.erase(id);
    co_return found && race != LATE && race != NO_SUCH;
  }
  std::vector<MultipartCandidate> abandoned;
  std::function<MultipartCandidates(const std::string&, const std::string&)> multipartPage;
  kj::Promise<MultipartCandidates> multipart(Database, std::string key, std::string id) override {
    if (multipartPage) co_return multipartPage(key, id);
    MultipartCandidates result;
    if (multipartCycle) {
      KJ_REQUIRE(multipartCycle < 5);
      result.nextKeyMarker = databasePrefix(listed) + "upload";
      result.nextUploadIdMarker = multipartCycle++ % 2 ? "id-a" : "id-b";
      co_return result;
    }
    size_t i = key.empty() ? 0 : std::stoul(key);
    if (i) { KJ_REQUIRE(id == "cursor"); }
    if (i < abandoned.size()) result.uploads.push_back(abandoned[i]);
    if (++i < abandoned.size()) {
      result.nextKeyMarker = std::to_string(i);
      result.nextUploadIdMarker = "cursor";
    }
    co_return result;
  }
  kj::Promise<coworkerd::CreateResult> markFacetIntent(FacetIntentKey) override { KJ_UNREACHABLE; }
  kj::Promise<bool> facetIntentPresent(FacetIntentKey) override { KJ_UNREACHABLE; }
  kj::Promise<void> removeFacetIntent(FacetIntentKey) override { KJ_UNREACHABLE; }
  bool markPresent = false, failIntent = false;
  Database listed = db;
  kj::Promise<coworkerd::CreateResult> markFacetDeleted(FacetKey) override { KJ_UNREACHABLE; }
  kj::Promise<bool> facetDeleted(FacetKey) override { KJ_UNREACHABLE; }
  kj::Promise<void> removeFacetObject(Database, std::string) override { KJ_UNREACHABLE; }
};

bool Source::remove(const FileKey& file) {
  if (!room) return false;
  if (room != SIZE_MAX) --room;
  if (held) {
    held->push_back(file.file);
    return true;
  }
  backend->mutate("delete " + fileName(file.file));
  backend->objects.erase(key(file));
  if (backend->changed) backend->changed();
  return true;
}

struct Planner final: ReadPlanner {
  std::vector<std::string> names;
  bool logs = false, limit = false, replaying = false;
  unsigned passes = 0;
  std::vector<std::string> repeated;
  void beginLogs() override {
    KJ_REQUIRE(!logs);
    logs = true;
  }
  void add(std::span<const std::string_view> page) override {
    KJ_REQUIRE(page.size() <= 1000);
    for (auto name : page) {
      if (replaying) repeated.emplace_back(name);
      else {
        KJ_REQUIRE((name.starts_with("log0-") || name.starts_with("log1-")) == logs);
        names.emplace_back(name);
      }
    }
  }
  bool repeat() override {
    KJ_REQUIRE(logs);
    if (replaying) {
      auto expected = names;
      std::sort(expected.begin(), expected.end());
      std::sort(repeated.begin(), repeated.end());
      KJ_REQUIRE(repeated == expected);
      repeated.clear();
    }
    replaying = passes != 0;
    if (replaying) --passes;
    return replaying;
  }
  std::variant<ReadPlan, ReadFailure> finish() override {
    KJ_REQUIRE(logs && !passes && !replaying);
    if (limit) return ReadFailure{ReadFailure::LIMIT, 0, {}};
    std::vector<std::string_view> refs(names.begin(), names.end());
    ReadFailure gap{};
    auto result = plan(refs, &gap);
    if (gap.file.start) return gap;
    return result;
  }
};

struct Rules final: ReadRules {
  bool limit = false;
  unsigned passes = 0;
  std::unique_ptr<ReadPlanner> newPlanner() const override {
#ifdef UPLOADER_REPLAY_TEST
    return coworkerd::data::newPlanner();
#else
    auto planner = std::make_unique<Planner>();
    planner->limit = limit;
    planner->passes = passes;
    return planner;
#endif
  }
  std::optional<ReadFailure> verify(const ReadPlan&,
      const std::function<Verification(const File&)>&) const override {
    KJ_FAIL_REQUIRE("verification requires the opening kernel image");
  }
  std::vector<Covered> coveredFiles(std::span<const ListedFile> page, Term owner, CoverageState& carry) const override {
#ifdef UPLOADER_REPLAY_TEST
    return coworkerd::data::coveredFiles(page, owner, carry);
#else
    (void)page;
    (void)owner;
    (void)carry;
    KJ_UNREACHABLE;
#endif
  }
};

struct Sums final: ltx::Checksums {
  uint64_t pageChecksum(uint32_t number, std::string_view page) const override {
    if (page.size() == 65536) return number;
    uint64_t result = number;
    for (unsigned char c : page) result = result * 31 + c;
    return result;
  }
  uint64_t databaseChecksum(uint32_t, std::span<const uint64_t> pages) const override {
    uint64_t result = 0;
    for (auto sum : pages) result ^= sum;
    return result | checksumFlag;
  }
  uint64_t replacePage(uint64_t db, uint64_t old, uint64_t next) const override { return (db ^ old ^ next) | checksumFlag; }
};

struct Fixture {
  Source source;
  Store store{source};
  Codec codec;
  Rules rules;
  Sums sums;
  Uploader uploader;
  explicit Fixture(UploadPolicy p = policy, Term owner = term, std::shared_ptr<UploadScratch> pool = {})
      : uploader(db, owner, p, store, source, codec, rules, sums, std::move(pool)) { source.owner = owner; }

  const Image& image(File file) const {
    return codec.files.images.at(store.objects.at(key(FileKey{db, file})));
  }
  ReadPlan read() const {
    auto size = databasePrefix(db).size();
    std::vector<std::string_view> names;
    for (auto& [name, _] : store.objects) names.push_back(std::string_view(name).substr(size));
#ifdef UPLOADER_REPLAY_TEST
    auto engine = rules.newPlanner();
    engine->add(names);
    auto result = std::get<ReadPlan>(engine->finish());
#else
    auto result = plan(names);
#endif
    source.history.check(result, [&](const File& file) -> const Image& { return image(file); });
    return result;
  }
};

constexpr File first{File::SMALL_LOG, 1, 1, term};
constexpr File second{File::SMALL_LOG, 2, 2, term};
constexpr File merged{File::MERGED_LOG, 1, 2, term};
constexpr File snapshot{File::SNAPSHOT, 1, 2, term};

std::string name(File file) { return key(FileKey{db, file}); }

void mixedVersionUploads(kj::WaitScope& wait) {
  auto p = policy;
  p.mergeCount = 2;
  for (bool image: {false, true}) {
    if (image) p.snapshotFloorBytes = 1;
    Fixture f(p);
    f.source.allowed = false;
    for (auto file: {first, second}) {
      f.source.history.add(term, 1, char(file.end), 1);
      f.uploader.tick(1, file.end, 0, Uploader::Trigger::INTERVAL).wait(wait);
      KJ_REQUIRE(f.store.objects.contains(name(file)));
    }
    f.uploader.tick(1, 2, 0, Uploader::Trigger::COMPACTION_ONLY).wait(wait);
    KJ_REQUIRE(!f.source.mergeAttempts && !f.source.preparations && !f.store.begins);
    // Explicit uploads do not pass through the periodic decision.
    if (image) f.uploader.upload({db, snapshot}, {}).wait(wait);
    else f.uploader.upload({db, merged}, {first, second}).wait(wait);
    KJ_REQUIRE(f.store.objects.contains(name(image ? snapshot : merged)) && f.read().through == 2);
  }
}

void boundedMerges(kj::WaitScope& wait) {
  auto p = policy;
  p.mergeCount = 2;
  p.retentionMs = 1000;
  Fixture f(p);
  auto& source = f.source;
  for (unsigned n = 1; n <= 6; ++n) {
    source.history.add(term, 1, char(n), 1);
    source.now += policy.intervalMs;
    f.uploader.tick(256 * MiB, n, source.now).wait(wait);
  }
  source.now += p.idleMs;
  f.uploader.tick(256 * MiB, 6, 0).wait(wait);
  const std::vector<File> expected{merged, {File::MERGED_LOG, 3, 4, term}, {File::MERGED_LOG, 5, 6, term}};
  KJ_REQUIRE(f.store.begins == 3 && f.read().logs == expected);
}

// Selected files of one changed page each, as an opener hands them over.
// A listed size other than the stored one models a large file.
std::vector<coworkerd::ListedObject> putFiles(Fixture& f, std::span<const File> files, uint64_t listedSize = 0) {
  const auto& h = f.source.history;
  std::vector<coworkerd::ListedObject> listing;
  for (const auto& file : files) {
    const auto& last = h.commits.at(file.end - 1);
    f.store.objects[name(file)] = f.codec.files.encode({91, 17, pageSize, 1, file.start, file.end,
        h.commits.at(file.start - 1).preChecksum, last.payload.unixMs}, last.postChecksum,
        [&](const ltx::Page& emit) { emit(1, h.states.at(file.end).at(1)); });
    if (listedSize && file.kind == File::MERGED_LOG) f.store.encodedSizes[name(file)] = listedSize;
    listing.push_back(f.store.metadata(name(file)));
  }
  return listing;
}

void idleSmallLog(kj::WaitScope& wait) {
  // A snapshot, a large merged log after it, then one write and more than
  // five idle minutes: the merge takes the new small log alone. Nothing
  // reads or rewrites the merged log. Nothing is removed here.
  Fixture f;
  auto& source = f.source;
  auto& store = f.store;
  source.removing = false;
  for (uint64_t i = 1; i <= 4; ++i) source.history.add(term, 1, char(i), 1);
  const File base{File::SNAPSHOT, 1, 1, term}, large{File::MERGED_LOG, 2, 3, term};
  const File small{File::SMALL_LOG, 4, 4, term}, tail{File::MERGED_LOG, 4, 4, term};
  const std::array before{base, large};
  auto listing = putFiles(f, before, 20 * MiB);
  source.uploadedThrough = 3;
  f.uploader.firstOpen(listing, f.read());
  constexpr uint64_t databaseBytes = 64 * MiB;
  const uint64_t written = source.now = policy.intervalMs;
  f.uploader.tick(databaseBytes, 4, written).wait(wait);
  KJ_REQUIRE(store.creates == 1 && store.objects.contains(name(small)) && !store.begins && !store.reads);
  source.cache.clear();
  source.now = written + policy.idleMs + 1;
  f.uploader.tick(databaseBytes, 4, written).wait(wait);
  const std::vector<File> fetched{small}, selected{large, tail};
  KJ_REQUIRE(source.mergeAttempts == 1 && store.begins == 1 && store.readFiles == fetched,
      source.mergeAttempts, store.begins, store.readFiles.size());
  KJ_REQUIRE(store.objects.size() == 4 && store.objects.contains(name(tail)) && f.read().logs == selected);
  // The regular pass thirty seconds later finds two merged logs below
  // the count and byte thresholds and leaves them.
  source.now += policy.intervalMs;
  KJ_REQUIRE(!f.uploader.due(databaseBytes, 4, written));
  f.uploader.tick(databaseBytes, 4, written, Uploader::Trigger::INTERVAL).wait(wait);
  KJ_REQUIRE(source.mergeAttempts == 1 && store.begins == 1 && store.readFiles == fetched &&
      store.objects.size() == 4 && f.read().logs == selected);
}

void mergedLogCount(kj::WaitScope& wait) {
  // Merged logs are still merged with each other by count: at 16 on the
  // early turn after open and at 64 on a regular pass, idle or not. That
  // merge takes every selected log since the snapshot.
  for (bool opening : {true, false}) {
    const uint64_t count = opening ? 16 : policy.mergeCount;
    for (uint64_t logs : {count - 1, count}) {
      Fixture f;
      auto& source = f.source;
      auto& store = f.store;
      source.removing = false;
      const uint64_t end = logs + 1;
      for (uint64_t i = 1; i <= end; ++i) source.history.add(term, 1, char(i), 1);
      std::vector<File> files{{File::SNAPSHOT, 1, 1, term}};
      for (uint64_t i = 2; i <= end; ++i) files.push_back({File::MERGED_LOG, i, i, term});
      auto listing = putFiles(f, files);
      const std::vector<File> inputs(files.begin() + 1, files.end());
      source.uploadedThrough = end;
      f.uploader.firstOpen(listing, f.read());
      source.now = policy.idleMs;
      f.uploader.tick(64 * MiB, end, 0,
          opening ? Uploader::Trigger::COMPACTION_ONLY : Uploader::Trigger::INTERVAL).wait(wait);
      if (logs < count) {
        KJ_REQUIRE(!source.mergeAttempts && !store.begins && !store.reads && f.read().logs == inputs,
            opening, logs, source.mergeAttempts);
        continue;
      }
      const File combined{File::MERGED_LOG, 2, end, term};
      KJ_REQUIRE(source.mergeAttempts == 1 && store.begins == 1 && store.readFiles == inputs,
          opening, logs, source.mergeAttempts, store.readFiles.size());
      KJ_REQUIRE(store.objects.size() == end + 1 && f.read().logs == std::vector<File>{combined});
    }
  }
}

void unavailableSnapshot(kj::WaitScope& wait) {
  auto p = policy;
  p.mergeCount = 2;
  p.snapshotFloorBytes = 1;
  Fixture f(p);
  for (auto file: {first, second}) {
    f.source.history.add(term, 1, char(file.end), 1);
    f.uploader.upload({db, file}, {}).wait(wait);
  }
  f.source.unavailable = true;
  f.uploader.tick(1, 2, 0, Uploader::Trigger::INTERVAL).wait(wait);
  KJ_REQUIRE(f.source.preparations == 1 && f.source.mergeAttempts == 1 &&
      f.store.objects.contains(name(merged)) && !f.store.objects.contains(name(snapshot)),
      "an unavailable snapshot must not consume the merge turn");
  // It is put off for two intervals, but not beyond the next open.
  constexpr auto opening = Uploader::Trigger::COMPACTION_ONLY;
  f.source.unavailable = false;
  KJ_REQUIRE(!f.uploader.due(1, 2, 0, opening));
  f.uploader.reopened();
  KJ_REQUIRE(f.uploader.due(1, 2, 0, opening));
  f.uploader.tick(1, 2, 0, opening).wait(wait);
  KJ_REQUIRE(f.source.preparations == 2 && f.store.objects.contains(name(snapshot)));
}

void steadyWrites(kj::WaitScope& wait) {
  constexpr unsigned rounds = 384;
  for (bool image: {true, false}) {
    auto p = policy;
    if (image) p.snapshotFloorBytes = 8 * (64 + pageSize);
    Fixture f(p);
    auto& source = f.source;
    source.liveBytes = pageSize;
    f.store.pageSizeLimit = rounds;
    f.store.onCreate = [&](const File& file, const std::string&) {
      // A confirmed write lands after packing each small log, before its PUT returns.
      source.history.add(term, 1, char(file.end + 1), 1);
    };
    for (unsigned n = 1; n <= rounds; ++n) {
      source.history.add(term, 1, char(n), 1);
      auto end = source.history.commits.size();
      source.now += p.intervalMs;
      KJ_REQUIRE(f.uploader.due(pageSize, end, source.now));
      f.uploader.tick(pageSize, end, source.now, Uploader::Trigger::INTERVAL).wait(wait);
      auto plan = f.read();
      KJ_REQUIRE(f.store.creates == n && source.history.commits.size() == end + 1);
      KJ_REQUIRE(f.uploader.smallLogs() == n % (image ? 8 : p.mergeCount));
      if (image) {
        KJ_REQUIRE(source.preparations == n / 8 && !source.mergeAttempts &&
            plan.logs.size() == n % 8 && plan.through == end + (n % 8 == 0), n, plan.logs.size());
      } else {
        KJ_REQUIRE(!source.preparations && source.mergeAttempts == n / p.mergeCount &&
            plan.logs.size() == n / p.mergeCount + n % p.mergeCount && plan.through == end, n, plan.logs.size());
      }
    }
  }
}

void openingThreshold(kj::WaitScope& wait, uint64_t bytes) {
  Fixture f;
  constexpr auto opening = Uploader::Trigger::COMPACTION_ONLY;
  for (unsigned n = 1; n <= 16; ++n) {
    f.source.history.add(term, 1, char(n), 1);
    f.uploader.upload({db, {File::SMALL_LOG, n, n, term}}, {}).wait(wait);
    KJ_REQUIRE(!f.uploader.due(bytes, n, 0));
    KJ_REQUIRE(f.uploader.due(bytes, n, 0, opening) == (n == 16));
  }
  f.uploader.tick(bytes, 16, 0, Uploader::Trigger::INTERVAL).wait(wait);
  KJ_REQUIRE(!f.source.mergeAttempts);
  unsigned heads = 0;
  f.store.onProbe = [&] { ++heads; };
  f.source.cache.clear();
  f.uploader.tick(bytes, 16, 0, opening).wait(wait);
  const auto reads = f.store.reads;
  KJ_REQUIRE(!f.source.preparations && f.source.mergeAttempts == 1 && f.read().logs.size() == 1 &&
      heads == 17 && reads == 16 && f.store.begins == 1 && !f.store.lists, heads, reads);
}

void openingFileRun(kj::WaitScope& wait) {
  Fixture f;
  std::vector<coworkerd::ListedObject> listing;
  for (unsigned n = 1; n <= 16; ++n) {
    File file{File::SMALL_LOG, n, n, term};
    f.source.history.add(term, 1, char(n), 1);
    f.uploader.upload({db, file}, {}).wait(wait);
    listing.push_back(f.store.metadata(name(file)));
    if (n == 1 || n == 3 || n == 6) listing.back().size = 4 * MiB + 1;
    if (n == 4) listing.back().size = 4 * MiB;
  }
  Uploader writer(db, term, policy, f.store, f.source, f.codec, f.rules, f.sums);
  writer.firstOpen(listing, f.read());
  f.source.cache.clear();
  writer.tick(257 * MiB, 16, 0, Uploader::Trigger::COMPACTION_ONLY).wait(wait);
  KJ_REQUIRE(f.store.readFiles.size() == 2 && f.store.readFiles.front().start == 4 &&
      f.store.readFiles.back().end == 5 && f.store.objects.contains(name({File::MERGED_LOG, 4, 5, term})));
}

void openingSnapshotSize(kj::WaitScope& wait) {
  for (auto bytes: {32 * MiB, 32 * MiB + 1}) {
    auto p = policy;
    p.mergeCount = 2;
    Fixture f(p);
    std::vector<coworkerd::ListedObject> listing;
    for (auto file: {first, second}) {
      f.source.history.add(term, 1, char(file.end), 1);
      f.uploader.upload({db, file}, {}).wait(wait);
      listing.push_back(f.store.metadata(name(file)));
    }
    // Both actions are due at either size. Keep the selected byte
    // count fixed and change only the opening database size.
    listing.back().size = 32 * MiB;
    Uploader writer(db, term, p, f.store, f.source, f.codec, f.rules, f.sums);
    writer.firstOpen(listing, f.read());
    writer.tick(bytes, 2, 0, Uploader::Trigger::COMPACTION_ONLY).wait(wait);
    KJ_REQUIRE(f.source.preparations == unsigned(bytes == 32 * MiB) &&
        f.source.mergeAttempts == unsigned(bytes > 32 * MiB) && !f.store.lists);
  }
}

void openingSnapshotCount(kj::WaitScope& wait) {
  Fixture f;
  constexpr auto opening = Uploader::Trigger::COMPACTION_ONLY;
  for (unsigned n = 1; n <= 129; ++n) {
    f.source.history.add(term, 1, char(n), 1);
    f.uploader.upload({db, {File::SMALL_LOG, n, n, term}}, {}).wait(wait);
  }
  // A pin may land on a much larger database than the opening sample.
  auto pin = kj::newPromiseAndFulfiller<void>();
  f.source.pin = &pin.promise;
  auto early = f.uploader.tick(256 * MiB, 129, 0, opening);
  KJ_REQUIRE(!early.poll(wait) && f.source.preparations == 1);
  f.source.largeImage = true;
  f.source.pinned = 130;
  pin.fulfiller->fulfill();
  early.wait(wait);
  KJ_REQUIRE(!f.store.begins && !f.source.mergeAttempts);
}

void brokenSnapshotOnEveryWake(kj::WaitScope& wait) {
  auto p = policy;
  p.mergeCount = 16;
  p.mergeBytes = 64 * MiB;
  p.snapshotFloorBytes = 1;
  Fixture f(p);
  auto& source = f.source;
  source.onSnapshot = [&] {
    // A pin succeeded but the database closed during the page copy.
    source.now += 10000;
    throw KJ_EXCEPTION(DISCONNECTED, "idle close during copy");
  };
  unsigned failed = 0;
  for (unsigned n = 1; n <= 384; ++n) {
    // A fresh stream has no retry clock or cached logs. Re-plan the
    // retained bucket and verify each selected file against the writes.
    auto plan = f.read();
    // A large database with no snapshot keeps its level-one merges.
    KJ_REQUIRE(plan.through == n - 1 && !plan.snapshot &&
        plan.logs.size() <= (n - 1) / p.mergeCount + p.mergeCount &&
        std::ranges::count(plan.logs, File::SMALL_LOG, &File::kind) <= p.mergeCount,
        n, plan.logs.size());
    std::vector<coworkerd::ListedObject> listing;
    for (const auto& file: plan.logs) listing.push_back(f.store.metadata(name(file)));
    // Exercise the size decision at the first byte above the opening
    // snapshot preference. The fixture still verifies the small bodies.
    constexpr uint64_t bytes = 32 * MiB + 1;
    // Trigger the byte rule without making a merge input exceed 32 MiB.
    if (!listing.empty()) listing.back().size = listing.size() == 1 ? bytes : 32 * MiB;
    Uploader writer(db, term, p, f.store, source, f.codec, f.rules, f.sums);
    writer.firstOpen(listing, plan);
    source.cache.clear();
    source.history.add(term, 1, char(n), 1);
    source.now = n * 12000;
    auto failure = kj::runCatchingExceptions([&] {
      writer.tick(bytes, n, source.now, Uploader::Trigger::COMPACTION_ONLY).wait(wait);
    });
    KJ_IF_SOME(error, failure) {
      KJ_REQUIRE(error.getType() == kj::Exception::Type::DISCONNECTED);
      ++failed;
    }
    KJ_REQUIRE(!f.store.lists && f.store.creates == n - 1, "early listing or small log");
    writer.upload({db, {File::SMALL_LOG, n, n, term}}, {}).wait(wait);
  }
  KJ_REQUIRE(failed > 300 && source.mergeAttempts >= 20 && f.read().through == 384);
}

void pendingMerge(kj::WaitScope& wait) {
  Fixture f;
  auto& source = f.source;
  f.store.pageSizeLimit = 1024;
  for (unsigned n = 1; n <= 512; ++n) {
    source.history.add(term, 1, char(n), 1);
    f.uploader.upload({db, {File::SMALL_LOG, n, n, term}}, {}).wait(wait);
  }
  auto replay = kj::newPromiseAndFulfiller<void>();
  source.replay = &replay.promise;
  auto pass = f.uploader.tick(257 * MiB, 512, 0, Uploader::Trigger::INTERVAL);
  KJ_REQUIRE(!pass.poll(wait) && !source.replay && source.warnings.empty());
  // The timer may still upload a small log while merge history is unavailable.
  source.history.add(term, 1, 'x', 1);
  f.uploader.uploadDue(513, Uploader::Trigger::INTERVAL).wait(wait);
  f.uploader.checkSmallLogs();
  KJ_REQUIRE(source.warnings.size() == 1 && source.warnings[0].count == 513 &&
      std::string_view(source.warnings[0].decision) == "merge" &&
      std::string_view(source.warnings[0].reason) == "in-progress");
  replay.fulfiller->fulfill();
  pass.wait(wait);
  KJ_REQUIRE(source.warnings.size() == 1 && f.uploader.smallLogs() == 1 && f.read().through == 513);
}

void deniedStaging(kj::WaitScope& wait) {
  Fixture f;
  auto& source = f.source;
  f.store.pageSizeLimit = 1024;
  // Both tenant permits are held by the two snapshot pins in deferredMerge.
  for (unsigned n = 1; n <= 1024; ++n) {
    source.history.add(term, 1, char(n), 1);
    source.now += policy.intervalMs;
    f.uploader.tick(257 * MiB, n, source.now, Uploader::Trigger::INTERVAL).wait(wait);
    KJ_REQUIRE(f.uploader.smallLogs() == n && !f.store.begins);
    KJ_REQUIRE(source.warnings.size() == (n <= 512 ? 0u : n < 1024 ? 1u : 2u));
  }
  KJ_REQUIRE(source.warnings[0].count == 513 && source.warnings[1].count == 1024);
  for (auto warning: source.warnings) {
    KJ_REQUIRE(std::string_view(warning.decision) == "merge" &&
        std::string_view(warning.reason) == "staging-slot-denied");
  }
  // An inherited backlog is reported once, even if it crossed many levels.
  auto plan = f.read();
  std::vector<coworkerd::ListedObject> listing;
  for (const auto& file: plan.logs) listing.push_back(f.store.metadata(name(file)));
  Uploader reopened(db, term, policy, f.store, source, f.codec, f.rules, f.sums);
  reopened.firstOpen(listing, plan);
  reopened.checkSmallLogs();
  KJ_REQUIRE(source.warnings.size() == 3 && source.warnings.back().count == 1024 &&
      std::string_view(source.warnings.back().reason) == "inherited");
}

void deferredMerge(kj::WaitScope& wait) {
  auto p = policy;
  p.mergeCount = 2;
  Fixture f(p);
  auto& source = f.source;
  source.history.add(term, 1, 'a', 1);
  source.history.add(term, 1, 'b', 1);
  f.uploader.upload({db, first}, {}).wait(wait);
  f.uploader.upload({db, second}, {}).wait(wait);
  auto replay = kj::newPromiseAndFulfiller<void>();
  source.replay = &replay.promise;
  auto tick = [&] { return f.uploader.tick(128 * MiB, 2, source.now); };
  auto initial = tick().eagerlyEvaluate(nullptr);
  KJ_REQUIRE(!initial.poll(wait) && source.mergeAttempts == 1 && !source.replay);
  // Both tenant slots must be available while the boundary read is blocked.
  Fixture a, b;
  auto pinA = kj::newPromiseAndFulfiller<void>();
  auto pinB = kj::newPromiseAndFulfiller<void>();
  auto hold = [&](Fixture& other, kj::Promise<void>& pin) {
    other.source.history.add(term, 1, 'a', 1);
    other.uploader.upload({db, first}, {}).wait(wait);
    other.source.pin = &pin;
    return other.uploader.upload({db, {File::SNAPSHOT, 1, 1, term}}, {}).eagerlyEvaluate(nullptr);
  };
  auto left = hold(a, pinA.promise);
  auto right = hold(b, pinB.promise);
  KJ_REQUIRE(!left.poll(wait) && !right.poll(wait) && !a.source.pin && !b.source.pin);
  deniedStaging(wait);
  pinA.fulfiller->fulfill();
  pinB.fulfiller->fulfill();
  left.wait(wait);
  right.wait(wait);
  replay.fulfiller->reject(KJ_EXCEPTION(FAILED, "history unavailable"));
  rejects([&] { initial.wait(wait); });
  source.now += 2 * p.intervalMs - 1;
  tick().wait(wait);
  KJ_REQUIRE(source.mergeAttempts == 1 && !f.store.begins && !f.uploader.due(128 * MiB, 2, source.now));
  ++source.now;
  tick().wait(wait);
  KJ_REQUIRE(source.mergeAttempts == 2 && f.store.objects.contains(name(merged)));
}

void restoreFirstFile(kj::WaitScope& wait) {
  Fixture f;
  RestoreUploader writer(f.store, f.codec, f.sums);
  Pages image{{1, std::string(pageSize, 'a')}, {2, std::string(pageSize, 'b')}};
  ltx::Pages pages = [&](const ltx::Page& sink) {
    for (auto& [n, page] : image) sink(n, page);
  };
  ltx::Header header{0, 0, pageSize, 2, 1, 2, 0, 410};
  bool current = false;
  unsigned checks = 0;
  RestoreUploader::Access access{"tenant", [&] { return current; },
      [&]() -> kj::Promise<void> { ++checks; co_await kj::evalLater([] {}); },
      [](auto work) { return kj::evalLater(std::move(work)); }};
  auto publish = [&](uint64_t sum) {
    writer.publish({db, snapshot}, header, sum, pages, access).wait(wait);
  };
  rejects([&] { publish(checksum(image)); });
  current = true;
  rejects([&] { publish(checksum(image) ^ 1); });
  KJ_REQUIRE(!f.store.begins && !checks);
  publish(checksum(image));
  const auto& first = f.image(snapshot);
  KJ_REQUIRE(first.header.first == 1 && first.header.last == 2 && !first.header.preChecksum &&
      first.header.timestampMs == 410 && first.pages == image && first.post == checksum(image));
  KJ_REQUIRE(checks == 3 && f.store.completes == 1 && f.source.publishedFiles.empty() &&
      f.source.history.commits.empty());
}

void packing(kj::WaitScope& wait) {
  Fixture f;
  auto& h = f.source.history;
  h.add(term, 1, 'a', 1);
  h.add(term, 2, 'b', 2);
  h.add(term, 1, 'c', 1);
  const File range{File::SMALL_LOG, 1, 3, term};
  f.uploader.upload({db, range}, {}).wait(wait);
  KJ_REQUIRE(f.store.creates == 1 && f.source.publishedFiles.size() == 1);
  auto& image = f.image(range);
  KJ_REQUIRE(image.header.timestampMs == 1003 && image.header.pageCount == 1 && image.pages == h.states.back());
  KJ_REQUIRE(f.read().through == 3);

  for (auto limit : {64 + 2 * pageSize, 63 + 2 * pageSize, 63 + pageSize}) {
    auto p = policy;
    p.singleRequestBytes = limit;
    Fixture split(p);
    split.source.history = h;
    FileKey target{db, {File::SMALL_LOG, 1, 2, term}};
    auto run = [&] { split.uploader.upload(target, {}).wait(wait); };
    if (limit < 64 + pageSize) {
      rejects(run);
      KJ_REQUIRE(split.store.creates == 0 && split.source.publishedFiles.empty());
    } else {
      run();
      auto count = limit < 64 + 2 * pageSize ? 2u : 1u;
      KJ_REQUIRE(split.store.creates == count && split.source.publishedFiles.size() == count);
      KJ_REQUIRE(split.read().through == 2);
      if (count == 2) { KJ_REQUIRE(split.image(second).header.timestampMs == 1002); }
    }
  }
  for (auto race : {Store::CONFLICT, Store::LOST_CREATE}) {
    Fixture g;
    g.source.history = h;
    g.store.race = race;
    auto run = [&] { g.uploader.upload({db, first}, {}).wait(wait); };
    if (race == Store::CONFLICT) {
      rejects(run);
      KJ_REQUIRE(g.source.publishedFiles.empty());
    } else {
      run();
      KJ_REQUIRE(g.source.publishedFiles.size() == 1);
    }
    KJ_REQUIRE(g.store.creates == 1);
  }
  Fixture invalid;
  invalid.source.history = h;
  auto bad = [&] { invalid.uploader.upload({db, range}, {}).wait(wait); };
  auto& commit = invalid.source.history.commits[1];
  ++commit.preChecksum;
  rejects(bad);
  --commit.preChecksum;
  commit.term = oldTerm;
  rejects(bad);
  commit.term = term;
  ++commit.database.number;
  rejects(bad);
  --commit.database.number;
  ++commit.number;
  invalid.source.history.commits.pop_back();
  rejects(bad);
  KJ_REQUIRE(!invalid.store.creates);
  for (auto raw : {std::string(), frame(0, 'a', 1), frame(1, 'a'), frame(1, 'b', 1) + frame(2, 'a', 2),
                   frame(1, 'b', 1).substr(1)}) {
    Fixture g;
    g.source.history = h;
    g.source.history.commits[0].payload.frames = raw;
    rejects([&] { g.uploader.upload({db, first}, {}).wait(wait); });
    KJ_REQUIRE(g.store.objects.empty());
  }
}

void pendingPolicy(kj::WaitScope& wait) {
  // The caller binds a codec and the conditional capacity together.
  // Queue a flush on that binding before changing the peer allowance.
  GrowthLimits limits;
  limits.encodedSmallLogLimit = 64 + pageSize;
  auto p = policy;
  p.singleRequestBytes = limits.encodedSmallLogLimit;
  Fixture f(p);
  f.source.history.add(term, 1, 'a', 1);
  f.source.history.add(term, 2, 'b', 2);
  auto gate = kj::newPromiseAndFulfiller<void>();
  auto reply = kj::newPromiseAndFulfiller<void>();
  f.store.holdReply = &reply.promise;
  f.source.now = p.intervalMs;
  auto flush = gate.promise.then([&] {
    return f.uploader.tick(4096, 2, f.source.now);
  }).eagerlyEvaluate(nullptr);
  KJ_REQUIRE(!flush.poll(wait) && !f.store.creates);
  limits.recordLimit *= 2;
  KJ_REQUIRE(limits.recordLimit > 64 + 2 * pageSize);
  // Neither the next configuration nor its encoder owns the queued
  // records. Its smaller capacity cannot publish even one of them.
  Codec next;
  p.singleRequestBytes = limits.encodedSmallLogLimit - 1;
  Uploader successor(db, term, p, f.store, f.source, next, f.rules, f.sums);
  gate.fulfiller->fulfill();
  KJ_REQUIRE(!flush.poll(wait) && f.store.creates == 1 && !f.source.uploadedThrough);
  KJ_REQUIRE(f.store.objects.contains(name(first)) &&
      f.store.objects.at(name(first)).size() == limits.encodedSmallLogLimit);
  reply.fulfiller->fulfill();
  flush.wait(wait);
  KJ_REQUIRE(f.store.creates == 2 && f.store.objects.at(name(second)).size() == limits.encodedSmallLogLimit);
  KJ_REQUIRE(f.read().through == 2 && f.source.uploadedThrough == 2 && next.files.images.empty());
  std::array logs{f.store.metadata(name(first)), f.store.metadata(name(second))};
  successor.firstOpen(logs, f.read());
  f.source.history.add(term, 1, 'c', 2);
  rejects([&] { successor.upload({db, {File::SMALL_LOG, 3, 3, term}}, {}).wait(wait); });
  KJ_REQUIRE(next.files.images.empty() && f.store.creates == 2 && f.source.uploadedThrough == 2);
}

void unverifiedConflict(kj::WaitScope& wait) {
  for (auto race : {Store::NONE, Store::CONFLICT}) {
    Fixture f;
    f.source.history.add(term, 1, 'a', 1);
    f.store.race = race;
    // A partner wins the create. The failed lookup after 412 or 409
    // leaves the range pending until a later lookup verifies the key.
    f.store.onCreate = [&](const File& file, const std::string& bytes) {
      f.store.objects.emplace(name(file), bytes);
    };
    f.store.onProbe = [] { coworkerd::failStorage("lookup unavailable"); };
    auto send = [&] { f.uploader.upload({db, first}, {}).wait(wait); };
    auto error = kj::runCatchingExceptions(send);
    KJ_REQUIRE(coworkerd::isStorageFailure(KJ_REQUIRE_NONNULL(error)));
    KJ_REQUIRE(f.store.creates == 1 && f.source.publishedFiles.empty() && f.source.cache.empty());
    f.store.onProbe = {};
    send();
    KJ_REQUIRE(f.store.creates == 1 && f.source.publishedFiles.size() == 1 && f.read().through == 1);
  }
}

void orderedCreates(kj::WaitScope& wait) {
  auto p = policy;
  p.singleRequestBytes = 64 + pageSize;
  Fixture f(p);
  f.source.history.add(term, 1, 'a', 1);
  f.source.history.add(term, 2, 'b', 2);
  FileKey both{db, {File::SMALL_LOG, 1, 2, term}};
  rejects([&] { f.uploader.upload({db, second}, {}).wait(wait); });
  KJ_REQUIRE(f.store.creates == 0);
  auto gate = kj::newPromiseAndFulfiller<void>();
  f.store.holdReply = &gate.promise;
  auto split = f.uploader.upload(both, {}).eagerlyEvaluate(nullptr);
  KJ_REQUIRE(!split.poll(wait) && f.store.creates == 1 && f.read().through == 1);
  KJ_REQUIRE(f.source.publishedFiles.empty());
  rejects([&] { f.uploader.upload({db, first}, {}).wait(wait); });
  f.source.now += p.intervalMs;
  f.uploader.tick(4096, 2, f.source.now).wait(wait);
  KJ_REQUIRE(f.store.creates == 1 && f.source.publishedFiles.empty());
  gate.fulfiller->fulfill();
  split.wait(wait);
  const std::vector<File> expected{first, second};
  KJ_REQUIRE(f.store.creates == 2 && f.source.publishedFiles == expected && f.read().through == 2);

  Fixture g(p);
  g.source.history = f.source.history;
  g.store.race = Store::CONFLICT;
  rejects([&] { g.uploader.upload(both, {}).wait(wait); });
  KJ_REQUIRE(g.store.creates == 1 && g.source.publishedFiles.empty() && g.store.objects.empty());
}

void prepare(Fixture& f, kj::WaitScope& wait) {
  f.source.history.add(term, 1, 'a', 1);
  f.source.history.add(term, 2, 'b', 2);
  f.uploader.upload({db, first}, {}).wait(wait);
  f.uploader.upload({db, second}, {}).wait(wait);
  KJ_REQUIRE(f.source.cache.size() == 2 && f.read().through == 2);
}

void scratchBudget(kj::WaitScope& wait) {
  constexpr uint64_t unit = 65536;
  unsigned writes = 0;
  auto pool = std::make_shared<UploadScratch>(8 * unit, 4 * unit, [&](auto op, uint64_t) {
    if (op == UploadScratch::Operation::WRITE) ++writes;
  });
  auto overloaded = [&](auto run) {
    auto failure = kj::runCatchingExceptions(run);
    auto& error = KJ_REQUIRE_NONNULL(failure);
    KJ_REQUIRE(error.getType() == kj::Exception::Type::OVERLOADED && coworkerd::isStorageFailure(error));
  };

  for (bool image: {true, false}) {
    Fixture f(policy, term, pool);
    prepare(f, wait);
    f.source.cache.clear();
    auto run = [&] {
      if (image) f.uploader.upload({db, snapshot}, {}).wait(wait);
      else f.uploader.upload({db, merged}, {first, second}).wait(wait);
    };
    // Saturate just this tenant for the snapshot, the node for the
    // remote input. No file write or multipart initiation is allowed.
    writes = 0;
    pool->acquire(image ? "" : "B", 4 * unit);
    if (!image) pool->acquire("C", 4 * unit);
    overloaded(run);
    KJ_REQUIRE(!writes && !f.store.begins && f.source.publishedFiles.size() == 2 &&
        f.store.objects.size() == 2 && f.store.reads == unsigned(!image));
    pool->release(image ? "" : "B", 4 * unit);
    if (!image) pool->release("C", 4 * unit);
    run();
    KJ_REQUIRE(!pool->reserved() && f.store.completes == 1 && f.read().through == 2);
  }

  Fixture f(policy, term, pool);
  prepare(f, wait);
  auto& store = f.store;
  store.objects[name(snapshot)] = "replacement";
  store.etag = "\"" + std::string(34000, 'a') + "\"";
  auto before = store.objects;
  auto sweep = [&] { f.uploader.sweep().wait(wait); };
  // Page two crosses a block boundary. The first eight bytes fit,
  // but the payload would consume a second allocation unit.
  writes = 0;
  pool->acquire("", 3 * unit);
  overloaded(sweep);
  KJ_REQUIRE(writes == 1 && store.lists == 2 && store.objects == before && pool->reserved() == 3 * unit);
  pool->release("", 3 * unit);
  // Both blocks fit this time, but the independent cover file does not.
  pool->acquire("", 2 * unit);
  overloaded(sweep);
  KJ_REQUIRE(store.objects == before && pool->reserved() == 2 * unit);
  pool->release("", 2 * unit);
  sweep();
  KJ_REQUIRE(!pool->reserved() && store.objects.size() == 1 && store.objects.contains(name(snapshot)));
}

void pendingSmallLog(kj::WaitScope& wait) {
  // Encoding the same commits twice yields different fake tokens.
  // A wider tick must replay the original token before the new suffix.
  for (bool late : {false, true}) {
    Fixture f;
    auto& store = f.store;
    auto& h = f.source.history;
    h.add(term, 1, 'a', 1);
    h.commits.back().payload.alarmDueUnixMs = 17;
    std::vector<std::pair<File, std::string>> puts;
    store.onCreate = [&](const File& file, const std::string& bytes) {
      puts.emplace_back(file, bytes);
      if (puts.size() == 1) Store::uncertain();
    };
    rejects([&] { f.uploader.upload({db, first}, {}).wait(wait); });
    KJ_REQUIRE(puts.size() == 1 && store.objects.empty() && !f.source.uploadedThrough);
    KJ_REQUIRE(std::holds_alternative<const char*>(f.uploader.selected()), "handed over an open question");
    h.add(term, 2, 'b', 2);
    f.source.now = policy.intervalMs;
    auto retry = [&] { f.uploader.tick(4096, 2, f.source.now).wait(wait); };
    if (late) {
      store.objects[name(first)] = puts.front().second;
      store.wrongName = true;
      rejects(retry);
      KJ_REQUIRE(puts.size() == 1 && !f.source.uploadedThrough);
      store.wrongName = false;
    } else {
      store.onProbe = [&] { f.source.leased = false; };
      rejects(retry);
      KJ_REQUIRE(puts.size() == 1 && !store.forbidden);
      store.onProbe = {};
      f.source.leased = true;
    }
    retry();
    KJ_REQUIRE(puts.size() == (late ? 2 : 3) && puts.back().first == second);
    KJ_REQUIRE(puts.front().first == first && (late || puts[0] == puts[1]));
    KJ_REQUIRE(f.source.hints.size() == 1 && f.source.uploadedThrough == 2 && f.read().through == 2);
    KJ_REQUIRE(std::get<Uploader::Selected>(f.uploader.selected()).plan.through == 2);
  }

  Fixture f;
  prepare(f, wait);
  auto& h = f.source.history;
  h.add(term, 1, 'c', 2);
  const File third{File::SMALL_LOG, 3, 3, term}, full{File::SNAPSHOT, 1, 3, term};
  auto gate = kj::newPromiseAndFulfiller<void>();
  f.store.holdReply = &gate.promise;
  auto sending = f.uploader.upload({db, third}, {}).eagerlyEvaluate(nullptr);
  KJ_REQUIRE(!sending.poll(wait));
  f.uploader.upload({db, full}, {}).wait(wait);
  gate.fulfiller->fulfill();
  sending.wait(wait);
  KJ_REQUIRE(f.source.publishedFiles.size() == 3 && f.source.publishedFiles.back() == full);
  KJ_REQUIRE(f.source.cache.empty() && f.store.objects.size() == 1 && f.read().through == 3);
}

void overlapRetry(kj::WaitScope& wait) {
  Fixture f;
  auto& h = f.source.history;
  h.add(term, 1, 'a', 1);
  h.commits.back().payload.alarmDueUnixMs = 14;
  f.uploader.upload({db, first}, {}).wait(wait);
  f.source.hints.clear();
  h.commits.clear();  // The confirmed prefix is no longer available.
  f.source.afterCommits = [] { KJ_FAIL_REQUIRE("read a retired commit"); };
  f.uploader.upload({db, first}, {}).wait(wait);
  KJ_REQUIRE(f.store.creates == 1 && f.source.publishedFiles.size() == 1);
  f.source.afterCommits = {};
  h.add(term, 2, 'b', 2);
  h.commits.back().payload.alarmDueUnixMs = 23;
  f.uploader.upload({db, {File::SMALL_LOG, 1, 2, term}}, {}).wait(wait);
  const AlarmHint hint{{db.object.namespaceId, 7}, db.object.objectId, term, 2, 23};
  KJ_REQUIRE(f.source.hints.size() == 1 && f.source.hints.front() == hint);
  KJ_REQUIRE(f.store.creates == 2 && f.source.publishedFiles.back() == second && f.read().through == 2);
}

void interruptedSweep(kj::WaitScope& wait) {
  auto p = policy;
  p.retentionMs = 1;
  Fixture f(p);
  auto& store = f.store;
  store.pageSizeLimit = 1000;
  // Interrupted cleanup left many disjoint merges. The two small logs
  // fit on one remote page, but their joint query would span every merge.
  constexpr auto end = 2 * MAX_PLANNING_RECORDS + 1;
  const File last{File::SMALL_LOG, end, end, term}, base{File::SNAPSHOT, 1, end, term};
  for (uint64_t i = 1; i <= end; i += 2) store.objects[name({File::MERGED_LOG, i, i, term})] = "merge";
  for (auto file : {first, last, base}) store.objects[name(file)] = "data";
  const File cut{File::CUT, 1, 1, term};
  store.objects[name(cut)] = "cut";
  store.objects[databasePrefix(db) + "future"] = "unknown";
  auto count = store.objects.size() - 1;
  size_t seen = 0, partners = 0;
  store.onPrune = [&](const auto& ctx, const auto& page, const auto& carry) {
    if (!seen) store.objects[name(second)] = "late";
    KJ_REQUIRE(!carry.replacements.forAllFiles() && carry.replacements.size() <= 2);
    KJ_REQUIRE(ctx.progress && carry.ownCut.has_value() && carry.ownCut->file == cut);
    KJ_REQUIRE(carry.snapshot.has_value() && carry.snapshot->file == base && !carry.cursor);
    for (auto& item : page) {
      KJ_REQUIRE(item.file != second);
      ++seen;
      if (item.file != first && item.file != last) continue;
      auto pos = item.file == first ? 1u : end;
      File expected{File::MERGED_LOG, pos, pos, term};
      KJ_REQUIRE(carry.replacements.size() == 2 && carry.replacements[0].file == expected);
      ++partners;
    }
  };
  f.uploader.firstOpen({}, ReadPlan{base, {}, {cut}, {}, {}, end});
  f.uploader.tick(4096, end, 0).wait(wait);
  KJ_REQUIRE(seen == count && partners == 2 && store.scan == 1);
}

void manySnapshots(kj::WaitScope& wait, bool distinctTerms) {
  auto p = policy;
  p.retentionMs = 1000;
  constexpr auto end = MAX_PLANNING_RECORDS + 1;
  Fixture f(p, end + 1);
  f.rules.passes = 2;
  auto& store = f.store;
  store.pageSizeLimit = 1000;
  auto image = [&](uint64_t i) {
    return distinctTerms ? File{File::SNAPSHOT, 1, 1, i} : File{File::SNAPSHOT, 1, i, term};
  };
  const File oldest = image(distinctTerms ? 1 : end / 2), newest = image(end);
  store.objects[name(first)] = "old";
  for (uint64_t i = 1; i <= end; ++i) store.objects[name(image(i))] = "image";
  // The only expired replacement is in the middle of one term's
  // history or in the lowest term, beyond the first term window.
  store.clocks[name(oldest)] = {store.date - p.retentionMs, store.date};
  size_t visited = 0;
  store.onPrune = [&](const auto& ctx, const auto& page, const auto& carry) {
    KJ_REQUIRE(ctx.progress && carry.replacements.size() <= MAX_PLANNING_RECORDS);
    if (!visited) {
      KJ_REQUIRE(page.front().file == first && carry.snapshot && carry.snapshot->file == newest);
      KJ_REQUIRE(ctx.progress->snapshotEnds.size() == 1 && ctx.progress->snapshotEnds.at(oldest.term) == 1);
      if (distinctTerms) { KJ_REQUIRE(ctx.progress->snapshotLimit(oldest.term) == 1); }
      KJ_REQUIRE(std::ranges::any_of(carry.replacements, [&](const auto& cover) {
        return cover.file == oldest && cover.lastModifiedUnixMs == store.date - p.retentionMs &&
            cover.pageDateUnixMs == store.date;
      }));
    }
    visited += page.size();
  };
  f.uploader.firstOpen({}, ReadPlan{newest, {}, {}, {}, {}, newest.end});
  f.uploader.tick(4096, newest.end, 0).wait(wait);
  KJ_REQUIRE(visited == end + 1 && store.scan == 1);
}

void planningLimit(kj::WaitScope& wait) {
  Fixture f;
  auto& store = f.store;
  store.pageSizeLimit = 1000;
  constexpr auto end = MAX_PLANNING_RECORDS + 1001;
  const File base{File::SNAPSHOT, 1, end, term};
  store.objects[name(base)] = "base";
  // Page one could be retired. One victim on page two intersects
  // every remaining merge even after narrowing to that file alone.
  for (uint64_t i = 1; i <= 1000; ++i) store.objects[name({File::SMALL_LOG, i, i, term})] = "old";
  const File point{File::SMALL_LOG, 1001, 1001, term};
  store.objects[name(point)] = "point";
  for (uint64_t i = 1001; i <= end; ++i) store.objects[name({File::MERGED_LOG, 1001, i, term})] = "merge";
  size_t attempts = 0;
  store.onPrune = [&](const auto&, const auto&, const auto&) { ++attempts; };
  f.uploader.firstOpen({}, ReadPlan{base, {}, {}, {}, {}, end});
  auto count = store.objects.size();
  f.rules.limit = true;
  auto failure = kj::runCatchingExceptions([&] { f.uploader.tick(4096, end, 0).wait(wait); });
  auto& error = KJ_REQUIRE_NONNULL(failure);
  KJ_REQUIRE(error.getType() == kj::Exception::Type::OVERLOADED && coworkerd::isStorageFailure(error));
  KJ_REQUIRE(store.scan == 1 && !attempts && store.objects.size() == count);
  // The point alone cannot be subdivided. Replaying the same evidence
  // reduces the crossing merges to their distinct effects on this page.
  f.rules.limit = false;
  bool reduced = false;
  store.onPrune = [&](const auto&, const auto& page, const auto& carry) {
    if (page.front().file == point) {
      // 999 distinct ends on this page, one crossing merge and one snapshot.
      KJ_REQUIRE(carry.collectionPeak() >= MAX_PLANNING_RECORDS && carry.replacements.size() == 1001,
          carry.collectionPeak(), carry.replacements.size());
      reduced = true;
    }
  };
  f.uploader.tick(4096, end, 0).wait(wait);
  KJ_REQUIRE(store.scan == 2 && reduced);
  store.onPrune = [&](const auto&, const auto&, const auto&) { ++attempts; };
  f.uploader.firstOpen({}, ReadPlan{base, {}, {}, {}, {}, end});
  // The same number of disjoint merges can be checked in passes.
  // Both capacity checking and deletion must use one captured listing.
  store.objects.clear();
  const File wide{File::SMALL_LOG, 1001, end, term};
  store.objects[name(wide)] = "wide";
  store.objects[name(base)] = "base";
  for (uint64_t i = 1001; i <= end; ++i) store.objects[name({File::MERGED_LOG, i, i, term})] = "merge";
  unsigned replays = 0;
  store.onWide = [&](PruningContext ctx, ListedFile victim, const CoverageState& boundaries,
                     const ReplayCovers& replay) -> kj::Promise<bool> {
    KJ_REQUIRE(victim.file == wide && boundaries.snapshot && boundaries.snapshot->file == base);
    KJ_REQUIRE(bool(ctx.progress) == (replays == 1) && !attempts);
    ++replays;
    for (auto pos : {wide.start, wide.end}) {
      File witness{File::MERGED_LOG, pos, pos, term};
      store.objects.erase(name(witness));
      ListedFile slice{{File::SMALL_LOG, pos, pos, term}};
      auto carry = boundaries;
      KJ_REQUIRE(co_await replay(carry, {&slice, 1}));
      const auto& selected = carry.replacements;
      KJ_REQUIRE(selected.size() == 2 && selected[0].file == witness && selected[1].file == base);
    }
    co_return ctx.progress != nullptr;
  };
  f.uploader.tick(4096, end, 0).wait(wait);
  KJ_REQUIRE(store.scan == 3 && attempts && replays == 2 && !store.objects.contains(name(wide)));
}

void physicalCovers(kj::WaitScope& wait) {
  // A merge over an old merge's endpoint can retire a restore point,
  // but cannot retire the object. Do not spend the page budget on it.
  Fixture f;
  const File spanning{File::MERGED_LOG, 1, 4, term}, base{File::SNAPSHOT, 1, 4, term};
  for (auto file : {merged, spanning, base}) f.store.objects[name(file)] = "file";
  unsigned pages = 0;
  f.store.onPrune = [&](const auto& ctx, const auto& page, const auto& carry) {
    ++pages;
    KJ_REQUIRE(page.size() == 3 && carry.replacements.size() == 1 && carry.replacements[0].file == base);
    KJ_REQUIRE(ctx.progress != nullptr);
  };
  f.uploader.firstOpen({}, ReadPlan{base, {}, {}, {}, {}, 4});
  f.uploader.tick(4096, 4, 0).wait(wait);
  KJ_REQUIRE(pages == 1);
}

void selectedSnapshot(kj::WaitScope& wait) {
  // Whatever a proof says, the snapshot that replay starts from stays.
  Fixture f;
  for (auto file : {first, second, snapshot}) f.store.objects[name(file)] = "file";
  f.store.wronglyCovered = snapshot;
  f.uploader.firstOpen({}, ReadPlan{snapshot, {}, {}, {}, {}, 2});
  f.uploader.tick(4096, 2, 0).wait(wait);
  KJ_REQUIRE(f.store.objects.size() == 1 && f.store.objects.contains(name(snapshot)));
}

void wideProofs(kj::WaitScope& wait) {
  auto p = policy;
  p.retentionMs = 1;
  Fixture f(p);
  auto& store = f.store;
  store.pageSizeLimit = 1000;
  // The first page alone spans 320,200 small-log positions. It must
  // still split before pruning with the larger contributor budget.
  constexpr File base{File::SNAPSHOT, 1, 1000, term};
  store.objects[name(base)] = "base";
  for (uint64_t i = 1; i <= base.end; ++i) {
    store.objects[name({File::MERGED_LOG, i, i, term})] = "merge";
    if (i <= 400) store.objects[name({File::SMALL_LOG, i, base.end, term})] = "wide";
  }
  size_t seen = 0, batches = 0;
  store.onPrune = [&](const auto&, const auto& page, const auto&) {
    ++batches;
    size_t positions = 0;
    for (const auto& entry : page) {
      const auto& file = entry.file;
      positions += file.kind == File::SMALL_LOG ? file.end - file.start + 1 : 1;
    }
    KJ_REQUIRE(positions <= MAX_PLANNING_RECORDS);
    seen += page.size();
  };
  f.uploader.firstOpen({}, ReadPlan{base, {}, {}, {}, {}, base.end});
  f.uploader.tick(4096, base.end, 0).wait(wait);
  KJ_REQUIRE(seen == store.objects.size() && store.scan == 1 && batches > 2);
}

void mergeAfterSnapshot(kj::WaitScope& wait) {
  Fixture f;
  f.rules.passes = 2;
  prepare(f, wait);
  f.uploader.upload({db, snapshot}, {}).wait(wait);
  const File third{File::SMALL_LOG, 3, 3, term}, fourth{File::SMALL_LOG, 4, 4, term};
  const File tail{File::MERGED_LOG, 3, 4, term};
  f.source.history.add(term, 1, 'c', 2);
  f.source.history.add(term, 2, 'd', 2);
  for (auto file : {third, fourth}) f.uploader.upload({db, file}, {}).wait(wait);
  f.store.onPrune = [&](const auto&, const auto&, const auto& carry) {
    KJ_REQUIRE(carry.snapshot.has_value() && carry.snapshot->file == snapshot && carry.replacements.size() == 2 &&
        carry.replacements[0].file == tail && carry.replacements[1].file == snapshot);
  };
  f.uploader.upload({db, tail}, {third, fourth}).wait(wait);
  KJ_REQUIRE(f.read().through == 4 && f.store.objects.size() == 2);
}

void pruningHandoff(kj::WaitScope& wait) {
  Fixture immediate;
  immediate.store.objects[name(snapshot)] = "base";
  immediate.uploader.firstOpen({}, ReadPlan{snapshot, {}, {}, {}, {}, 2});
  unsigned checked = 0;
  immediate.store.onPrune = [&](const auto& ctx, const auto&, const auto&) {
    KJ_REQUIRE(!ctx.retentionMs && ctx.progress);
    ++checked;
  };
  immediate.uploader.tick(4096, 2, 0).wait(wait);
  KJ_REQUIRE(checked == 1);

  auto p = policy;
  p.retentionMs = 1234;
  Fixture f(p);
  const File base{File::SNAPSHOT, 1, 1, oldTerm};
  const File a{File::MERGED_LOG, 2, 2, oldTerm}, b{File::MERGED_LOG, 3, 4, term};
  const File predecessor{File::CUT, 1, 1, oldTerm}, own{File::CUT, 3, 3, term, oldTerm};
  const File left{File::SMALL_LOG, 2, 2, oldTerm}, right{File::SMALL_LOG, 4, 4, term};
  const ReadPlan selected{base, {a, b}, {own, predecessor}, {}, {}, 4};
  auto& store = f.store;
  std::vector<coworkerd::ListedObject> listing;
  for (auto file : {base, a, b, own, predecessor}) {
    store.objects[name(file)] = "bytes";
    auto item = store.metadata(name(file));
    item.lastModifiedUnixMs = 100 + file.start;
    item.pageDateUnixMs = 500 + file.end;
    store.clocks[item.key] = {item.lastModifiedUnixMs, item.pageDateUnixMs};
    listing.push_back(item);
  }
  f.uploader.firstOpen(listing, selected);
  f.rules.passes = 2;
  listing.clear();
  KJ_REQUIRE(!store.lists);
  // Both partner creates arrive after the opener's listing.
  store.objects[name(left)] = store.objects[name(right)] = "partner";
  // A retained merge was not selected for replay. It still has the
  // earliest store time and must reach pruning on the first victim page.
  const File older{File::MERGED_LOG, 3, 3, term};
  store.objects[name(older)] = "old";
  store.clocks[name(older)] = {10, 321};
  unsigned partners = 0;
  store.onPrune = [&](const auto& ctx, const auto& page, const auto& carry) {
    KJ_REQUIRE(ctx.retentionMs == p.retentionMs && &ctx.source == &f.source && &ctx.rules == &f.rules);
    KJ_REQUIRE(carry.cutChain == selected.cutChain && carry.ownCut && carry.ownCut->file == own);
    KJ_REQUIRE(carry.ownCut->lastModifiedUnixMs == 103 && carry.ownCut->pageDateUnixMs == 503);
    KJ_REQUIRE(carry.snapshot.has_value() && carry.snapshot->file == base && carry.snapshot->pageDateUnixMs == 501);
    KJ_REQUIRE(!carry.replacements.forAllFiles());
    for (const auto& item : page)
      KJ_REQUIRE(item.pageDateUnixMs == store.metadata(name(item.file)).pageDateUnixMs);
    KJ_REQUIRE(ctx.progress && carry.replacements.size() == 4);
    auto find = [&](File file) {
      auto it = std::find_if(carry.replacements.begin(), carry.replacements.end(),
          [&](const auto& entry) { return entry.file == file; });
      KJ_REQUIRE(it != carry.replacements.end());
      return *it;
    };
    KJ_REQUIRE(find(older).lastModifiedUnixMs == 10 && find(older).pageDateUnixMs == 321);
    for (const auto& item : page) {
      if (item.file != left && item.file != right) continue;
      auto expected = item.file == left ? a : b;
      auto cover = find(expected);
      KJ_REQUIRE(cover.lastModifiedUnixMs == 100 + expected.start);
      KJ_REQUIRE(cover.pageDateUnixMs == 500 + expected.end);
      ++partners;
    }
  };
  f.uploader.tick(4096, 4, 0).wait(wait);
  f.uploader.tick(4096, 4, 0).wait(wait);
  KJ_REQUIRE(partners == 2 && store.lists == store.objects.size() && store.scan == 1);

  Fixture g(p);
  prepare(g, wait);
  const std::array inputs{g.store.metadata(name(first)), g.store.metadata(name(second))};
  g.uploader.firstOpen(inputs, g.read());
  unsigned batches = 0;
  g.store.onPrune = [&](const auto&, const auto& page, const auto& carry) {
    KJ_REQUIRE(carry.replacements.size() == 1 && carry.replacements[0].file == merged &&
        carry.replacements[0].pageDateUnixMs == g.store.date);
    KJ_REQUIRE(page.size() == 3 && page.back().file == merged);
    for (size_t i = 0; i < inputs.size(); ++i) {
      KJ_REQUIRE(name(page[i].file) == inputs[i].key);
      KJ_REQUIRE(page[i].lastModifiedUnixMs == inputs[i].lastModifiedUnixMs);
      KJ_REQUIRE(page[i].pageDateUnixMs == inputs[i].pageDateUnixMs);
    }
    ++batches;
  };
  g.uploader.upload({db, merged}, {first, second}).wait(wait);
  KJ_REQUIRE(batches == 1 && g.store.scan == 1 && g.store.lists == 3 && g.source.cache.empty());
}

void compaction(kj::WaitScope& wait) {
  Fixture f;
  prepare(f, wait);
  f.source.evictLog({db, second});
  auto run = [&] { f.uploader.upload({db, merged}, {first, second}).wait(wait); };
  rejects([&] { f.uploader.upload({db, merged}, {second}).wait(wait); });
  rejects([&] { f.uploader.upload({db, merged}, {first}).wait(wait); });
  f.store.interrupted = true;
  rejects(run);
  KJ_REQUIRE(f.store.reads == 1 && !f.store.begins);
  f.store.interrupted = false;
  auto& start = f.codec.files.images.at(f.store.objects.at(key(FileKey{db, first}))).header.preChecksum;
  auto& end = f.codec.files.images.at(f.store.objects.at(key(FileKey{db, second}))).post;
  ++start;
  rejects(run);
  --start;
  ++end;
  rejects(run);
  --end;
  KJ_REQUIRE(!f.store.begins);
  auto reads = f.store.reads;
  run();
  KJ_REQUIRE(f.store.reads == reads + 1 && f.store.objects.size() == 1 && f.source.cache.empty());
  KJ_REQUIRE(f.image(merged).header.timestampMs == 1002 && f.read().through == 2);
  KJ_REQUIRE(f.store.scan == 1 && f.store.lists == 3);
  f.source.history.add(term, 1, 'c', 2);
  auto third = File{File::SMALL_LOG, 3, 3, term};
  f.uploader.upload({db, third}, {}).wait(wait);
  f.uploader.upload({db, {File::MERGED_LOG, 1, 3, term}}, {merged, third}).wait(wait);
  KJ_REQUIRE(f.store.objects.size() == 2 && f.store.objects.contains(key(FileKey{db, merged})));
  KJ_REQUIRE(f.read().through == 3);

  Fixture g;
  prepare(g, wait);
  g.source.evictLog({db, first});
  auto& token = g.store.objects.at(key(FileKey{db, first}));
  auto original = g.codec.files.images.at(token);
  token.resize(2 * MiB + 1, '.');
  g.codec.files.images.emplace(token, original);
  g.store.onRead = [&] { g.store.etag = "\"two\""; };
  rejects([&] { g.uploader.upload({db, merged}, {first, second}).wait(wait); });
  KJ_REQUIRE(g.store.reads == 2 && !g.store.begins);
}

void snapshots(kj::WaitScope& wait) {
  Fixture f;
  prepare(f, wait);
  f.source.corrupt = true;
  rejects([&] { f.uploader.upload({db, snapshot}, {}).wait(wait); });
  KJ_REQUIRE(!f.store.begins);
  f.source.corrupt = false;
  f.source.onSnapshot = [&] {
    f.source.history.add(term, 1, 'c', 2);
  };
  f.uploader.upload({db, snapshot}, {}).wait(wait);
  KJ_REQUIRE(f.source.snapshots == 2 && f.source.history.states.size() == 4);
  KJ_REQUIRE(f.image(snapshot).pages == f.source.history.states[2] && f.read().through == 2);
  KJ_REQUIRE(f.store.objects.size() == 1 && f.store.lists >= 3);
  f.uploader.upload({db, {File::SMALL_LOG, 3, 3, term}}, {}).wait(wait);
  KJ_REQUIRE(f.read().through == 3);
}

void uncertainCompletion(kj::WaitScope& wait) {
  for (auto race : {Store::LOST_COMPLETE, Store::LATE, Store::MISSING, Store::NO_SUCH}) {
    Fixture f;
    prepare(f, wait);
    f.store.race = race;
    f.source.events.clear();
    f.uploader.upload({db, merged}, {first, second}).wait(wait);
    bool retry = race == Store::MISSING || race == Store::NO_SUCH;
    KJ_REQUIRE(f.store.aborts == 1);
    KJ_REQUIRE(f.store.begins == (retry ? 2 : 1));
    KJ_REQUIRE(f.source.publishedFiles.back() == merged && f.store.uploads.empty());
    const auto probe = "probe " + fileName(merged);
    std::vector<std::string> expected{probe, "begin", "part", "complete", probe};
    expected.emplace_back("abort");
    if (race != Store::LOST_COMPLETE) expected.push_back(probe);
    if (retry) expected.insert(expected.end(), {"begin", "part", "complete"});
    KJ_REQUIRE(f.source.events.size() >= expected.size() &&
        std::equal(expected.begin(), expected.end(), f.source.events.begin()));
    KJ_REQUIRE(f.read().through == 2);
  }
  Fixture wrong;
  prepare(wrong, wait);
  wrong.store.race = Store::LATE;
  wrong.store.wrongName = true;
  rejects([&] { wrong.uploader.upload({db, merged}, {first, second}).wait(wait); });
  KJ_REQUIRE(wrong.store.aborts == 1 && wrong.store.begins == 1 && wrong.source.publishedFiles.size() == 2);
  Fixture f;
  prepare(f, wait);
  f.store.afterPart = [&] { f.source.leased = false; };
  rejects([&] { f.uploader.upload({db, merged}, {first, second}).wait(wait); });
  KJ_REQUIRE(f.store.forbidden == 0 && f.store.completes == 0 && f.source.publishedFiles.size() == 2);
}

void competingCompletions(kj::WaitScope& wait) {
  {
    Fixture f;
    auto& store = f.store;
    FileKey file{db, merged};
    auto id = store.begin(file).wait(wait);
    auto tag = store.part(file, id, 1, "abandoned").wait(wait);
    auto gate = kj::newPromiseAndFulfiller<void>();
    store.completions[id] = &gate.promise;
    auto late = store.complete(file, id, {tag}).eagerlyEvaluate(nullptr);
    KJ_REQUIRE(!late.poll(wait) && store.abort(file, id).wait(wait));
    gate.fulfiller->fulfill();
    auto error = kj::runCatchingExceptions([&] { late.wait(wait); });
    KJ_REQUIRE(coworkerd::isStorageFailure(KJ_REQUIRE_NONNULL(error)) && store.objects.empty());
  }
  for (bool firstWins : {false, true}) {
    auto p = policy;
    p.retentionMs = 50000;
    Fixture f(p);
    prepare(f, wait);
    auto& store = f.store;
    store.race = Store::COMPETING;
    store.date = 1000050000;
    auto a = kj::newPromiseAndFulfiller<void>(), b = kj::newPromiseAndFulfiller<void>();
    store.completions = {{"1", &a.promise}, {"2", &b.promise}};
    Uploader other(db, term, p, store, f.source, f.codec, f.rules, f.sums);
    std::array logs{store.metadata(name(first)), store.metadata(name(second))};
    other.firstOpen(logs, f.read());
    auto left = f.uploader.upload({db, merged}, {first, second}).eagerlyEvaluate(nullptr);
    KJ_REQUIRE(!left.poll(wait));
    auto right = other.upload({db, merged}, {first, second}).eagerlyEvaluate(nullptr);
    KJ_REQUIRE(!right.poll(wait) && store.uploads.size() == 2 && !store.aborts);
    KJ_REQUIRE(store.uploads.at("1") != store.uploads.at("2") && f.source.publishedFiles.size() == 2);
    std::string winner = firstWins ? "1" : "2", loser = firstWins ? "2" : "1";
    auto bytes = store.uploads.at(winner);
    (firstWins ? a : b).fulfiller->fulfill();
    (firstWins ? left : right).wait(wait);
    KJ_REQUIRE(store.uploads.contains(loser) && !store.aborts && f.source.publishedFiles.size() == 3);
    std::optional<coworkerd::ListedObject> observed;
    coworkerd::ListingProgress listing;
    std::string token;
    do {
      auto page = store.list(db, token).wait(wait);
      listing.advance(page.nextToken);
      for (const auto& item : page.objects) if (item.key == name(merged)) observed = item;
      token = std::move(page.nextToken);
    } while (!token.empty());
    KJ_REQUIRE(observed.has_value());
    const bool expired = observed->pageDateUnixMs - observed->lastModifiedUnixMs >= p.retentionMs;
    KJ_REQUIRE(expired == firstWins);
    (firstWins ? b : a).fulfiller->fulfill();
    (firstWins ? right : left).wait(wait);
    auto item = store.metadata(name(merged));
    KJ_REQUIRE(store.begins == 2 && store.aborts == 1 && store.discards.front().second == loser &&
        store.completes == 2 && store.uploads.empty() && f.source.publishedFiles.size() == 4);
    KJ_REQUIRE(item.etag == observed->etag && item.lastModifiedUnixMs == observed->lastModifiedUnixMs &&
        store.objects.at(name(merged)) == bytes && f.source.publishedFiles.back() == merged && f.read().through == 2);
    KJ_REQUIRE(item.etag == "winner-" + winner && item.lastModifiedUnixMs == (firstWins ? 1000000000 : 1000050000));
  }
  for (bool failedLookup : {false, true}) {
    Fixture f;
    f.source.history.add(term, 1, 'x', 1);
    const File image{File::SNAPSHOT, 1, 1, term};
    f.store.race = Store::CONFLICT_ABSENT;
    f.store.onProbe = [&] {
      if (failedLookup && f.store.completes) coworkerd::failStorage("no answer after conflict");
    };
    rejects([&] { f.uploader.upload({db, image}, {}).wait(wait); });
    KJ_REQUIRE(f.source.publishedFiles.empty() && !f.source.uploadedThrough && f.store.objects.empty());
    KJ_REQUIRE(f.store.completes == (failedLookup ? 1 : 2) && f.store.aborts == (failedLookup ? 0 : 2));
  }
}

void discardLoser(kj::WaitScope& wait) {
  enum Outcome { DELAYED, LOST, INTERRUPTED, EXPIRED, WRONG_KEY };
  for (auto outcome : {DELAYED, LOST, INTERRUPTED, EXPIRED, WRONG_KEY}) {
    Fixture f;
    auto& store = f.store;
    auto& source = f.source;
    source.history.add(term, 1, 'x', 1);
    const File image{File::SNAPSHOT, 1, 1, term};
    auto gate = kj::newPromiseAndFulfiller<void>();
    store.race = Store::OTHER_FIRST;
    store.loseDiscard = outcome == LOST;
    if (outcome == DELAYED || outcome == INTERRUPTED) store.abortWaits = {&gate.promise};
    store.wrongName = outcome == WRONG_KEY;
    store.onProbe = [&] {
      if (outcome == EXPIRED && store.completes) source.leased = false;
    };
    {
      Uploader writer(db, term, policy, store, source, f.codec, f.rules, f.sums);
      auto result = writer.upload({db, image}, {}).eagerlyEvaluate(nullptr);
      if (outcome == EXPIRED || outcome == WRONG_KEY) {
        rejects([&] { result.wait(wait); });
        KJ_REQUIRE(!store.aborts && !store.forbidden && source.publishedFiles.empty() && !source.uploadedThrough);
        continue;
      }
      // The exact HEAD establishes publication even if no discard answer arrives.
      KJ_REQUIRE(result.poll(wait));
      result.wait(wait);
      KJ_REQUIRE(source.publishedFiles == std::vector<File>{image} && source.uploadedThrough == 1);
      const auto probe = "probe " + fileName(image);
      const std::vector<std::string> expected{probe, "begin", "part", "complete", probe, "abort"};
      KJ_REQUIRE(source.events.size() >= expected.size() &&
          std::equal(expected.begin(), expected.end(), source.events.begin()));
      KJ_REQUIRE(store.aborts == 1 && store.uploads.contains("1") && store.uploads.at("live") == "unrelated");
      if (outcome == DELAYED) {
        store.abandoned = {{{db, image}, "live", 1}, {{db, image}, "1", 1}};
        writer.expire().wait(wait);
        KJ_REQUIRE(!store.uploads.contains("1"));
        source.leased = false;
        gate.fulfiller->fulfill();
        kj::evalLater([] {}).wait(wait);
      }
    }
    if (outcome != DELAYED) {
      // No in-memory state from the interrupted writer is needed for expiry.
      store.abandoned = {{{db, image}, "live", 1}, {{db, image}, "1", 1}};
      f.uploader.expire().wait(wait);
    }
    KJ_REQUIRE(store.discards.size() == 2 && !store.forbidden);
    for (const auto& [key, id] : store.discards) KJ_REQUIRE(key == name(image) && id == "1");
    KJ_REQUIRE(store.begins == 1 && store.completes == 1 && store.uploads.size() == 1 &&
        store.uploads.at("live") == "unrelated" && store.etag == "winner" && store.modified == 1000000123);
    KJ_REQUIRE(source.publishedFiles == std::vector<File>{image} && f.read().through == 1);
  }
}

void cursorCycles(kj::WaitScope& wait) {
  for (unsigned cycle : {1, 2, 3}) {
    Fixture f;
    auto& store = f.store;
    store.cycleScan = cycle;
    if (cycle == 2) store.objects[name(second)] = "gap";
    f.uploader.firstOpen({}, {});
    auto error = kj::runCatchingExceptions([&] {
      if (cycle == 3) {
        store.multipartCycle = 1;
        f.uploader.expire().wait(wait);
      } else {
        f.uploader.tick(0, 0, 0).wait(wait);
      }
    });
    KJ_REQUIRE(coworkerd::isStorageFailure(KJ_REQUIRE_NONNULL(error)));
    if (cycle == 3) {
      KJ_REQUIRE(store.multipartCycle == 4 && !store.aborts);
    } else {
      KJ_REQUIRE(store.cyclicPages == 3);
      store.cycleScan = 0;
      store.objects.clear();
      auto before = store.scan;
      f.uploader.tick(0, 0, 0).wait(wait);
      KJ_REQUIRE(store.scan == before + 1);
    }
  }
}

void listedProgress(kj::WaitScope& wait, bool expire) {
  Fixture f;
  auto& h = f.source.history;
  h.add(term, 1, 'a', 1);
  f.uploader.upload({db, first}, {}).wait(wait);
  auto gate = kj::newPromiseAndFulfiller<void>();
  f.store.hold = &gate.promise;
  const File base{File::SNAPSHOT, 1, 1, term};
  auto image = f.uploader.upload({db, base}, {}).eagerlyEvaluate(nullptr);
  KJ_REQUIRE(!image.poll(wait));
  h.add(term, 1, 'b', 1);
  f.store.race = Store::LOST_CREATE;
  f.store.onProbe = [] { coworkerd::failStorage("no answer for log 2"); };
  rejects([&] { f.uploader.upload({db, second}, {}).wait(wait); });
  KJ_REQUIRE(f.source.uploadedThrough == 1 && f.store.objects.contains(name(second)));
  f.store.onProbe = {};
  f.store.race = Store::NONE;
  f.store.pageSizeLimit = 1000;
  if (expire) f.store.beginListing = [&] { f.source.leased = false; };
  gate.fulfiller->fulfill();
  if (expire) {
    rejects([&] { image.wait(wait); });
    KJ_REQUIRE(f.source.uploadedThrough == 1 && f.store.scan == 1 && f.source.publishedFiles.back() == base);
    return;
  }
  image.wait(wait);
  const std::vector<File> prefix{first, base, second};
  KJ_REQUIRE(f.source.publishedFiles == prefix && f.source.uploadedThrough == 2);
  h.add(term, 1, 'c', 1);
  f.uploader.upload({db, {File::SMALL_LOG, 3, 3, term}}, {}).wait(wait);
  KJ_REQUIRE(f.store.creates == 3 && f.source.uploadedThrough == 3 && f.read().through == 3);
}

void unpublishedFacet(kj::WaitScope& wait) {
  Fixture f;
  const Database facet{db.object, 7};
  f.source.assigned = f.store.listed = facet;
  f.source.history.add(term, 1, 'x', 1);
  f.source.history.commits.back().database = facet;
  Uploader uploader(facet, term, policy, f.store, f.source, f.codec, f.rules, f.sums);
  FileKey target{facet, {File::SNAPSHOT, 1, 1, term}};
  auto send = [&] { uploader.upload(target, {}).wait(wait); };
  f.source.released = false;
  rejects(send);
  KJ_REQUIRE(f.source.snapshots == 1 && !f.store.begins && f.source.publishedFiles.empty());
  f.source.released = true;
  f.source.prefixConfirmed = false;
  rejects(send);
  KJ_REQUIRE(!f.store.begins && f.source.publishedFiles.empty());
  f.source.prefixConfirmed = true;
  send();
  KJ_REQUIRE(f.source.uploadedThrough == 1 && f.store.objects.contains(key(target)));
}

// A record without its file that the bucket does not cover is an error. It is
// never taken for uploaded, neither before the package is measured nor after.
void goneBeforeUpload(kj::WaitScope& wait) {
  auto p = policy;
  p.singleRequestBytes = 64 + pageSize;
  Fixture f(p);
  f.source.history.add(term, 1, 'a', 1);
  f.source.history.add(term, 2, 'b', 2);
  auto send = [&] { f.uploader.upload({db, {File::SMALL_LOG, 1, 2, term}}, {}).wait(wait); };
  f.source.released = false;
  rejects(send);
  KJ_REQUIRE(!f.store.creates && !f.source.uploadedThrough && f.source.publishedFiles.empty());
  // The first package was read with the measuring. The second is read again.
  f.source.released = true;
  f.source.afterCommits = [&] { f.source.released = false; };
  rejects(send);
  KJ_REQUIRE(f.store.creates == 1 && f.source.uploadedThrough == 1);
  f.source.afterCommits = {};
  f.source.released = true;
  send();
  KJ_REQUIRE(f.store.creates == 2 && f.source.uploadedThrough == 2);
}

// Measuring and packing share one reading of a record, up to one request.
void readsOnce(kj::WaitScope& wait) {
  for (bool split : {false, true}) {
    auto p = policy;
    if (split) p.singleRequestBytes = 64 + pageSize;
    Fixture f(p);
    for (uint32_t n = 1; n <= 5; ++n) f.source.history.add(term, n, 'a' + n, n);
    f.uploader.upload({db, {File::SMALL_LOG, 1, 5, term}}, {}).wait(wait);
    KJ_REQUIRE(f.source.uploadedThrough == 5 && f.store.creates == (split ? 5 : 1));
    auto read = f.source.recordsRead;
    KJ_REQUIRE(read == (split ? 9 : 5), split, read);
  }
}

void coveredFacet(kj::WaitScope& wait) {
  Fixture f;
  const Database facet{db.object, 7};
  f.source.assigned = f.store.listed = facet;
  Uploader writer(facet, term, policy, f.store, f.source, f.codec, f.rules, f.sums);
  std::vector<coworkerd::ListedObject> listing;
  for (auto file : {first, second}) {
    f.source.history.add(term, 1, char(file.end), 1);
    f.source.history.commits.back().database = facet;
    writer.upload({facet, file}, {}).wait(wait);
    listing.push_back(f.store.metadata(key(FileKey{facet, file})));
  }
  Uploader reopened(facet, term, policy, f.store, f.source, f.codec, f.rules, f.sums);
  reopened.firstOpen(listing, ReadPlan{{}, {first, second}, {}, {}, {}, 2});
  f.source.now = policy.idleMs;
  f.source.released = false;  // Already published records can be gone.
  f.source.prefixConfirmed = false;
  auto idle = [&] { reopened.tick(4096, 2, 0).wait(wait); };
  rejects(idle);
  rejects([&] { reopened.upload({facet, snapshot}, {}).wait(wait); });
  KJ_REQUIRE(!f.store.begins && f.source.publishedFiles.size() == 2);
  f.source.prefixConfirmed = true;
  idle();
  KJ_REQUIRE(f.store.begins == 1 && f.store.objects.contains(key(FileKey{facet, merged})));
}

void coveredRetry(kj::WaitScope& wait) {
  Fixture f;
  f.source.history.add(term, 1, 'a', 1);
  auto retry = [&] { f.uploader.upload({db, first}, {}).wait(wait); };
  retry();
  for (uint64_t n = 2; n <= 4; ++n) {
    f.source.history.add(term, 1, char(n), 1);
    f.source.now = (n - 1) * policy.intervalMs - 1000;
    retry();
    KJ_REQUIRE(f.store.creates == n - 1);
    f.source.now += 1000;
    f.uploader.tick(4096, n, f.source.now).wait(wait);
    KJ_REQUIRE(f.store.creates == n && f.source.uploadedThrough == n);
  }
}

void listedBeforeAnswer(kj::WaitScope& wait) {
  Fixture f;
  f.source.history.add(term, 1, 'a', 1);
  f.uploader.upload({db, first}, {}).wait(wait);
  auto part = kj::newPromiseAndFulfiller<void>();
  f.store.hold = &part.promise;
  const File base{File::SNAPSHOT, 1, 1, term};
  auto snap = f.uploader.upload({db, base}, {}).eagerlyEvaluate(nullptr);
  KJ_REQUIRE(!snap.poll(wait));
  f.source.history.add(term, 1, 'b', 1);
  auto answer = kj::newPromiseAndFulfiller<void>();
  f.store.holdReply = &answer.promise;
  auto put = f.uploader.upload({db, second}, {}).eagerlyEvaluate(nullptr);
  KJ_REQUIRE(!put.poll(wait) && f.store.objects.contains(name(second)));
  part.fulfiller->fulfill();
  snap.wait(wait);
  const std::vector<File> expected{first, base, second};
  KJ_REQUIRE(f.source.publishedFiles == expected && f.source.cache.size() == 1 &&
      f.source.cache.at(name(second)) == f.store.objects.at(name(second)));
  f.source.evictLog({db, second});
  answer.fulfiller->fulfill();
  put.wait(wait);
  KJ_REQUIRE(f.source.publishedFiles == expected && f.source.cache.empty());
}

void retiredDuringHint(kj::WaitScope& wait) {
  Fixture f;
  auto& h = f.source.history;
  h.add(term, 1, 'a', 1);
  h.commits.back().payload.alarmDueUnixMs = 10;
  h.add(term, 1, 'b', 1);
  h.commits.back().payload.alarmDueUnixMs = 20;
  h.add(term, 1, 'c', 1);  // cancel
  auto gate = kj::newPromiseAndFulfiller<void>();
  f.source.holdHintReply = &gate.promise;
  auto logs = f.uploader.upload({db, {File::SMALL_LOG, 1, 3, term}}, {}).eagerlyEvaluate(nullptr);
  KJ_REQUIRE(!logs.poll(wait) && !f.store.creates && f.source.hints.size() == 1);
  const File snap{File::SNAPSHOT, 1, 3, term};
  f.uploader.upload({db, snap}, {}).wait(wait);
  KJ_REQUIRE(f.source.uploadedThrough == 3 && f.source.hints.size() == 2 && f.source.hints.back().commit == 2);
  f.source.hints.clear();
  gate.fulfiller->fulfill();
  logs.wait(wait);
  KJ_REQUIRE(f.source.hints.empty() && !f.store.creates && f.source.publishedFiles == std::vector<File>{snap});
}

void crossingSnapshot(kj::WaitScope& wait) {
  enum Order { BEFORE, AFTER, EXACT };
  for (auto order: {BEFORE, AFTER, EXACT}) {
    Fixture f;
    auto& h = f.source.history;
    constexpr unsigned width = 4096;
    auto write = [&](unsigned count, char value) {
      h.add(term, 1, value, count, width);
      auto& c = h.commits.back();
      c.payload.frames.clear();
      for (unsigned page = 1; page <= count; ++page) {
        c.payload.frames += frame(page, value, page == count ? count : 0, width);
        h.states.back()[page] = std::string(width, value);
      }
      c.postChecksum = checksum(h.states.back());
    };
    write(1024, 'a');
    h.add(term, 1, 'b', 1024, width);
    File initial{File::SMALL_LOG, 1, 2, term};
    f.uploader.upload({db, initial}, {}).wait(wait);
    auto gate = kj::newPromiseAndFulfiller<void>();
    f.source.pin = &gate.promise;
    auto preparing = f.uploader.tick(4 * MiB, 2, 0);
    KJ_REQUIRE(!preparing.poll(wait) && f.source.preparations == 1);
    write(2048, 'c');
    f.source.pinned = 3;
    if (order != EXACT) h.add(term, 1, 'd', 2048, width);
    File next{File::SMALL_LOG, 3, order == EXACT ? 3u : 4u, term};
    if (order != AFTER) f.uploader.upload({db, next}, {}).wait(wait);
    gate.fulfiller->fulfill();
    preparing.wait(wait);
    File atThree{File::SNAPSHOT, 1, 3, term}, atFour{File::SNAPSHOT, 1, 4, term};
    if (order == EXACT) {
      KJ_REQUIRE(f.store.begins == 1 && f.store.objects.contains(name(atThree)),
          "log ending at pin was excluded");
      continue;
    }
    KJ_REQUIRE(!f.store.begins && !f.store.objects.contains(name(atThree)),
        "crossing log triggered a premature snapshot");
    if (order == AFTER) {
      f.uploader.tick(4 * MiB, 2, 0).wait(wait);
      KJ_REQUIRE(f.source.preparations == 1, "unchanged snapshot prepared twice");
      f.uploader.upload({db, next}, {}).wait(wait);
    }
    f.source.pinned.reset();
    f.uploader.tick(8 * MiB, 4, 0).wait(wait);
    KJ_REQUIRE(f.source.preparations == 2 && f.store.begins == 1 &&
        f.store.objects.contains(name(atFour)) && f.read().through == 4,
        "crossing log did not count at its endpoint");
  }
}

void growingSnapshot(kj::WaitScope& wait) {
  Fixture f;
  auto& h = f.source.history;
  h.add(term, 1, 'a', 1);
  f.uploader.upload({db, first}, {}).wait(wait);
  auto listed = f.store.metadata(name(first));
  listed.size = 4 * MiB - (64 + pageSize);
  f.uploader.firstOpen({&listed, 1}, f.read());
  h.add(term, 1, 'b', 1);
  auto gate = kj::newPromiseAndFulfiller<void>();
  f.store.holdReply = &gate.promise;
  f.source.now = policy.intervalMs;
  auto tick = f.uploader.tick(4 * MiB, 2, f.source.now).eagerlyEvaluate(nullptr);
  KJ_REQUIRE(!tick.poll(wait) && f.source.uploadedThrough == 1);
  h.add(term, 1, 'c', 1);
  for (unsigned i = 2; i <= 8 * MiB / pageSize; ++i) h.states.back()[i] = std::string(pageSize, 'c');
  gate.fulfiller->fulfill();
  tick.wait(wait);
  KJ_REQUIRE(f.source.snapshots == 1 && !f.store.begins && f.source.uploadedThrough == 2);
  KJ_REQUIRE(f.read().through == 2);
}

#ifdef UPLOADER_REPLAY_TEST
void delayedSnapshot(kj::WaitScope& wait) {
  Fixture f;
  const File one{File::SMALL_LOG, 1, 1, oldTerm}, two{File::SMALL_LOG, 2, 2, oldTerm};
  const File cut{File::CUT, 3, 3, term}, base{File::SNAPSHOT, 1, 1, oldTerm};
  std::vector<coworkerd::ListedObject> listing;
  for (auto file : {one, two}) {
    auto& h = f.source.history;
    h.add(oldTerm, 1, char(file.end), 1);
    auto& c = h.commits.back();
    f.store.objects[name(file)] = f.codec.files.encode({91, 17, pageSize, 1, file.start, file.end,
        c.preChecksum, c.payload.unixMs}, c.postChecksum,
        [&](const ltx::Page& emit) { emit(1, h.states.back().at(1)); });
    listing.push_back(f.store.metadata(name(file)));
  }
  f.store.objects[name(cut)] = "cut";
  f.source.uploadedThrough = 2;
  f.uploader.firstOpen(listing, f.read());
  f.store.objects[name(base)] = f.store.objects.at(name(one));
  f.uploader.tick(4096, 2, 0).wait(wait);
  KJ_REQUIRE(!f.store.objects.contains(name(one)) && f.read().snapshot == base);
  f.source.now = policy.idleMs;
  f.uploader.tick(4096, 2, 0).wait(wait);
  KJ_REQUIRE(f.store.readFiles == std::vector<File>{two} && f.read().through == 2);
}

void uploadPressure(kj::WaitScope& wait) {
  constexpr uint64_t boundary = 65'536;
  auto p = policy;
  p.singleRequestBytes = 64 + pageSize;
  Fixture f(p);
  ReadPlan plan{};
  std::vector<coworkerd::ListedObject> listing;
  for (uint64_t n = 1; n < boundary; ++n) {
    auto& file = plan.logs.emplace_back(File{File::SMALL_LOG, n, n, term});
    listing.push_back({name(file), 1, "\"v\"", 1});
  }
  plan.through = f.source.uploadedThrough = boundary - 1;
  f.uploader.firstOpen(listing, plan);
  auto& h = f.source.history;
  h.states.resize(boundary);
  h.sizes.resize(boundary, pageSize);
  h.states.back()[1] = std::string(pageSize, 'x');
  h.add(term, 1, 'y', 1);
  h.add(term, 2, 'z', 2);
  // Two pages require separate PUTs. Only the first fits the periodic budget.
  for (unsigned pass = 0; pass < 2; ++pass) {
    f.uploader.uploadDue(boundary + 1, Uploader::Trigger::INTERVAL).wait(wait);
    KJ_REQUIRE(f.source.uploadedThrough == boundary && f.store.creates == 1);
  }
  // A closing owner may drain the remaining commit without a compaction turn.
  f.uploader.upload({db, {File::SMALL_LOG, boundary + 1, boundary + 1, term}}, {}).wait(wait);
  KJ_REQUIRE(f.source.uploadedThrough == boundary + 1 && f.store.creates == 2);
}

void coveredFiles(kj::WaitScope& wait) {
  // Snapshot 1-4 covers four small logs and one merge. The listing, one
  // confirmation of the term and then the removals, with no other request.
  enum Case { ALL, FULL_QUEUE, SUPERSEDED, LEASE_LOST, NOT_OWNER };
  for (auto test : {ALL, FULL_QUEUE, SUPERSEDED, LEASE_LOST, NOT_OWNER}) {
    Fixture f;
    auto& source = f.source;
    auto& store = f.store;
    store.pageSizeLimit = 1000;
    const File image{File::SNAPSHOT, 1, 4, term};
    for (auto file : {first, second, File{File::SMALL_LOG, 3, 3, term}, File{File::SMALL_LOG, 4, 4, term}, merged,
          image}) store.objects[name(file)] = "file";
    std::vector<coworkerd::ListedObject> listing;
    for (const auto& [path, bytes] : store.objects) listing.push_back(store.metadata(path));
    source.uploadedThrough = 4;
    f.uploader.firstOpen(listing, ReadPlan{image, {}, {}, {}, {}, 4});
    if (test == FULL_QUEUE) source.room = 2;
    if (test == SUPERSEDED) source.afterListing = [&] { source.superseded = true; };
    if (test == LEASE_LOST) source.afterListing = [&] { source.leased = false; };
    source.removing = test != NOT_OWNER;
    auto tick = [&] { f.uploader.tick(4096, 4, 0).wait(wait); };
    if (test == SUPERSEDED || test == LEASE_LOST) {
      rejects(tick);
      KJ_REQUIRE(source.events.empty() && store.objects.size() == 6 && !store.forbidden);
      continue;
    }
    tick();
    KJ_REQUIRE(store.scan == 1 && store.lists == 1 && !store.reads && !store.creates);
    if (test == NOT_OWNER) {
      KJ_REQUIRE(source.events.empty() && source.passes.empty() && store.objects.size() == 6);
      continue;
    }
    if (test == FULL_QUEUE) {
      // Nothing lists the directory again until the queue has room.
      KJ_REQUIRE(store.objects.size() == 4 && source.passes.back().removed == 2 && source.passes.back().more);
      KJ_REQUIRE(!f.uploader.due(4096, 4, 0));
      tick();
      KJ_REQUIRE(store.scan == 1);
      auto state = f.uploader.selected();
      KJ_REQUIRE(std::get<Uploader::Selected>(state).sweep, "the next owner forgot the rest");
      source.room = 100;
      KJ_REQUIRE(f.uploader.due(4096, 4, 0));
      tick();
      KJ_REQUIRE(store.scan == 2 && store.lists == 2);
    }
    KJ_REQUIRE(store.objects.size() == 1 && store.objects.contains(name(image)));
    KJ_REQUIRE(source.events.size() == 5 && !source.passes.back().more);
    KJ_REQUIRE(source.passes.back().listed == (test == FULL_QUEUE ? 4 : 6) &&
        source.passes.back().removed == (test == FULL_QUEUE ? 3 : 5));
    // Nothing more to do, and nothing that would ask for a listing.
    KJ_REQUIRE(!f.uploader.due(4096, 4, 0));
    tick();
    KJ_REQUIRE(store.scan == (test == FULL_QUEUE ? 2 : 1) && source.events.size() == 5);
  }
}

void lateRemovals(kj::WaitScope& wait) {
  // An owner sends its removals and is gone. Any part of them arrives before
  // the next owner lists the directory, the rest one by one after that owner
  // has replaced files and removed some itself. It opens from what it listed,
  // and every later reader still finds the whole history.
  constexpr Term next{3};
  constexpr uint64_t last = 3;
  const std::vector<File> covers{{File::MERGED_LOG, 1, 2, term}, {File::MERGED_LOG, 1, 3, term},
      {File::MERGED_LOG, 2, 3, term}, {File::SNAPSHOT, 1, 2, term}, {File::SNAPSHOT, 1, 3, term}};
  auto read = [](const std::set<std::string>& names, uint64_t through) {
    auto planner = coworkerd::data::newPlanner();
    do {
      for (std::string_view name : names) planner->add({&name, 1});
    } while (planner->repeat());
    auto result = planner->finish();
    auto plan = std::get_if<ReadPlan>(&result);
    KJ_REQUIRE(plan && plan->through == through, "a late removal broke the history");
    return *plan;
  };
  unsigned sent = 0;
  for (unsigned present = 0; present < 1u << covers.size(); ++present) {
    Fixture f;
    std::set<std::string> listed;
    std::vector<File> held;
    f.source.held = &held;
    f.store.pageSizeLimit = 1000;
    for (uint64_t n = 1; n <= last; ++n) listed.insert(fileName({File::SMALL_LOG, n, n, term}));
    for (size_t n = 0; n < covers.size(); ++n) if (present >> n & 1) listed.insert(fileName(covers[n]));
    std::vector<coworkerd::ListedObject> listing;
    for (const auto& file : listed) {
      f.store.objects[databasePrefix(db) + file] = "file";
      listing.push_back(f.store.metadata(databasePrefix(db) + file));
    }
    f.source.uploadedThrough = last;
    f.uploader.firstOpen(listing, read(listed, last));
    f.uploader.tick(4096, last, 0).wait(wait);
    sent += held.size();
    for (unsigned arrived = 0; arrived < 1u << held.size(); ++arrived) {
      auto found = listed;
      std::vector<File> late;
      for (size_t n = 0; n < held.size(); ++n) {
        if (arrived >> n & 1) found.erase(fileName(held[n]));
        else late.push_back(held[n]);
      }
      auto plan = read(found, last);
      for (const auto& file : late)
        KJ_REQUIRE(plan.snapshot != file && !std::ranges::contains(plan.logs, file), "removed under an opening");
      found.insert(fileName({File::CUT, last + 1, last + 1, next}));
      found.insert(fileName({File::SMALL_LOG, last + 1, last + 1, next}));
      const uint64_t from = plan.snapshot ? plan.snapshot->end + 1 : 1;
      for (auto cover : {std::optional<File>{}, std::optional(File{File::MERGED_LOG, from, last + 1, next}),
            std::optional(File{File::SNAPSHOT, 1, last + 1, next})}) {
        auto bucket = found;
        if (cover) {
          // Everything inside its range goes. That is all it could ever remove.
          std::erase_if(bucket, [&](const std::string& name) {
            auto file = *parseFileName(name);
            return file.kind != File::CUT && file.start >= cover->start &&
                (file.kind != File::SNAPSHOT || cover->kind == File::SNAPSHOT);
          });
          bucket.insert(fileName(*cover));
        }
        for (bool reverse : {false, true}) {
          auto names = bucket;
          (void)read(names, last + 1);
          for (size_t n = 0; n < late.size(); ++n) {
            names.erase(fileName(late[reverse ? late.size() - 1 - n : n]));
            (void)read(names, last + 1);
          }
        }
      }
    }
  }
  KJ_REQUIRE(sent > covers.size(), "nothing was removed", sent);
}

void selectedCover(kj::WaitScope& wait, bool otherSize) {
  // Two merges cover the partner's log, yet replay selects it because it
  // reaches further. It stays until a snapshot covers all three, and a
  // snapshot that is not listed as it was uploaded covers nothing.
  Fixture f;
  auto& h = f.source.history;
  for (uint64_t n = 1; n <= 4; ++n) h.add(term, 1, char('a' + n), 1);
  const File partner{File::SMALL_LOG, 1, 4, term}, other{File::MERGED_LOG, 3, 4, term};
  const File image{File::SNAPSHOT, 1, 4, term};
  for (auto file : {partner, merged, other}) {
    auto& last = h.commits[file.end - 1];
    f.store.objects[name(file)] = f.codec.files.encode({91, 17, pageSize, 1, file.start, file.end,
        h.commits[file.start - 1].preChecksum, last.payload.unixMs}, last.postChecksum,
        [&](const ltx::Page& emit) { emit(1, h.states[file.end].at(1)); });
  }
  std::vector<coworkerd::ListedObject> listing;
  for (const auto& [path, bytes] : f.store.objects) listing.push_back(f.store.metadata(path));
  auto selected = f.read();
  KJ_REQUIRE(selected.logs == std::vector<File>{partner});
  f.source.uploadedThrough = 4;
  f.uploader.firstOpen(listing, selected);
  f.uploader.tick(64 * MiB, 4, 0).wait(wait);
  KJ_REQUIRE(f.store.scan == 1 && f.store.objects.size() == 3 && f.source.passes.empty());
  if (otherSize) f.store.beginListing = [&] { f.store.encodedSizes[name(image)] = 7; };
  f.uploader.upload({db, image}, {}).wait(wait);
  if (otherSize) {
    KJ_REQUIRE(f.store.scan == 2 && f.store.objects.size() == 4 && f.source.passes.empty());
    return;
  }
  KJ_REQUIRE(f.store.scan == 2 && f.store.objects.size() == 1 && f.read().snapshot == image);
}

void putImageFile(Fixture& f, File file) {
  const auto& h = f.source.history;
  const auto& last = h.commits.at(file.end - 1);
  const auto& pages = h.states.at(file.end);
  f.store.objects[name(file)] = f.codec.files.encode({91, 17, last.payload.pageSize,
      static_cast<uint32_t>(pages.size()), file.start, file.end, h.commits.at(file.start - 1).preChecksum,
      last.payload.unixMs}, last.postChecksum, [&](const ltx::Page& emit) {
    for (const auto& [number, bytes] : pages) emit(number, bytes);
  });
}

void crossingPages(kj::WaitScope& wait) {
  auto p = policy;
  p.mergeCount = 2;
  Fixture f(p);
  f.source.removing = false;
  auto& h = f.source.history;
  h.add(term, 1, 'a', 1);
  h.add(term, 1, 'b', 1);
  h.add(term, 2, 'c', 2);
  h.add(term, 1, 'd', 2);
  // Only the crossing log supplies page 2. The last input rewrites page 1.
  const File crossing{File::SMALL_LOG, 2, 3, term};
  const File last{File::SMALL_LOG, 4, 4, term};
  const File combined{File::MERGED_LOG, 3, 4, term};
  putImageFile(f, snapshot);
  putImageFile(f, crossing);
  f.source.uploadedThrough = 3;
  const std::array listing{f.store.metadata(name(snapshot)), f.store.metadata(name(crossing))};
  f.uploader.firstOpen(listing, f.read());
  f.uploader.upload({db, last}, {}).wait(wait);
  auto tick = [&] { f.uploader.tick(4096, 4, 0, Uploader::Trigger::COMPACTION_ONLY).wait(wait); };
  auto& input = f.codec.files.images.at(f.store.objects.at(name(crossing)));
  ++input.post;
  rejects(tick);
  --input.post;
  KJ_REQUIRE(!f.store.begins);
  tick();
  auto plan = f.read();
  KJ_REQUIRE(plan.snapshot == snapshot && plan.logs == std::vector{combined} &&
      f.image(combined).header.preChecksum == checksum(h.states[2]) && f.image(combined).pages == h.states[4]);
}

void crossingResize(kj::WaitScope& wait) {
  auto p = policy;
  p.mergeCount = 2;
  Fixture f(p);
  f.source.removing = false;
  auto& h = f.source.history;
  // Only the snapshot boundary at 2 has a different page size from the
  // end of [2,3]. Looking back to 1 would miss the resize at 3.
  h.add(term, 1, 'a', 1, 1024);
  h.add(term, 1, 'b', 1, 512);
  h.add(term, 2, 'd', 2, 1024);
  h.states.back()[1] = std::string(1024, 'c');
  h.commits.back().postChecksum = checksum(h.states.back());
  h.add(term, 1, 'e', 2, 1024);
  h.add(term, 1, 'f', 2, 1024);
  const File crossing{File::MERGED_LOG, 2, 3, term};
  const File last{File::MERGED_LOG, 4, 5, term};
  const File combined{File::MERGED_LOG, 3, 5, term};
  putImageFile(f, snapshot);
  putImageFile(f, crossing);
  putImageFile(f, last);
  f.codec.files.images.at(f.store.objects.at(name(last))).pages.erase(2);
  f.source.uploadedThrough = 5;
  const std::array listing{f.store.metadata(name(snapshot)), f.store.metadata(name(crossing)),
      f.store.metadata(name(last))};
  f.uploader.firstOpen(listing, f.read());
  auto tick = [&] { f.uploader.tick(2048, 5, 0, Uploader::Trigger::COMPACTION_ONLY).wait(wait); };
  // The later rewrite of page 1 must not hide an incomplete resize.
  auto& pages = f.codec.files.images.at(f.store.objects.at(name(crossing))).pages;
  auto missing = pages.extract(1);
  rejects(tick);
  KJ_REQUIRE(!f.store.begins);
  pages.insert(std::move(missing));
  tick();
  auto plan = f.read();
  const auto& output = f.image(combined);
  KJ_REQUIRE(plan.snapshot == snapshot && plan.logs == std::vector{combined} &&
      output.header.preChecksum == checksum(h.states[2]) && output.header.pageSize == 1024 &&
      output.header.pageCount == 2 && output.pages == h.states[5]);
}

void deferredPartnerCount(kj::WaitScope& wait, bool hasSnapshot) {
  constexpr unsigned width = 32768;
  Fixture fixture;
  fixture.source.removing = false;
  auto& h = fixture.source.history;
  for (unsigned n = 1; n <= 132; ++n) h.add(term, 1, char(n), 1, width);
  // With a snapshot only the small logs count toward a copy by count.
  if (hasSnapshot) putImageFile(fixture, {File::SNAPSHOT, 1, 1, term});
  putImageFile(fixture, merged);
  putImageFile(fixture, {File::MERGED_LOG, 3, 4, term});
  for (unsigned n = 5; n <= 132; ++n) putImageFile(fixture, {File::SMALL_LOG, n, n, term});
  fixture.source.uploadedThrough = 132;
  std::vector<coworkerd::ListedObject> listing;
  for (auto& [path, _]: fixture.store.objects) listing.push_back(fixture.store.metadata(path));
  fixture.uploader.firstOpen(listing, fixture.read());
  // The selected files reach 4 MiB. While the pin waits the database
  // grows to 8 MiB and the 128 small logs alone do not trigger a copy.
  auto gate = kj::newPromiseAndFulfiller<void>();
  fixture.source.pin = &gate.promise;
  auto preparing = fixture.uploader.tick(width, 132, 0);
  KJ_REQUIRE(!preparing.poll(wait) && fixture.source.preparations == 1);
  h.add(term, 1, 'x', 256, width);
  for (unsigned n = 2; n <= 256; ++n) h.states.back()[n] = std::string(width, char(n));
  h.commits.back().postChecksum = checksum(h.states.back());
  gate.fulfiller->fulfill();
  preparing.wait(wait);
  const File image{File::SNAPSHOT, 1, 133, term};
  if (!hasSnapshot) {
    // Without a snapshot the two merged logs count as well. At the pinned
    // position the bytes no longer suffice and the 130 logs carry the copy.
    KJ_REQUIRE(fixture.source.preparations == 1 && fixture.store.begins == 1 &&
        fixture.read().snapshot == image, fixture.source.preparations, fixture.store.begins);
    return;
  }
  KJ_REQUIRE(!fixture.store.begins);

  // A partner's [1,3] replaces [1,2] at the same encoded size and
  // leaves [3,4] in the plan. Only the selected small log count changes.
  const File late{File::SMALL_LOG, 1, 3, term};
  putImageFile(fixture, late);
  auto plan = fixture.read();
  KJ_REQUIRE(fixture.store.objects.at(name(late)).size() == fixture.store.objects.at(name(merged)).size() &&
      plan.logs.size() == 130 && plan.logs.front() == late && plan.through == 132);
  fixture.uploader.tick(256 * width, 133, 0).wait(wait);
  KJ_REQUIRE(fixture.source.preparations == 2 && fixture.read().snapshot == image,
      fixture.source.preparations, fixture.source.mergeAttempts);
}

void openingSingleton(kj::WaitScope& wait) {
  Fixture fixture;
  std::vector<coworkerd::ListedObject> listing;
  for (unsigned n = 1; n <= 129; ++n) {
    File file{File::SMALL_LOG, n, n, term};
    fixture.source.history.add(term, 1, char(n), 1);
    putImageFile(fixture, file);
    listing.push_back(fixture.store.metadata(name(file)));
    if (n == 1 || n == 3) listing.back().size = 33 * MiB;
  }
  fixture.source.uploadedThrough = 129;
  fixture.source.onSnapshot = [] { throw KJ_EXCEPTION(DISCONNECTED, "idle close during copy"); };
  auto open = [&] {
    Uploader writer(db, term, policy, fixture.store, fixture.source, fixture.codec, fixture.rules, fixture.sums);
    writer.firstOpen(listing, fixture.read());
    writer.tick(72 * MiB, 129, 0, Uploader::Trigger::COMPACTION_ONLY).wait(wait);
  };
  rejects(open);
  open();
  const File combined{File::MERGED_LOG, 4, 129, term};
  KJ_REQUIRE(fixture.source.preparations == 1 && fixture.store.readFiles.size() == 126 &&
      fixture.store.readFiles.front().start == 4 && fixture.read().logs.back() == combined,
      fixture.source.preparations, fixture.source.mergeAttempts, fixture.store.readFiles.size());
}

// Feed both listing orders to the reader and the opening handoff. Only
// the winning log is corrupt in the failure case. Never try the loser.
ReadPlan replayChoice(Fixture& f, const std::vector<coworkerd::ListedObject>& listing, File winner) {
  auto planner = f.rules.newPlanner();
  std::vector<std::string_view> names;
  for (const auto& entry : listing) {
    auto name = std::string_view(entry.key).substr(databasePrefix(db).size());
    planner->add({&name, 1});
    names.push_back(name);
  }
  auto selected = std::get<ReadPlan>(planner->finish());
  KJ_REQUIRE(!selected.logs.empty() && selected.logs.front() == winner);
  KJ_REQUIRE(plan(names).logs == selected.logs && f.read().logs == selected.logs);
  std::vector<File> attempted, expected;
  if (selected.snapshot) expected.push_back(*selected.snapshot);
  expected.push_back(winner);
  auto error = verify(selected, [&](const File& file) {
    attempted.push_back(file);
    const auto& image = f.image(file);
    return Verification{true, image.header.preChecksum, image.post, image.post ^ (file == winner)};
  });
  KJ_REQUIRE(error.has_value() && error->reason == ReadFailure::POST_CHECKSUM &&
      error->file == winner && attempted == expected);
  return selected;
}

void identicalRanges(kj::WaitScope& wait, bool checkBytes, bool suffix) {
  auto p = policy;
  p.retentionMs = 1000;
  // Test the default count and, separately, a byte limit just above
  // the encoded size of the 63 selected one-page small logs.
  if (checkBytes) p.mergeBytes = 63 * (pageSize + 64) + 1;
  Fixture f(p);
  // With the snapshot through 2, both [2,4] logs join in the middle.
  const File winner = suffix ? File{File::MERGED_LOG, 2, 4, term} : merged;
  const File small{File::SMALL_LOG, winner.start, winner.end, term};
  auto end = winner.end + 63;
  for (uint64_t i = 1; i <= end; ++i) f.source.history.add(term, 1, char(i), 1);
  if (suffix) putImageFile(f, snapshot);
  putImageFile(f, small);
  putImageFile(f, winner);
  for (uint64_t i = winner.end + 1; i <= end; ++i) putImageFile(f, {File::SMALL_LOG, i, i, term});
  f.source.uploadedThrough = end;
  std::vector<coworkerd::ListedObject> listing;
  for (const auto& [path, bytes] : f.store.objects) listing.push_back(f.store.metadata(path));
  for (int pass = 0; pass < 2; ++pass) {
    auto selected = replayChoice(f, listing, winner);
    KJ_REQUIRE(selected.logs.size() == 64 && selected.through == end);
    KJ_REQUIRE((suffix ? selected.snapshot == snapshot : !selected.snapshot));
    f.uploader.firstOpen(listing, selected);
    f.uploader.tick(4096, end, 0).wait(wait);
    KJ_REQUIRE(f.store.objects.size() == 65u + suffix && f.store.objects.contains(name(small)) &&
        f.store.objects.contains(name(winner)) && !f.store.reads && !f.store.begins);
    std::reverse(listing.begin(), listing.end());
  }
}

void latestStart(kj::WaitScope& wait, File::Kind earlierKind) {
  const File base{File::SNAPSHOT, 1, 3, term};
  const File earlier{earlierKind, 2, 4, term}, later{File::SMALL_LOG, 3, 4, term};
  const File tail{File::SMALL_LOG, 5, 5, term};
  auto p = policy;
  // Keep [3,4] eligible for replay through the opening sweep even
  // when the lower-priority [2,4] is a physical cover.
  if (earlierKind == File::MERGED_LOG) p.retentionMs = 1000;
  // Replay needs position 4. Neither start is exact. Charge the whole
  // [3,4] even if it is larger than [2,4], and charge nothing for [2,4].
  enum Case { BELOW, EXACT, LARGER };
  for (auto scenario : {BELOW, EXACT, LARGER}) {
    for (bool reverse : {false, true}) {
      Fixture f(p);
      for (uint64_t i = 1; i <= 5; ++i) f.source.history.add(term, 1, char(i), 1);
      f.source.uploadedThrough = 5;
      for (auto file : {base, earlier, later, tail}) putImageFile(f, file);
      auto& store = f.store;
      store.encodedSizes[name(earlier)] = scenario == LARGER ? MiB / 2 : 2 * MiB;
      store.encodedSizes[name(later)] = scenario == LARGER ? 2 * MiB : MiB / 2;
      store.encodedSizes[name(tail)] = 31 * MiB + (scenario == EXACT ? MiB / 2 : 0);
      std::vector<coworkerd::ListedObject> listing;
      for (const auto& [path, bytes] : store.objects) listing.push_back(store.metadata(path));
      if (reverse) std::reverse(listing.begin(), listing.end());
      auto selected = replayChoice(f, listing, later);
      const std::vector<File> inputs{later, tail};
      KJ_REQUIRE(selected.snapshot == base && selected.logs == inputs);
      f.uploader.firstOpen(listing, selected);
      f.uploader.tick(128 * MiB, 5, 0).wait(wait);
      if (scenario == BELOW) {
        KJ_REQUIRE(!store.begins && !store.reads && store.objects.size() == listing.size());
      } else {
        // Read all of [3,4], but publish only from the end of the snapshot.
        const File combined{File::MERGED_LOG, 4, 5, term};
        KJ_REQUIRE(store.begins == 1 && store.readFiles == inputs && store.objects.contains(name(combined)));
        KJ_REQUIRE(f.image(combined).header.preChecksum == checksum(f.source.history.states[3]));
        KJ_REQUIRE(f.read().logs == std::vector<File>{combined});
      }
    }
  }
}

void competingThresholds(kj::WaitScope& wait) {
  // The same 2 + 31 MiB selected in latestStart now also meets the
  // snapshot threshold. Retain all inputs past the second tick.
  constexpr uint64_t databaseBytes = 16 * MiB;
  constexpr uint32_t width = 4096;
  auto p = policy;
  p.retentionMs = 1000;
  Fixture f(p);
  auto& h = f.source.history;
  for (uint64_t i = 1; i <= 5; ++i) h.add(term, 1, char(i), 1, width);
  for (uint32_t n = 2; n <= databaseBytes / width; ++n) h.states.back()[n] = std::string(width, char(n));
  h.commits.back().postChecksum = checksum(h.states.back());
  const File base{File::SNAPSHOT, 1, 3, term}, next{File::SNAPSHOT, 1, 5, term};
  const File later{File::SMALL_LOG, 3, 4, term}, tail{File::SMALL_LOG, 5, 5, term};
  for (auto file : {base, later, tail}) putImageFile(f, file);
  auto& store = f.store;
  store.encodedSizes[name(later)] = 2 * MiB;
  store.encodedSizes[name(tail)] = 31 * MiB;
  std::array listing{store.metadata(name(base)), store.metadata(name(later)), store.metadata(name(tail))};
  auto selected = f.read();
  const std::vector<File> inputs{later, tail};
  KJ_REQUIRE(selected.snapshot == base && selected.logs == inputs);
  f.source.uploadedThrough = 5;
  f.uploader.firstOpen(listing, selected);
  auto tick = [&] { return f.uploader.tick(databaseBytes, 5, 0); };
  auto gate = kj::newPromiseAndFulfiller<void>();
  store.hold = &gate.promise;
  auto pending = tick().eagerlyEvaluate(nullptr);
  KJ_REQUIRE(!pending.poll(wait) && f.source.snapshots == 1 && !store.reads);
  tick().wait(wait);
  KJ_REQUIRE(store.begins == 1 && store.objects.size() == listing.size());
  gate.fulfiller->fulfill();
  pending.wait(wait);
  KJ_REQUIRE(f.source.publishedFiles == std::vector<File>{next} && f.image(next).pages == h.states.back());
  tick().wait(wait);
  auto remaining = f.read();
  KJ_REQUIRE(remaining.snapshot == next && remaining.logs.empty() && store.begins == 1 && !store.reads);
  for (const auto& item : listing) { KJ_REQUIRE(store.objects.contains(item.key)); }
}

void latePartnerPut(kj::WaitScope& wait) {
  for (bool retain : {false, true}) {
    auto p = policy;
    if (retain) p.retentionMs = 1000;
    Fixture f(p);
    auto& h = f.source.history;
    h.add(term, 1, 'a', 1);
    auto late = f.codec.files.encode({91, 17, pageSize, 1, 1, 1, 0, 1001}, h.commits[0].postChecksum,
        [&](const ltx::Page& emit) { emit(1, h.states[1].at(1)); });
    h.add(term, 1, 'b', 1);
    const File pair{File::SMALL_LOG, 1, 2, term};
    f.uploader.upload({db, pair}, {}).wait(wait);
    auto item = f.store.metadata(name(pair));
    f.uploader.firstOpen({&item, 1}, f.read());
    f.uploader.tick(4096, 2, 0).wait(wait);
    KJ_REQUIRE(f.store.scan == 1 && !f.store.begins);
    // A full partner's first PUT lands after the opening sweep.
    KJ_REQUIRE(f.store.createSmallLog({db, first}, std::move(late)).wait(wait).created);
    f.source.now = p.idleMs;
    f.uploader.tick(4096, 2, 0).wait(wait);
    KJ_REQUIRE(f.store.begins == 1 && !f.source.snapshots && f.store.objects.contains(name(merged)));
    KJ_REQUIRE(f.store.objects.contains(name(first)) == retain && f.store.objects.contains(name(pair)) == retain);
    KJ_REQUIRE(f.read().logs == std::vector<File>{merged});
  }
}

// An owner hands its state to its next term again and again, through merges,
// snapshots and deletions. What it hands over is what a reader of the bucket
// would choose, and the next one goes on from there without a listing.
void handedOver(kj::WaitScope& wait) {
  for (bool partner : {false, true}) {
    auto p = policy;
    p.mergeCount = 3;
    p.snapshotFloorBytes = 1;
    p.retentionMs = 0;
    Fixture f(p);
    auto& source = f.source;
    auto& store = f.store;
    auto* now = &f.uploader;
    std::unique_ptr<Uploader> next;
    unsigned moves = 0, merged = 0, snapshots = 0, listings = 0;
    for (uint64_t n = 1; n <= 60; ++n) {
      source.history.add(term, 1, char(n), 1);
      source.now += policy.intervalMs;
      // Small enough for a snapshot now and then, else its logs are merged.
      const uint64_t bytes = n % 15 ? 256 * MiB : 1;
      now->tick(bytes, n, source.now, Uploader::Trigger::INTERVAL).wait(wait);
      if (n % 7 == 0) {
        source.now += policy.idleMs;
        now->tick(bytes, n, 0).wait(wait);
      }
      if (partner && n == 20) {
        // A partner uploads what it holds. Nobody tells the owner.
        auto& h = source.history;
        File late{File::SMALL_LOG, n - 1, n, term};
        KJ_REQUIRE(store.createSmallLog({db, late}, f.codec.files.encode({91, 17, pageSize, 1, late.start, late.end,
            h.commits[late.start - 1].preChecksum, h.commits[late.end - 1].payload.unixMs},
            h.commits[late.end - 1].postChecksum,
            [&](const ltx::Page& emit) { emit(1, h.states[late.end].at(1)); })).wait(wait).created);
      }
      auto state = now->selected();
      auto files = std::get_if<Uploader::Selected>(&state);
      KJ_REQUIRE(files, "nothing to hand over after a complete pass", n, std::get<const char*>(state));
      auto& plan = files->plan;
      source.history.check(plan, [&](const File& file) -> const Image& { return f.image(file); });
      KJ_REQUIRE(plan.through == n);
      for (auto& item : files->logs) KJ_REQUIRE(store.objects.contains(item.key), item.key.c_str());
      if (!partner) {
        auto read = f.read();
        KJ_REQUIRE(plan.snapshot == read.snapshot && plan.logs == read.logs, "another choice than the bucket's", n);
      }
      merged += std::ranges::any_of(plan.logs, [](auto& file) { return file.kind == File::MERGED_LOG; });
      snapshots += plan.snapshot.has_value();
      if (n % 3) continue;
      auto before = store.lists;
      auto successor = std::make_unique<Uploader>(db, term, p, store, source, f.codec, f.rules, f.sums);
      successor->firstOpen(files->logs, plan);
      if (!files->sweep) successor->swept();
      next = std::move(successor);
      now = next.get();
      ++moves;
      listings += store.lists - before;
    }
    KJ_REQUIRE(moves == 20 && !listings && merged && snapshots && f.read().through == 60, moves, merged, snapshots);
  }
}

void idleMergedLogs(kj::WaitScope& wait) {
  // Idleness merges small logs only. Two merged logs below the count
  // and byte thresholds stay as they are.
  Fixture f;
  auto& h = f.source.history;
  auto& store = f.store;
  for (uint64_t n = 1; n <= 14; ++n) h.add(term, 1, char('a' + n), 1);
  const File base{File::SNAPSHOT, 1, 10, term};
  const File a{File::MERGED_LOG, 11, 12, term}, b{File::MERGED_LOG, 13, 14, term};
  for (auto file : {base, a, b}) {
    auto& last = h.commits[file.end - 1];
    store.objects[name(file)] = f.codec.files.encode({91, 17, pageSize, 1, file.start, file.end,
        h.commits[file.start - 1].preChecksum, last.payload.unixMs}, last.postChecksum,
        [&](const ltx::Page& emit) { emit(1, h.states[file.end].at(1)); });
  }
  std::vector<coworkerd::ListedObject> listing;
  for (auto& [path, _] : store.objects) listing.push_back(store.metadata(path));
  auto selected = f.read();
  f.source.uploadedThrough = selected.through;
  f.uploader.firstOpen(listing, selected);
  f.source.now = policy.idleMs;
  f.uploader.tick(4096, selected.through, 0).wait(wait);
  const std::vector<File> expected{a, b};
  KJ_REQUIRE(store.objects.size() == 3 && store.readFiles.empty() && !store.begins && f.read().logs == expected);
}
#endif

void absentOwnerCut(kj::WaitScope& wait) {
  const Term owner{3};
  auto p = policy;
  p.retentionMs = 1000;
  Fixture f(p, owner);
  const File older{File::CUT, 1, 1, oldTerm}, head{File::CUT, 1, 1, term}, image{File::SNAPSHOT, 1, 1, owner};
  // Our own cut was already retired under the snapshot. Both lower
  // cuts arrived after that deletion, before reopening the database.
  for (auto file : {older, head, image}) f.store.objects[name(file)] = "late";
  f.uploader.firstOpen({}, ReadPlan{image, {}, {head}, {older}, {}, 1});
  unsigned pages = 0;
  f.store.onPrune = [&](const auto& ctx, const auto&, const auto& carry) {
    ++pages;
    KJ_REQUIRE(ctx.progress && carry.cutChain.front() == head && !carry.ownCut);
  };
  f.uploader.tick(4096, 1, 0).wait(wait);
  KJ_REQUIRE(pages == 1 && f.store.objects.contains(name(older)));
}

void directoryTies() {
  const Term top{4};
  const File head{File::CUT, 1, 1, term}, excluded{File::CUT, 2, 2, 3};
  const File base{File::SNAPSHOT, 1, 1, top};
  for (auto level : {File::MERGED_LOG, File::SMALL_LOG}) {
    const File exact{level, 2, 3, top};
    const File overlap{level == File::MERGED_LOG ? File::SMALL_LOG : File::MERGED_LOG, 1, 3, top};
    std::array names{fileName(head), fileName(excluded), fileName(base), fileName(overlap), fileName(exact)};
    for (unsigned i = 0; i < 2; ++i) {
      std::vector<std::string_view> views(names.begin(), names.end());
      auto selected = plan(views);
      KJ_REQUIRE(selected.cutChain == std::vector<File>{head} && selected.logs == std::vector<File>{exact});
#ifdef UPLOADER_REPLAY_TEST
      auto reader = coworkerd::data::newPlanner();
      reader->add(views);
      KJ_REQUIRE(std::get<ReadPlan>(reader->finish()).logs == selected.logs);
#endif
      std::reverse(names.begin(), names.end());
    }
  }
}

void recurringFlush(kj::WaitScope& wait) {
  Fixture f;
  f.store.onCreate = [&](const File&, const auto&) { ++f.source.now; };
  for (unsigned n = 1; n <= 3; ++n) {
    f.source.history.add(term, 1, char('a' + n), 1);
    f.source.now = n * policy.intervalMs;
    f.uploader.tick(4096, n, f.source.now).wait(wait);
    KJ_REQUIRE(f.store.creates == n);
  }
}


void largePageChange(kj::WaitScope& wait) {
  Fixture f;
  auto& h = f.source.history;
  h.add(term, 1, 'a', 1, 4096);
  f.uploader.upload({db, first}, {}).wait(wait);
  h.add(term, 2, 'c', 2, 8192);
  h.states.back()[1] = std::string(8192, 'b');
  h.commits.back().postChecksum = checksum(h.states.back());
  auto send = [&] { f.uploader.upload({db, second}, {}).wait(wait); };
  rejects(send);
  KJ_REQUIRE(f.store.creates == 1);
  auto& frames = h.commits.back().payload.frames;
  frames = frame(1, 'b', 0, 8192) + frames;
  send();
  KJ_REQUIRE(f.image(second).header.pageSize == 8192 && f.image(second).pages == h.states[2]);
}

void scheduling(kj::WaitScope& wait) {
  Fixture quiet;
  quiet.source.now = policy.intervalMs;
  quiet.uploader.tick(0, 0, 0).wait(wait);
  KJ_REQUIRE(quiet.store.objects.empty() && quiet.store.lists == 0);

  Fixture f;
  f.source.history.add(term, 1, 'x', 1);
  auto step = [&](uint64_t time) {
    f.source.now = time;
    f.uploader.tick(4096, 1, 0).wait(wait);
  };
  step(policy.intervalMs - 1);
  KJ_REQUIRE(!f.store.creates);
  step(policy.intervalMs);
  KJ_REQUIRE(f.store.creates == 1 && !f.store.begins);
  step(policy.idleMs - 1);
  KJ_REQUIRE(!f.store.begins);
  step(policy.idleMs);
  KJ_REQUIRE(f.store.begins == 1 && f.read().through == 1);
  step(policy.idleMs + 1);
  KJ_REQUIRE(f.store.begins == 1);
  auto retainedPolicy = policy;
  retainedPolicy.idleMs = 123456;
  retainedPolicy.retentionMs = 1234;
  Fixture retained(retainedPolicy);
  retained.source.history.add(term, 1, 'a', 1);
  retained.source.now = retainedPolicy.idleMs;
  retained.uploader.tick(4096, 1, 0).wait(wait);
  auto before = retained.source.publishedFiles.size();
  retained.uploader.tick(4096, 1, 0).wait(wait);
  KJ_REQUIRE(before == 2 && retained.source.publishedFiles.size() == before);

  Fixture busy;
  for (unsigned i = 1; i <= 64; ++i) {
    busy.source.history.add(term, 1, static_cast<char>(i), 1);
    busy.source.now += policy.intervalMs;
    busy.uploader.tick(8 * MiB, i, busy.source.now).wait(wait);
    KJ_REQUIRE(busy.store.creates == i && busy.store.begins == (i == 64));
    KJ_REQUIRE(busy.read().through == i);
  }
  KJ_REQUIRE(busy.store.objects.size() == 1 && busy.store.reads == 0);
}

// A lock page is beyond the first GiB. Reuse a single page view and a
// counting sink so the test never allocates a GiB of page data.
void largeFiles(kj::WaitScope& wait) {
  Fixture f;
  f.source.history.add(term, 1, 'a', 1);
  f.source.largeImage = true;
  const File snap{File::SNAPSHOT, 1, 1, term};
  auto gate = kj::newPromiseAndFulfiller<void>();
  f.store.hold = &gate.promise;
  auto pending = f.uploader.upload({db, snap}, {}).eagerlyEvaluate(nullptr);
  KJ_REQUIRE(!pending.poll(wait));
  f.store.abandoned = {{{db, snap}, "1", 1}};
  f.uploader.expire().wait(wait);
  KJ_REQUIRE(f.store.aborts == 0);
  gate.fulfiller->fulfill();
  pending.wait(wait);
  const std::vector<std::string> tags{"1", "2"};
  KJ_REQUIRE(f.store.finalTags == tags && f.store.objects.size() == 1);
  auto& data = f.store.objects.at(name(snap));
  KJ_REQUIRE(data.size() == 8 * MiB + 3 && data.ends_with("end"));
}

void lostAbort(kj::WaitScope& wait) {
  Fixture f;
  prepare(f, wait);
  f.store.race = Store::LOST_ABORT;
  auto merge = [&] { f.uploader.upload({db, merged}, {first, second}).wait(wait); };
  auto error = kj::runCatchingExceptions(merge);
  KJ_REQUIRE(coworkerd::isWriteOutcomeUnknown(KJ_REQUIRE_NONNULL(error)));
  KJ_REQUIRE(f.store.begins == 1 && f.store.aborts == 1 && f.source.publishedFiles.size() == 2);
  // The first discard was not answered. The next one returns NoSuchUpload,
  // and only a negative lookup after that answer lets the owner try again.
  merge();
  KJ_REQUIRE(f.store.begins == 2 && f.store.aborts == 2 && f.read().through == 2);

  Fixture g;
  prepare(g, wait);
  g.store.race = Store::LOST_ABORT;
  auto retry = [&] { g.uploader.upload({db, merged}, {first, second}).wait(wait); };
  rejects(retry);
  // In the competing history a late completion becomes visible instead.
  g.store.objects[name(merged)] = g.codec.files.encode(
      {91, 17, pageSize, 2, 1, 2, 0, 1002}, checksum(g.source.history.states[2]),
      [&](const ltx::Page& emit) {
    for (const auto& [number, bytes] : g.source.history.states[2]) emit(number, bytes);
  });
  retry();
  KJ_REQUIRE(g.store.begins == 1 && g.source.publishedFiles.back() == merged && g.read().through == 2);
}

void completionDuringRead(kj::WaitScope& wait) {
  Fixture f;
  prepare(f, wait);
  f.store.race = Store::NO_SUCH;
  f.uploader.upload({db, merged}, {first, second}).wait(wait);
  KJ_REQUIRE(f.store.begins == 2 && f.store.completes == 2);
  f.source.history.add(term, 1, 'c', 2);
  const File third{File::SMALL_LOG, 3, 3, term};
  f.uploader.upload({db, third}, {}).wait(wait);

  // Give each encoding of the same commits a distinct token. The original
  // completion arrives after the first range of the replacement was read.
  auto& token = f.store.objects.at(name(merged));
  auto& images = f.codec.files.images;
  auto image = images.at(token);
  token.resize(2 * MiB, '.');
  images.emplace(token, image);
  f.store.onRead = [&] {
    token.front() = 'L';
    images.emplace(token, image);
    f.store.etag = "\"late\"";
  };
  auto merge = [&] {
    f.uploader.upload({db, {File::MERGED_LOG, 1, 3, term}}, {merged, third}).wait(wait);
  };
  rejects(merge);
  KJ_REQUIRE(f.store.reads == 2 && f.store.begins == 2 && f.read().through == 3);
  f.store.onRead = {};
  merge();
  KJ_REQUIRE(f.store.reads == 4 && f.store.begins == 3 && f.read().through == 3);
}

void delayedAbort(kj::WaitScope& wait) {
  for (bool expiryFirst : {false, true}) {
    Fixture f;
    prepare(f, wait);
    auto merge = [&] { return f.uploader.upload({db, merged}, {first, second}); };
    f.store.afterPart = [&] { f.source.leased = false; };
    rejects([&] { merge().wait(wait); });
    f.source.leased = true;

    // Both aborts are for id 1. The second may finish and a new upload
    // lose its lease before the first answer reaches the expiry sweep.
    f.store.abandoned = {{{db, merged}, "1", 1}};
    auto a = kj::newPromiseAndFulfiller<void>();
    auto b = kj::newPromiseAndFulfiller<void>();
    f.store.abortWaits = {&a.promise, &b.promise};
    auto expiry = f.uploader.expire().eagerlyEvaluate(nullptr);
    KJ_REQUIRE(!expiry.poll(wait));
    auto retry = merge().eagerlyEvaluate(nullptr);
    KJ_REQUIRE(!retry.poll(wait));
    auto finishExpiry = [&] {
      a.fulfiller->fulfill();
      expiry.wait(wait);
    };
    if (expiryFirst) finishExpiry();
    b.fulfiller->fulfill();
    rejects([&] { retry.wait(wait); });
    KJ_REQUIRE(f.store.uploads.contains("2"));
    if (!expiryFirst) finishExpiry();

    f.source.leased = true;
    f.store.afterPart = {};
    merge().wait(wait);
    KJ_REQUIRE(f.store.aborts == 3 && f.store.begins == 3 && f.read().through == 2);
  }
}

void ownerAndLease(kj::WaitScope& wait) {
  Fixture f;
  prepare(f, wait);
  auto foreign = db;
  ++foreign.number;
  rejects([&] { f.uploader.upload({foreign, merged}, {first, second}).wait(wait); });
  rejects([&] { f.uploader.upload({db, {File::SNAPSHOT, 1, 2, oldTerm}}, {}).wait(wait); });
  rejects([&] { f.uploader.upload({db, {File::CUT, 1, 1, term}}, {}).wait(wait); });
  KJ_REQUIRE(!f.store.begins);
  auto merge = [&] { f.uploader.upload({db, merged}, {first, second}).wait(wait); };
  f.store.onProbe = [&] { f.source.leased = false; };
  rejects(merge);
  KJ_REQUIRE(!f.store.forbidden && !f.store.begins);
  f.source.leased = true;
  f.store.onProbe = {};
  f.store.onBegin = [&] { f.source.leased = false; };
  rejects(merge);
  KJ_REQUIRE(!f.store.forbidden && f.store.begins == 1);
  f.source.leased = true;
  f.store.onBegin = {};
  f.store.onProbe = [&] { f.source.leased = false; };
  rejects(merge);
  KJ_REQUIRE(!f.store.forbidden && !f.store.aborts);
  f.source.leased = true;
  f.store.onProbe = {};
  merge();
  KJ_REQUIRE(f.store.aborts == 1 && f.store.begins == 2 && f.read().through == 2);

  Fixture g;
  g.source.history.add(term, 1, 'a', 1);
  g.source.afterCommits = [&] { g.source.leased = false; };
  rejects([&] { g.uploader.upload({db, first}, {}).wait(wait); });
  KJ_REQUIRE(g.store.forbidden == 0 && g.store.creates == 0);
  g.source.leased = true;
  g.source.afterCommits = {};
  g.uploader.upload({db, first}, {}).wait(wait);
  auto original = g.store.objects.at(name(first));
  // Retry against a copy a partner already published. Both 412 and 409
  // require positive evidence before confirming the range to a new owner.
  g.uploader.firstOpen({}, {});
  g.uploader.upload({db, first}, {}).wait(wait);
  KJ_REQUIRE(g.store.objects.at(name(first)) == original);
  g.store.race = Store::CONFLICT;
  g.uploader.firstOpen({}, {});
  g.uploader.upload({db, first}, {}).wait(wait);
  KJ_REQUIRE(g.store.creates == 3 && g.source.publishedFiles.size() == 3 && g.read().through == 1);
}

void selectedSmallLogs(kj::WaitScope& wait) {
  // A delayed [1,1] loses to [1,2]. It can bring the directory to
  // 64 files or 32 MiB while replay is still below the trigger.
  enum Case { BELOW, EXACT, DELAYED, RETAINED };
  for (bool count : {true, false}) {
    for (auto scenario : {BELOW, EXACT, DELAYED, RETAINED}) {
      auto p = policy;
      if (scenario == RETAINED) p.retentionMs = 1000;
      Fixture f(p);
      auto& h = f.source.history;
      auto& store = f.store;
      const uint64_t end = (count ? 64 : 2) + (scenario != BELOW);
      for (uint64_t i = 1; i <= end; ++i) h.add(term, 1, char(i), 1);
      std::vector<coworkerd::ListedObject> listing;
      auto put = [&](File file, uint64_t size) {
        const auto& last = h.commits.at(file.end - 1);
        store.objects[name(file)] = f.codec.files.encode({91, 17, pageSize, 1, file.start, file.end,
            h.commits.at(file.start - 1).preChecksum, last.payload.unixMs}, last.postChecksum,
            [&](const ltx::Page& emit) { emit(1, h.states.at(file.end).at(1)); });
        // Model encoded lengths in listing metadata independently of the
        // token used by the fake codec to look up the actual changed pages.
        store.encodedSizes[name(file)] = size;
        listing.push_back(store.metadata(name(file)));
      };
      const File pair{File::SMALL_LOG, 1, 2, term};
      put(pair, count ? 1024 : 31 * MiB);
      if (count) {
        for (uint64_t i = 3; i <= end; ++i) put({File::SMALL_LOG, i, i, term}, 1024);
      } else if (end == 3) {
        // Only position 3 advances replay, but the reader needs all 1 MiB.
        put({File::SMALL_LOG, 2, 3, term}, MiB);
      }
      auto delayed = [&] { put(first, count ? 1024 : MiB); };
      if (scenario != DELAYED) delayed();
      auto selected = f.read();
      KJ_REQUIRE(selected.logs.front() == pair && selected.logs.size() == end - 1);
      f.source.uploadedThrough = end;
      f.uploader.firstOpen(listing, selected);
      if (scenario == DELAYED) delayed();  // Arrives before the opening sweep.
      f.uploader.tick(128 * MiB, end, 0).wait(wait);
      if (scenario == BELOW) {
        KJ_REQUIRE(!store.begins && !store.reads && store.objects.size() == end);
        continue;
      }
      const File combined{File::MERGED_LOG, 1, end, term};
      KJ_REQUIRE(store.begins == 1 && store.reads == selected.logs.size() && store.objects.contains(name(combined)));
      KJ_REQUIRE(store.objects.contains(name(first)) == (scenario == RETAINED));
      KJ_REQUIRE(store.objects.size() == (scenario == RETAINED ? end + 1 : 1));
      f.uploader.tick(128 * MiB, end, 0).wait(wait);
      KJ_REQUIRE(store.begins == 1 && f.read().through == end);
    }
  }
}

void logCountWithoutSnapshot(kj::WaitScope& wait) {
  // A database of 4 MiB or more without a snapshot never merges its merged
  // logs with each other. Until its first snapshot they count toward the
  // snapshot by count like small logs: here each holds one upload. With a
  // snapshot only the small logs count.
  enum Case { AT_LIMIT, OVER_LIMIT, WITH_SNAPSHOT };
  for (auto scenario : {AT_LIMIT, OVER_LIMIT, WITH_SNAPSHOT}) {
    Fixture f;
    auto& source = f.source;
    auto& h = source.history;
    auto& store = f.store;
    const uint64_t end = scenario == OVER_LIMIT ? 129 : 128;
    for (uint64_t i = 1; i <= end; ++i) h.add(term, 1, char(i), 1);
    std::vector<coworkerd::ListedObject> listing;
    auto put = [&](File file) {
      const auto& last = h.commits.at(file.end - 1);
      store.objects[name(file)] = f.codec.files.encode({91, 17, pageSize, 1, file.start, file.end,
          h.commits.at(file.start - 1).preChecksum, last.payload.unixMs}, last.postChecksum,
          [&](const ltx::Page& emit) { emit(1, h.states.at(file.end).at(1)); });
      listing.push_back(store.metadata(name(file)));
    };
    const File base{File::SNAPSHOT, 1, 1, term};
    if (scenario == WITH_SNAPSHOT) {
      // 63 merged and 64 small logs follow the snapshot: 127 selected logs.
      put(base);
      for (uint64_t i = 2; i <= end; ++i) put({i <= 64 ? File::MERGED_LOG : File::SMALL_LOG, i, i, term});
    } else {
      for (uint64_t i = 1; i <= end; ++i) put({File::MERGED_LOG, i, i, term});
    }
    auto selected = f.read();
    KJ_REQUIRE(selected.snapshot.has_value() == (scenario == WITH_SNAPSHOT) &&
        selected.logs.size() == (scenario == WITH_SNAPSHOT ? 127 : end) && selected.through == end);
    source.uploadedThrough = end;
    f.uploader.firstOpen(listing, selected);
    f.uploader.tick(4 * MiB, end, 0).wait(wait);
    auto after = f.read();
    if (scenario == AT_LIMIT) {
      KJ_REQUIRE(!source.preparations && !source.mergeAttempts && !store.begins && !store.reads &&
          store.objects.size() == end, source.preparations, source.mergeAttempts);
    } else if (scenario == OVER_LIMIT) {
      const File image{File::SNAPSHOT, 1, end, term};
      KJ_REQUIRE(source.preparations == 1 && source.snapshots == 1 && !source.mergeAttempts &&
          !store.reads && after.snapshot == image, source.preparations, source.mergeAttempts);
    } else {
      // The 64 small logs are due for a merge by their own count instead.
      const File combined{File::MERGED_LOG, 65, end, term};
      KJ_REQUIRE(!source.preparations && source.mergeAttempts == 1 && store.readFiles.size() == 64 &&
          store.readFiles.front().start == 65 && store.objects.contains(name(combined)) &&
          after.snapshot == base, source.preparations, source.mergeAttempts, store.readFiles.size());
    }
  }
}

void selectedBytes(kj::WaitScope& wait) {
  Fixture f;
  auto& h = f.source.history;
  h.add(term, 1, 'a', 1);
  h.add(term, 2, 'b', 2);
  const File base{File::SNAPSHOT, 1, 1, term};
  const File overlap{File::SMALL_LOG, 1, 2, oldTerm};
  // Simulate a full page from an opener. The covered entry and the
  // non-selected overlapping log must contribute no bytes.
  std::vector<coworkerd::ListedObject> listing{
      {name(first), 0, {}, 9 * MiB}, {name(overlap), 0, {}, 5 * MiB},
      {name(second), 0, {}, 4 * MiB - 1}};
  ReadPlan selected{base, {second}, {}, {}, {}, 2};
  f.store.objects[name(base)] = "base";
  for (const auto& entry : listing) {
    f.store.objects[entry.key] = "log";
    f.store.encodedSizes[entry.key] = entry.size;
  }
  f.uploader.firstOpen(listing, selected);
  f.uploader.tick(4096, 2, 0).wait(wait);
  KJ_REQUIRE(!f.source.snapshots);
  ++listing.back().size;
  f.uploader.firstOpen(listing, selected);
  f.uploader.tick(4096, 2, 0).wait(wait);
  KJ_REQUIRE(f.source.snapshots == 1 && f.read().through == 2);

  auto p = policy;
  p.mergeCount = 2;
  Fixture g(p);
  for (uint64_t i = 1; i <= 4; ++i) {
    g.source.history.add(term, 1, static_cast<char>(i), 1);
    g.source.now += policy.intervalMs;
    g.uploader.tick(8192, i, g.source.now).wait(wait);
  }
  KJ_REQUIRE(g.store.begins == 2);
  g.uploader.tick(8192, 4, g.source.now).wait(wait);
  KJ_REQUIRE(g.store.begins == 3 && g.read().logs.size() == 1);
  KJ_REQUIRE(g.store.objects.size() == 3 && g.store.objects.contains(name({File::MERGED_LOG, 1, 4, term})));
}

void lateReplies(kj::WaitScope& wait) {
  const Database facet{db.object, 12};
  for (bool uncertain : {false, true}) {
    for (auto kind : {File::SMALL_LOG, File::SNAPSHOT}) {
      Fixture f;
      auto& store = f.store;
      f.source.assigned = store.listed = facet;
      f.source.history.add(term, 1, 'a', 1);
      f.source.history.commits.front().database = facet;
      Uploader uploader(facet, term, policy, store, f.source, f.codec, f.rules, f.sums);
      FileKey target{facet, {kind, 1, 1, term}};
      auto gate = kj::newPromiseAndFulfiller<void>();
      store.holdReply = &gate.promise;
      auto sending = uploader.upload(target, {}).eagerlyEvaluate(nullptr);
      KJ_REQUIRE(!sending.poll(wait) && store.objects.contains(key(target)));
      store.failIntent = uncertain;
      if (uncertain) {
        auto error = kj::runCatchingExceptions([&] { uploader.deleteFacet().wait(wait); });
        KJ_REQUIRE(coworkerd::isWriteOutcomeUnknown(KJ_REQUIRE_NONNULL(error)));
        KJ_REQUIRE(!store.markPresent && store.objects.contains(key(target)));
      } else {
        uploader.deleteFacet().wait(wait);
        KJ_REQUIRE(store.markPresent && store.objects.empty());
      }
      auto lists = store.lists;
      gate.fulfiller->fulfill();
      sending.wait(wait);
      KJ_REQUIRE(f.source.publishedFiles.empty() && f.source.cache.empty() && store.lists == lists,
          kind == File::SNAPSHOT);
      rejects([&] { uploader.upload(target, {}).wait(wait); });
      store.failIntent = false;
      store.objects[key(target)] = "late";
      uploader.deleteFacet().wait(wait);
      KJ_REQUIRE(store.objects.empty() && store.markPresent);
    }
  }
}

void expiredReplies(kj::WaitScope& wait) {
  for (auto kind : {File::SMALL_LOG, File::SNAPSHOT}) {
    Fixture f;
    f.source.history.add(term, 1, 'a', 1);
    FileKey target{db, {kind, 1, 1, term}};
    auto gate = kj::newPromiseAndFulfiller<void>();
    f.store.holdReply = &gate.promise;
    auto sending = f.uploader.upload(target, {}).eagerlyEvaluate(nullptr);
    KJ_REQUIRE(!sending.poll(wait) && f.store.objects.contains(key(target)));
    f.source.leased = false;
    gate.fulfiller->fulfill();
    rejects([&] { sending.wait(wait); });
    KJ_REQUIRE(f.source.publishedFiles.empty() && f.source.cache.empty() && !f.store.lists);
  }
}

void alarmHints(kj::WaitScope& wait) {
  Fixture f;
  auto& h = f.source.history;
  h.add(term, 1, 'a', 1);
  h.add(term, 2, 'b', 2);
  h.add(term, 1, 'c', 2);
  h.commits[0].payload.alarmDueUnixMs = 0;
  h.commits[2].payload.alarmDueUnixMs = 87654;
  const FileKey target{db, {File::SMALL_LOG, 1, 3, term}};
  // Of the setters in one file only the last one.
  const std::vector<AlarmHint> expected{
      {{db.object.namespaceId, 7}, db.object.objectId, term, 1, 0},
      {{db.object.namespaceId, 7}, db.object.objectId, term, 3, 87654}};
  auto gate = kj::newPromiseAndFulfiller<void>();
  f.source.holdHint = &gate.promise;
  auto pending = f.uploader.upload(target, {}).eagerlyEvaluate(nullptr);
  KJ_REQUIRE(!pending.poll(wait) && !f.store.creates && f.source.publishedFiles.empty());
  gate.fulfiller->fulfill();
  pending.wait(wait);
  const std::vector<std::string> order{"hint 3", "create"};
  KJ_REQUIRE(f.source.hints == std::vector<AlarmHint>{expected.back()} && f.source.events == order && f.read().through == 3);

  auto p = policy;
  p.singleRequestBytes = 64 + pageSize;
  Fixture split(p);
  split.source.history = h;
  split.source.failHint = true;
  rejects([&] { split.uploader.upload(target, {}).wait(wait); });
  KJ_REQUIRE(!split.store.creates && split.source.publishedFiles.empty());
  split.source.failHint = false;
  split.uploader.upload(target, {}).wait(wait);
  const std::vector<std::string> splitOrder{"hint 1", "create", "create", "hint 3", "create"};
  KJ_REQUIRE(split.source.hints == expected && split.source.events == splitOrder);

  Fixture g;
  g.source.history = h;
  auto secondGate = kj::newPromiseAndFulfiller<void>();
  g.source.holdHint = &secondGate.promise;
  auto delayed = g.uploader.upload({db, first}, {}).eagerlyEvaluate(nullptr);
  KJ_REQUIRE(!delayed.poll(wait));
  g.source.leased = false;
  secondGate.fulfiller->fulfill();
  rejects([&] { delayed.wait(wait); });
  KJ_REQUIRE(g.store.forbidden == 0 && !g.store.creates);
  g.source.leased = true;
  g.source.hints.clear();
  const Database facet{db.object, 17};
  g.source.assigned = g.store.listed = facet;
  g.source.history.commits[0].database = facet;
  Uploader uploader(facet, term, policy, g.store, g.source, g.codec, g.rules, g.sums);
  rejects([&] { uploader.upload({facet, first}, {}).wait(wait); });
  KJ_REQUIRE(g.source.hints.empty() && !g.store.creates);
}

void snapshotBeforeFirstLog(kj::WaitScope& wait) {
  for (bool expired : {false, true}) {
    Fixture f;
    auto& source = f.source;
    auto& h = source.history;
    h.add(term, 1, 'a', 1);
    h.add(term, 2, 'b', 2);
    h.commits.back().payload.alarmDueUnixMs = 456;
    source.onSnapshot = [&] {
      h.add(term, 1, 'c', 2);
      h.commits.back().payload.alarmDueUnixMs = 789;
    };
    auto hint = kj::newPromiseAndFulfiller<void>();
    auto reply = kj::newPromiseAndFulfiller<void>();
    source.holdHint = &hint.promise;
    f.store.holdReply = &reply.promise;
    auto pending = f.uploader.upload({db, snapshot}, {}).eagerlyEvaluate(nullptr);
    KJ_REQUIRE(!pending.poll(wait) && source.holdHint == nullptr && h.commits.size() == 3);
    KJ_REQUIRE(!f.store.creates && !f.store.begins && f.store.objects.empty() && source.hints.empty());
    KJ_REQUIRE(source.publishedFiles.empty() && source.uploadedThrough == 0);

    hint.fulfiller->fulfill();
    KJ_REQUIRE(!pending.poll(wait) && !f.store.holdReply && f.store.completes == 1);
    const AlarmHint expected{{db.object.namespaceId, 7}, db.object.objectId, term, 2, 456};
    KJ_REQUIRE(source.hints.size() == 1 && source.hints.front() == expected);
    KJ_REQUIRE(!f.store.creates && f.store.objects.size() == 1 && f.store.objects.contains(name(snapshot)));
    const auto& image = f.image(snapshot);
    KJ_REQUIRE(image.header.first == 1 && image.header.last == 2 && image.header.timestampMs == 1002);
    KJ_REQUIRE(!image.header.preChecksum && image.post == checksum(h.states[2]) && image.pages == h.states[2]);
    KJ_REQUIRE(source.publishedFiles.empty() && source.uploadedThrough == 0 && !f.store.lists);

    source.leased = !expired;
    reply.fulfiller->fulfill();
    if (expired) {
      rejects([&] { pending.wait(wait); });
      KJ_REQUIRE(source.publishedFiles.empty() && source.uploadedThrough == 0 && !f.store.lists);
    } else {
      pending.wait(wait);
      KJ_REQUIRE(source.publishedFiles.size() == 1 && source.publishedFiles.front() == snapshot);
      KJ_REQUIRE(source.uploadedThrough == 2 && f.read().through == 2);
    }
  }
}

void firstImage(kj::WaitScope& wait) {
  Fixture f;
  KJ_REQUIRE(f.source.chainChecksum(db, 0) == 0 && f.sums.databaseChecksum(pageSize, {}) == checksumFlag);
  auto& h = f.source.history;
  h.add(term, 1, 'a', 1);
  auto& commit = h.commits.front();
  commit.preChecksum = checksumFlag;
  rejects([&] { f.uploader.upload({db, first}, {}).wait(wait); });
  commit.preChecksum = 0;
  commit.payload.frames = frame(2, 'a', 2);
  rejects([&] { f.uploader.upload({db, first}, {}).wait(wait); });
  f.source.snapshotPre = checksumFlag;
  rejects([&] { f.uploader.upload({db, {File::SNAPSHOT, 1, 1, term}}, {}).wait(wait); });
  KJ_REQUIRE(!f.store.creates && !f.store.begins && f.source.publishedFiles.empty());

  Fixture g;
  prepare(g, wait);
  auto& images = g.codec.files.images;
  // A defective input reader leaves page 1 out of the merged first image.
  auto& pages = images.at(g.source.cache.at(name(first))).pages;
  auto missing = pages.extract(1);
  rejects([&] { g.uploader.upload({db, merged}, {first, second}).wait(wait); });
  KJ_REQUIRE(!g.store.begins);
  pages.insert(std::move(missing));
  g.uploader.upload({db, merged}, {first, second}).wait(wait);
  KJ_REQUIRE(!g.image(merged).header.preChecksum && g.image(merged).pages == g.source.history.states.at(2));
}

void changingPageSize(kj::WaitScope& wait) {
  Fixture f;
  auto& h = f.source.history;
  h.add(term, 1, 'a', 1);
  h.add(term, 2, 'b', 2);
  h.add(term, 2, 'd', 2, 1024);
  auto& change = h.commits.back();
  change.payload.frames = frame(1, 'c', 0, 1024) + change.payload.frames;
  h.states.back()[1] = std::string(1024, 'c');
  change.postChecksum = checksum(h.states.back());
  change.payload.alarmDueUnixMs = 300;
  h.add(term, 1, 'e', 2, 1024);
  h.add(term, 1, 'f', 1);
  File left{File::SMALL_LOG, 1, 2, term}, middle{File::SMALL_LOG, 3, 4, term};
  File right{File::SMALL_LOG, 5, 5, term}, all{File::MERGED_LOG, 1, 5, term};
  auto send = [&] { f.uploader.upload({db, {File::SMALL_LOG, 1, 5, term}}, {}).wait(wait); };

  // Commit 4 supplies page 1 again. Its presence must not hide a missing
  // page in commit 3, even if the claimed checksums are unchanged.
  auto original = h.commits[2].payload.frames;
  h.commits[2].payload.frames.erase(0, 24 + 1024);
  rejects(send);
  h.commits[2].payload.frames = original;
  ++h.commits[2].preChecksum;
  rejects(send);
  --h.commits[2].preChecksum;
  KJ_REQUIRE(!f.store.creates && f.source.hints.empty());
  send();
  const std::vector<File> expected{left, middle, right};
  KJ_REQUIRE(f.source.publishedFiles == expected && f.read().through == 5);
  KJ_REQUIRE(f.source.hints.size() == 1 && f.source.hints[0].commit == 3);
  KJ_REQUIRE(f.image(middle).header.pageSize == 1024 && f.image(middle).pages == h.states[4]);
  KJ_REQUIRE(f.image(middle).header.preChecksum == checksum(h.states[2]));
  KJ_REQUIRE(f.image(right).header.pageSize == 512 && f.image(right).pages == h.states[5]);

  auto merge = [&] { f.uploader.upload({db, all}, expected).wait(wait); };
  auto& input = f.codec.files.images.at(f.source.cache.at(name(middle)));
  auto absent = input.pages.extract(1);
  rejects(merge);
  input.pages.insert(std::move(absent));
  input.header.pageSize = 512;
  rejects(merge);
  input.header.pageSize = 1024;
  KJ_REQUIRE(!f.store.begins);
  f.source.evictLog({db, middle});
  merge();
  KJ_REQUIRE(f.image(all).header.pageSize == 512 && f.image(all).header.timestampMs == 1005);
  KJ_REQUIRE(!f.image(all).header.preChecksum && f.image(all).post == checksum(h.states[5]));
  KJ_REQUIRE(f.image(all).pages == h.states[5] && f.read().through == 5);

  // A partner's delayed conditional create can restore the old 512-byte
  // log after its removal. Keep the resize and one-page update separate.
  Fixture g;
  g.source.history = h;
  const File resize{File::SMALL_LOG, 3, 3, term}, update{File::SMALL_LOG, 4, 4, term};
  const File result{File::MERGED_LOG, 1, 4, term};
  for (auto file : {left, resize, update}) g.uploader.upload({db, file}, {}).wait(wait);
  auto gate = kj::newPromiseAndFulfiller<void>();
  auto duplicate = gate.promise.then([&, bytes = g.store.objects.at(name(left))]() mutable {
    return g.store.createSmallLog({db, left}, std::move(bytes));
  }).eagerlyEvaluate(nullptr);
  auto combine = [&] { g.uploader.upload({db, result}, {left, resize, update}).wait(wait); };
  auto& resized = g.codec.files.images.at(g.source.cache.at(name(resize)));
  auto missing = resized.pages.extract(1);
  rejects(combine);  // The update also carries page 1. It cannot repair the resize.
  KJ_REQUIRE(!g.store.begins && !duplicate.poll(wait));
  resized.pages.insert(std::move(missing));
  g.source.cache.clear();
  combine();
  KJ_REQUIRE(!g.store.objects.contains(name(left)) && g.read().through == 4);
  gate.fulfiller->fulfill();
  KJ_REQUIRE(duplicate.wait(wait).created && g.image(left).header.pageSize == 512);
  const auto& output = g.image(result);
  KJ_REQUIRE(output.header.pageSize == 1024 && output.pages.size() == 2 && output.pages == h.states[4]);
  auto final = g.read();
  KJ_REQUIRE(final.logs.size() == 1 && final.logs.front() == result && final.through == 4);
}

void resizeAtBoundary(kj::WaitScope& wait) {
  Fixture f;
  auto& source = f.source;
  auto& h = source.history;
  h.add(term, 1, 'a', 1);
  f.uploader.upload({db, first}, {}).wait(wait);
  h.commits.clear();
  Uploader reopened(db, term, policy, f.store, source, f.codec, f.rules, f.sums);
  const std::array listing{f.store.metadata(name(first))};
  reopened.firstOpen(listing, f.read());

  h.add(term, 2, 'c', 2, 1024);
  h.states.back()[1] = std::string(1024, 'b');
  h.commits.front().postChecksum = checksum(h.states.back());
  h.commits.front().payload.alarmDueUnixMs = 7;
  h.add(term, 1, 'd', 2, 1024);
  const File third{File::SMALL_LOG, 3, 3, term};
  const File tail{File::MERGED_LOG, 2, 3, term};
  // The checksums still match the chain and commit 3 rewrites page 1.
  // Commit 2 must itself include that page when its width changes.
  rejects([&] { reopened.upload({db, {File::SMALL_LOG, 2, 3, term}}, {}).wait(wait); });
  auto& change = h.commits.front();
  change.payload.frames = frame(1, 'b', 0, 1024) + change.payload.frames;
  auto send = [&] { reopened.upload({db, second}, {}).wait(wait); };
  ++change.preChecksum;
  rejects(send);
  --change.preChecksum;
  for (auto invalid : {0u, 256u, 768u, 131072u}) {
    h.sizes[1] = invalid;
    rejects(send);
  }
  KJ_REQUIRE(f.store.creates == 1 && source.hints.empty() && source.uploadedThrough == 1);
  h.sizes[1] = 512;
  std::string original;
  f.store.onCreate = [&](const File&, const std::string& bytes) {
    original = bytes;
    Store::uncertain();
  };
  rejects(send);
  f.store.onCreate = {};
  h.sizes[1] = 0;
  h.commits.erase(h.commits.begin());
  send();  // Already verified. Reuse the exact bytes without the old WAL.
  KJ_REQUIRE(f.store.objects.at(name(second)) == original && source.hints.size() == 1);
  reopened.upload({db, third}, {}).wait(wait);
  KJ_REQUIRE(f.image(third).pages.size() == 1 && f.read().through == 3);

  auto merge = [&] { reopened.upload({db, tail}, {second, third}).wait(wait); };
  h.commits.clear();
  rejects(merge);  // The first input needs a verified predecessor too.
  h.sizes[1] = 512;
  auto& pages = f.codec.files.images.at(original).pages;
  auto missing = pages.extract(1);
  rejects(merge);
  KJ_REQUIRE(!f.store.begins && source.publishedFiles.size() == 3);
  pages.insert(std::move(missing));
  merge();
  KJ_REQUIRE(f.image(tail).pages == h.states[3] && f.read().through == 3);

  // A committed empty database has no page bytes to infer its width from.
  Fixture empty;
  auto& past = empty.source.history;
  past.states.emplace_back();
  past.sizes.push_back(1024);
  const File base{File::SNAPSHOT, 1, 1, term};
  empty.store.objects[name(base)] = empty.codec.files.encode(
      {91, 17, 1024, 0, 1, 1, 0, 1001}, checksumFlag, [](const ltx::Page&) {});
  empty.source.uploadedThrough = 1;
  empty.uploader.firstOpen({}, empty.read());
  past.add(term, 2, 'f', 2);
  past.states.back()[1] = std::string(pageSize, 'e');
  auto& next = past.commits.back();
  next.postChecksum = checksum(past.states.back());
  auto grow = [&] { empty.uploader.upload({db, second}, {}).wait(wait); };
  rejects(grow);
  next.payload.frames = frame(1, 'e') + next.payload.frames;
  grow();
  KJ_REQUIRE(empty.image(second).header.preChecksum == checksumFlag && empty.read().through == 2);
}

void snapshotAlarm(kj::WaitScope& wait) {
  // A snapshot can reach the size threshold while the timer for the
  // next small log is still running. It must not bypass the hint.
  auto p = policy;
  p.snapshotFloorBytes = pageSize;
  Fixture f(p);
  f.source.history.add(term, 1, 'a', 1);
  f.uploader.upload({db, first}, {}).wait(wait);
  f.source.history.add(term, 1, 'b', 1);
  f.source.history.commits.back().payload.alarmDueUnixMs = 27;
  f.source.events.clear();
  f.source.failHint = true;
  rejects([&] { f.uploader.upload({db, snapshot}, {}).wait(wait); });
  KJ_REQUIRE(!f.store.begins && f.source.uploadedThrough == 1);
  f.source.failHint = false;
  f.uploader.tick(pageSize, 2, 0).wait(wait);
  const AlarmHint expected{{db.object.namespaceId, 7}, db.object.objectId, term, 2, 27};
  KJ_REQUIRE(f.source.hints.size() == 1 && f.source.hints.front() == expected);
  KJ_REQUIRE(f.source.events.front() == "hint 2" && f.read().through == 2 && f.store.begins == 1);
}

void mergeAlarm(kj::WaitScope& wait) {
  Fixture f;
  auto& h = f.source.history;
  auto& source = f.source;
  h.add(term, 1, 'a', 1);
  h.add(term, 2, 'b', 2);
  h.commits.back().payload.alarmDueUnixMs = 41;
  // The owner can stage both inputs locally before any file covers this
  // tail in the bucket. The merge would be its first durable publication.
  for (auto file : {first, second}) {
    auto& commit = h.commits.at(file.end - 1);
    auto n = static_cast<uint32_t>(file.end);
    auto bytes = f.codec.files.encode({91, 17, pageSize, n, file.start, file.end,
        commit.preChecksum, commit.payload.unixMs}, commit.postChecksum,
        [&](const ltx::Page& emit) { emit(n, h.states.at(n).at(n)); });
    source.cacheLog({db, file}, std::move(bytes));
  }
  // A staged suffix cannot create the first bucket file across a gap.
  rejects([&] { f.uploader.upload({db, {File::MERGED_LOG, 2, 2, term}}, {second}).wait(wait); });
  KJ_REQUIRE(!f.store.begins && source.hints.empty());
  auto merge = [&] { f.uploader.upload({db, merged}, {first, second}).wait(wait); };
  source.failHint = true;
  rejects(merge);
  KJ_REQUIRE(!f.store.begins && source.publishedFiles.empty() && source.cache.size() == 2);
  source.failHint = false;
  merge();
  const AlarmHint expected{{db.object.namespaceId, 7}, db.object.objectId, term, 2, 41};
  KJ_REQUIRE(source.hints.size() == 1 && source.hints.front() == expected);
  KJ_REQUIRE(source.events.front() == "hint 2" && f.read().through == 2);
}

void retiredHints(kj::WaitScope& wait) {
  for (bool survives : {false, true}) {
    Fixture f;
    auto& source = f.source;
    auto& h = source.history;
    h.add(term, 1, 'a', 1);
    h.commits.back().payload.alarmDueUnixMs = 123;
    h.add(term, 1, survives ? 'a' : 'b', 1);
    const File range{File::SMALL_LOG, 1, 2, term};
    f.uploader.upload({db, range}, {}).wait(wait);
    KJ_REQUIRE(source.hints.size() == 1 && source.hints.front().commit == 1);
    // The hint owner has retired the earlier position. If still set, the
    // authoritative alarm is protected at the current position instead.
    source.hints.clear();
    const Term successor{3};
    source.owner = successor;
    if (survives) source.hints.push_back({{db.object.namespaceId, 7}, db.object.objectId, successor, 2, 123});
    const auto protection = source.hints;
    source.failHint = true;
    source.afterCommits = [] { KJ_FAIL_REQUIRE("retired history is no longer available"); };
    Uploader next(db, successor, policy, f.store, source, f.codec, f.rules, f.sums);
    const std::array listing{f.store.metadata(name(range))};
    next.firstOpen(listing, f.read());
    next.upload({db, {File::MERGED_LOG, 1, 2, successor}}, {range}).wait(wait);
    KJ_REQUIRE(f.read().through == 2 && source.hints == protection);
    next.upload({db, {File::SNAPSHOT, 1, 2, successor}}, {}).wait(wait);
    KJ_REQUIRE(f.read().through == 2 && source.hints == protection && f.store.begins == 2);
  }
}

void shrinkDuringListing(kj::WaitScope& wait) {
  Fixture f;
  auto& store = f.store;
  store.pageSizeLimit = 128;
  std::vector<coworkerd::ListedObject> logs;
  for (unsigned i = 1; i <= 63; ++i) {
    f.source.history.add(term, 1, 'a', 1);
    File log{File::SMALL_LOG, i, i, term};
    f.uploader.upload({db, log}, {}).wait(wait);
    store.encodedSizes[name(log)] = i == 63 ? 256 * 1024 : 128 * 1024;
    logs.push_back(store.metadata(name(log)));
  }
  f.uploader.firstOpen(logs, f.read());
  auto gate = kj::newPromiseAndFulfiller<void>();
  store.afterPage = [&](auto&) -> kj::Promise<void> {
    if (store.scan == 1) co_await gate.promise;
  };
  f.source.liveBytes = 128 * MiB;
  auto pass = f.uploader.tick(*f.source.liveBytes, 63, 0, Uploader::Trigger::INTERVAL);
  KJ_REQUIRE(!pass.poll(wait) && store.scan == 1);
  f.source.liveBytes = 4 * MiB;
  f.source.history.add(term, 1, 'b', 1);
  f.source.now += policy.intervalMs;
  f.uploader.uploadDue(64, Uploader::Trigger::INTERVAL).wait(wait);
  KJ_REQUIRE(f.source.uploadedThrough == 64 && !store.begins);
  f.source.history.add(term, 1, 'c', 1);
  gate.fulfiller->fulfill();
  pass.wait(wait);
  File chosen{File::SNAPSHOT, 1, 65, term};
  KJ_REQUIRE(f.source.snapshots == 1 && store.begins == 1 && store.objects.contains(name(chosen)),
      "stale size selected a merge after LIST");
}

void scheduledSnapshot(kj::WaitScope& wait) {
  auto p = policy;
  p.snapshotFloorBytes = pageSize;
  Fixture stale(p);
  stale.source.history.add(term, 1, 'a', 1);
  stale.uploader.upload({db, first}, {}).wait(wait);
  rejects([&] { stale.uploader.tick(pageSize, 2, 0).wait(wait); });
  KJ_REQUIRE(!stale.store.begins && stale.source.uploadedThrough == 1);
  for (bool failHint : {false, true}) {
    Fixture f(p);
    f.uploader.firstOpen({}, {});
    f.source.liveBytes = pageSize;
    f.store.onBegin = [&] { KJ_REQUIRE(!f.store.lists, "sweep preceded a due snapshot"); };
    auto& h = f.source.history;
    h.add(term, 1, 'a', 1);
    f.source.now = p.intervalMs;
    auto gate = kj::newPromiseAndFulfiller<void>();
    f.store.holdReply = &gate.promise;
    auto ticking = f.uploader.tick(pageSize, 1, 0, Uploader::Trigger::INTERVAL).eagerlyEvaluate(nullptr);
    KJ_REQUIRE(!ticking.poll(wait) && f.store.creates == 1 && !f.source.snapshots);
    h.add(term, 1, 'b', 1);
    h.commits.back().payload.alarmDueUnixMs = 27;
    f.source.failHint = failHint;
    // This third write lands after the transaction was fixed at 2.
    f.source.onSnapshot = [&] {
      if (h.commits.size() == 2) {
        h.add(term, 1, 'c', 1);
        h.commits.back().payload.alarmDueUnixMs = 39;
      }
    };
    gate.fulfiller->fulfill();
    if (failHint) {
      rejects([&] { ticking.wait(wait); });
      KJ_REQUIRE(f.source.snapshots == 1 && f.source.uploadedThrough == 1 && f.source.hints.empty());
      KJ_REQUIRE(!f.store.begins && f.read().through == 1 && h.commits.size() == 3);
      continue;
    }
    ticking.wait(wait);
    const std::vector<File> published{first, snapshot};
    const AlarmHint hint{{db.object.namespaceId, 7}, db.object.objectId, term, 2, 27};
    KJ_REQUIRE(f.source.snapshots == 1 && f.source.hints.size() == 1 && f.source.hints.front() == hint);
    KJ_REQUIRE(f.source.publishedFiles == published && f.source.uploadedThrough == 2);
    KJ_REQUIRE(f.store.begins == 1 && f.image(snapshot).pages == h.states.at(2) && f.read().through == 2);
    KJ_REQUIRE(h.commits.size() == 3 && f.image(snapshot).header.last == 2);
    // An explicit target is exact even when an automatic one may advance.
    rejects([&] { f.uploader.upload({db, snapshot}, {}).wait(wait); });
    KJ_REQUIRE(f.store.begins == 1 && f.source.uploadedThrough == 2 && f.source.hints.size() == 1);
  }
}

void openingCut(kj::WaitScope& wait) {
  Fixture f;
  f.source.history.add(term, 1, 'a', 1);
  f.source.history.add(term, 2, 'b', 2);
  f.source.cut = false;
  rejects([&] { f.uploader.upload({db, first}, {}).wait(wait); });
  rejects([&] { f.uploader.upload({db, snapshot}, {}).wait(wait); });
  KJ_REQUIRE(!f.store.creates && !f.store.begins && !f.source.snapshots);
  f.source.cut = true;
  f.uploader.upload({db, first}, {}).wait(wait);
  f.source.uploadedThrough = 0;
  rejects([&] { f.uploader.upload({db, second}, {}).wait(wait); });
  KJ_REQUIRE(f.store.creates == 1 && f.read().through == 1);
  f.source.uploadedThrough = 1;
  f.uploader.upload({db, second}, {}).wait(wait);
  KJ_REQUIRE(f.read().through == 2);

}

void inheritedCut(kj::WaitScope& wait) {
  // The partner set changed without reopening. The first snapshot drops
  // the cut from replay, but the sweep must still pin its listed version.
  const File inherited{File::CUT, 1, 1, oldTerm};
  const Term owner{3};
  for (bool displaced : {false, true}) {
    auto p = policy;
    p.retentionMs = 1;
    Fixture f(p, owner);
    f.source.heldCut = oldTerm;
    f.uploader.firstOpen({}, ReadPlan{{}, {}, {inherited}});
    auto& store = f.store;
    store.objects[name(inherited)] = "cut";
    store.clocks[name(inherited)] = {1000000007, 1000001555};
    if (displaced) store.objects[name({File::CUT, 1, 1, term})] = "other";
    unsigned pages = 0;
    store.onPrune = [&](const auto& ctx, const auto&, const auto& carry) {
      ++pages;
      KJ_REQUIRE(ctx.progress && !carry.cutChain.empty());
      if (displaced) {
        KJ_REQUIRE(carry.cutChain.front().term == term && !carry.ownCut);
      } else {
        KJ_REQUIRE(carry.ownCut.has_value() && carry.ownCut->file == inherited &&
            carry.ownCut->lastModifiedUnixMs == 1000000007 && carry.ownCut->pageDateUnixMs == 1000001555);
      }
    };
    f.source.history.add(owner, 1, 'a', 1);
    f.uploader.upload({db, {File::SNAPSHOT, 1, 1, owner}}, {}).wait(wait);
    KJ_REQUIRE(pages == 1);
  }
}

void pagedGap(kj::WaitScope& wait) {
  for (bool repaired : {false, true}) {
    Fixture f;
    f.source.history.add(term, 1, 'a', 1);
    auto& store = f.store;
    const File base{File::SNAPSHOT, 1, 1, term};
    const File third{File::SMALL_LOG, 3, 3, term};
    unsigned scans = 0;
    store.beginListing = [&] {
      if (++scans == 1) store.objects[name(third)] = "later";
      if (scans == 2 && repaired) store.objects[name(second)] = "behind the first cursor";
    };
    auto upload = [&] { f.uploader.upload({db, base}, {}).wait(wait); };
    if (repaired) upload();
    else rejects(upload);
    KJ_REQUIRE(scans == 2 && store.begins == 1 && store.objects.contains(name(base)));
  }
}

void successiveGaps(kj::WaitScope& wait, bool moved) {
  auto p = policy;
  p.idleMs = 1;
  Fixture f(p);
  auto& store = f.store;
  const File third{File::SMALL_LOG, 3, 3, term}, fourth{File::SMALL_LOG, 4, 4, term};
  const File fifth{File::SMALL_LOG, 5, 5, term}, sixth{File::SMALL_LOG, 6, 6, oldTerm};
  const auto behindTwo = name(second) + ".ignored", behindFive = name(fifth) + ".ignored";
  store.objects[name(first)] = "one";
  store.objects[behindTwo] = store.objects[behindFive] = store.objects[databasePrefix(db) + "z"] = "";
  f.uploader.firstOpen(std::array{store.metadata(name(first))}, {{}, {first}, {}, {}, {}, 1});
  f.source.uploadedThrough = 1;
  f.source.now = p.idleMs;  // A merge would be due if the pass continued.
  store.afterPage = [&](auto& page) -> kj::Promise<void> {
    if (store.scan == 1 && page.nextToken == behindTwo) {
      if (moved) store.objects[name(second)] = "behind the cursor";
      store.objects[name(third)] = store.objects[name(fourth)] = "ahead";
    }
    if (store.scan == 2 && page.nextToken == behindTwo && !moved) {
      // A different later file still proves the same gap after 1.
      store.objects.erase(name(third));
      store.objects.erase(name(fourth));
    }
    if (store.scan == 2 && page.nextToken == behindFive) {
      if (moved) store.objects[name(fifth)] = "behind the cursor";
      store.objects[name(sixth)] = "old tail";
    }
    co_return;
  };
  auto tick = [&] { f.uploader.tick(4096, 1, 0).wait(wait); };
  if (moved) tick();
  else {
    auto failure = kj::runCatchingExceptions(tick);
    auto& error = KJ_REQUIRE_NONNULL(failure);
    KJ_REQUIRE(coworkerd::isStorageFailure(error) && error.getDescription().contains("invalid upload directory"));
  }
  KJ_REQUIRE(store.scan == 2 && !store.begins && f.source.publishedFiles.empty());
  if (!moved) return;
  store.objects[name({File::CUT, 6, 6, term})] = "cut";
  f.uploader.tick(4096, 5, f.source.now).wait(wait);
  const std::vector<File> suffix{second, third, fourth, fifth};
  KJ_REQUIRE(store.scan == 3 && f.source.uploadedThrough == 5 && f.source.publishedFiles == suffix);
}

void sweepGaps(kj::WaitScope& wait, bool moved, bool publish) {
  Fixture f;
  auto& store = f.store;
  store.pageSizeLimit = 1000;
  std::vector<coworkerd::ListedObject> listed;
  ReadPlan opened{};
  for (uint64_t i = 1; i <= 7; ++i) {
    f.source.history.add(term, 1, 'a', 1);
    if (i > 5) continue;
    File log{File::SMALL_LOG, i, i, term};
    store.objects[name(log)] = "log";
    listed.push_back(store.metadata(name(log)));
    opened.logs.push_back(log);
  }
  opened.through = f.source.uploadedThrough = 5;
  f.uploader.firstOpen(listed, opened);
  store.afterPage = [&](auto& page) -> kj::Promise<void> {
    if (store.scan > 2) co_return;
    // Each listed prefix is contiguous. Only replay against the installed
    // plan or a local PUT answered during this walk exposes the gap.
    page.objects.resize(store.scan == 2 && moved ? 4 : 1);
    if (publish) {
      uint64_t end = 5 + store.scan;
      co_await f.uploader.upload({db, {File::SMALL_LOG, end, end, term}}, {});
    }
  };
  auto tick = [&] { f.uploader.tick(4096, 5, 0).wait(wait); };
  if (moved) tick();
  else {
    auto failure = kj::runCatchingExceptions(tick);
    auto& error = KJ_REQUIRE_NONNULL(failure);
    KJ_REQUIRE(coworkerd::isStorageFailure(error) && error.getDescription().contains("gap after fresh upload listing"));
  }
  KJ_REQUIRE(store.scan == 2 && f.source.publishedFiles.size() == (publish ? 2 : 0));
  if (!moved) return;
  uint64_t end = publish ? 8 : 6;
  File next{File::SMALL_LOG, end, end, term};
  store.objects[name(next)] = "next";
  f.uploader.tick(4096, end, 0).wait(wait);
  KJ_REQUIRE(store.scan == 3 && f.source.uploadedThrough == end && f.source.publishedFiles.back() == next);
}

void rejectedContinuation(kj::WaitScope& wait) {
  for (bool completed : {false, true}) {
    Fixture f;
    auto& store = f.store;
    FileKey file{db, merged};
    store.uploads = {{"live", "winner"}, {"survivor", "unpublished"}};
    unsigned calls = 0;
    store.multipartPage = [&](const auto& marker, const auto& id) -> MultipartCandidates {
      ++calls;
      if (calls == 2) {
        KJ_REQUIRE(marker == key(file) && id == "live");
        // Another writer resolves the boundary id between pages.
        if (completed) { KJ_REQUIRE(store.finish(file, store.uploads.at(id), "winner-tag", 42)); }
        store.uploads.erase(id);
        coworkerd::failStorage("multipart cursor no longer exists");
      }
      KJ_REQUIRE(marker.empty() && id.empty());
      if (calls == 1) return {{{file, "live", 1}}, key(file), "live"};
      return {{{file, "survivor", 2}}, {}, {}};
    };
    auto error = kj::runCatchingExceptions([&] { f.uploader.expire().wait(wait); });
    KJ_REQUIRE(coworkerd::isStorageFailure(KJ_REQUIRE_NONNULL(error)));
    KJ_REQUIRE(calls == 2 && !store.aborts && store.uploads.contains("survivor"));
    f.uploader.expire().wait(wait);
    KJ_REQUIRE(calls == 3 && store.aborts == 1 && store.uploads.empty());
    KJ_REQUIRE(store.discards.front() == std::make_pair(key(file), std::string("survivor")));
    KJ_REQUIRE(store.objects.contains(key(file)) == completed && f.source.publishedFiles.empty());
    if (completed) { KJ_REQUIRE(store.objects.at(key(file)) == "winner" && store.etag == "winner-tag"); }
  }
}

void interruptedExpiry(kj::WaitScope& wait) {
  for (bool completing : {false, true}) {
    Fixture f;
    auto& store = f.store;
    f.source.localOnly = true;
    f.source.cleanup.recordOnly = true;
    unsigned reports = 0;
    f.source.cleanup.expire = [&](const MultipartCandidate& candidate) {
      KJ_REQUIRE(candidate.id == "1" && candidate.stoppedBeforeComplete);
      ++reports;
    };
    f.source.history.add(term, 1, 'x', 1);
    const File image{File::SNAPSHOT, 1, 1, term};
    store.abandoned = {{{db, image}, "1", 1}, {{db, image}, "2", 1}};
    auto gate = kj::newPromiseAndFulfiller<void>();
    if (completing) store.completions["1"] = &gate.promise;
    else store.hold = &gate.promise;
    {
      auto work = f.uploader.upload({db, image}, {}).eagerlyEvaluate(nullptr);
      KJ_REQUIRE(!work.poll(wait) && store.completes == unsigned(completing));
      f.uploader.expire().wait(wait);
      KJ_REQUIRE(!reports);
    }
    for (unsigned pass = 1; pass <= 2; ++pass) {
      f.uploader.expire().wait(wait);
      KJ_REQUIRE(reports == (completing ? 0u : 1u) && !store.aborts && store.uploads.contains("1"));
    }
  }
}

void expire(kj::WaitScope& wait) {
  Fixture f;
  auto& store = f.store;
  store.abandoned = {{{db, merged}, "live", 1}, {{db, merged}, "old", 2},
      {{db, snapshot}, "young", f.source.nowUnixMs()}, {{db, {File::SNAPSHOT, 1, 2, 3}}, "higher", 3},
      {{db, snapshot}, "older", 4}};
  for (const auto& candidate : store.abandoned) store.uploads[candidate.id] = "upload";
  f.uploader.expire().wait(wait);
  KJ_REQUIRE(store.aborts == 2 && store.uploads.size() == 3 && store.uploads.contains("live") &&
      store.uploads.contains("young") && store.uploads.contains("higher"));
  store.race = Store::NO_SUCH;
  store.abandoned = {{{db, merged}, "gone", 3}};
  f.uploader.expire().wait(wait);
  KJ_REQUIRE(f.source.events.back() == "probe " + fileName(merged));
  f.source.leased = false;
  rejects([&] { f.uploader.expire().wait(wait); });
  KJ_REQUIRE(store.forbidden == 0);
}

// Start a snapshot at 3 with the kernel already accepting write 4. The
// two old requests were sent before takeover. An old partner can also
// recreate covered history. Enumerate every order of these five effects.
void histories(kj::WaitScope& wait) {
  std::array<int, 5> order{0, 1, 2, 3, 4};
  do {
    Fixture f;
    auto& h = f.source.history;
    h.add(oldTerm, 1, 'a', 1);
    h.add(oldTerm, 2, 'b', 2);
    h.add(term, 1, 'c', 2);
    auto& objects = f.store.objects;
    auto put = [&](File file, Pages pages) {
      auto& codec = f.codec.files;
      auto header = ltx::Header{91, 17, pageSize, static_cast<uint32_t>(h.states.at(file.end).size()),
          file.start, file.end, file.start == 1 ? 0 : checksum(h.states.at(file.start - 1)), 1000 + static_cast<int64_t>(file.end)};
      objects[name(file)] = codec.encode(header, checksum(h.states.at(file.end)), [&](const ltx::Page& emit) {
        for (auto& [n, bytes] : pages) emit(n, bytes);
      });
    };
    const File one{File::SMALL_LOG, 1, 1, oldTerm}, two{File::MERGED_LOG, 1, 2, oldTerm};
    const File three{File::SMALL_LOG, 3, 3, term}, snap{File::SNAPSHOT, 1, 3, term};
    const File cut{File::CUT, 3, 3, term}, partner{File::SMALL_LOG, 1, 2, oldTerm};
    const File late{File::MERGED_LOG, 2, 4, oldTerm};
    objects[name(cut)] = {};
    put(one, h.states[1]);
    put(two, h.states[2]);
    put(three, {{1, h.states[3].at(1)}});
    std::vector<coworkerd::ListedObject> listing;
    for (auto& [key, _] : objects) listing.push_back(f.store.metadata(key));
    f.source.uploadedThrough = 3;
    f.uploader.firstOpen(listing, f.read());
    listing.clear();
    KJ_REQUIRE(f.store.lists == 0);
    f.source.onSnapshot = [&] { h.add(term, 2, 'd', 2); };
    auto gate = kj::newPromiseAndFulfiller<void>();
    f.store.hold = &gate.promise;
    auto pending = f.uploader.upload({db, snap}, {}).eagerlyEvaluate(nullptr);
    KJ_REQUIRE(!pending.poll(wait));
    rejects([&] { f.uploader.upload({db, {File::SNAPSHOT, 1, 4, term}}, {}).wait(wait); });
    KJ_REQUIRE(f.source.snapshots == 1);
    KJ_REQUIRE(std::holds_alternative<const char*>(f.uploader.selected()), "handed over a running snapshot");
    bool written = false, swept = false, earlyPartner = false;
    f.store.changed = [&] { f.read(); };
    bool sawPartner = false;
    f.store.onPrune = [&](const auto&, const auto& page, const auto& carry) {
      KJ_REQUIRE(carry.cutChain.size() == 1 && carry.cutChain.front() == cut);
      KJ_REQUIRE(carry.ownCut.has_value() && carry.ownCut->file == cut && carry.ownCut->pageDateUnixMs == f.store.date);
      KJ_REQUIRE(carry.snapshot.has_value() && carry.snapshot->file == snap);
      for (const auto& item : page) {
        KJ_REQUIRE(item.lastModifiedUnixMs == f.store.modified && item.pageDateUnixMs == f.store.date);
        if (item.file == partner) sawPartner = true;
      }
    };
    for (int event : order) {
      switch (event) {
        case 0:
          put(partner, h.states[2]);
          earlyPartner = !swept;
          break;
        case 1:
          put(late, {{1, std::string(pageSize, 'x')}, {2, std::string(pageSize, 'y')}});
          break;
        case 2: objects.erase(name(one)); break;
        case 3:
          f.uploader.upload({db, {File::SMALL_LOG, 4, 4, term}}, {}).wait(wait);
          written = true;
          break;
        case 4:
          gate.fulfiller->fulfill();
          pending.wait(wait);
          swept = true;
          KJ_REQUIRE(f.image(snap).pages == h.states[3] && !objects.contains(name(cut)));
          break;
      }
      KJ_REQUIRE(f.read().through == (written ? 4 : 3));
    }
    KJ_REQUIRE(sawPartner == earlyPartner);
    KJ_REQUIRE(objects.contains(name(partner)) != earlyPartner && objects.contains(name(late)));
  } while (std::next_permutation(order.begin(), order.end()));
}
}  // namespace

#ifndef UPLOADER_REPLAY_TEST
// Link only this double at the pruning boundary. Retention, discovery of
// replacement evidence and the deletion protocol are tested in O7P.
namespace coworkerd::data {
std::vector<File> coveredVictims(const PruningContext& s, std::span<const ListedFile> page, CoverageState& carry) {
  std::vector<File> result;
  auto& store = *static_cast<::Source&>(s.source).backend;
  KJ_REQUIRE(!s.paused && !s.deleted && s.db == store.listed && s.term == store.source.owner && page.size() <= 1000);
  if (store.onPrune) store.onPrune(s, page, carry);
  if (s.retentionMs) return result;
  for (const auto& [file, modified, date] : page) {
    auto merged = [&](const ListedFile& cover) {
      if (carry.snapshot && cover.file.term < carry.snapshot->file.term &&
          cover.file.end > carry.snapshot->file.end) return false;
      for (const auto& cut : carry.cutChain)
        if (cover.file.term < cut.term && cover.file.end >= cut.start) return false;
      return file.kind == File::SMALL_LOG && cover.file.kind == File::MERGED_LOG &&
          file.start >= cover.file.start && file.end <= cover.file.end;
    };
    if ((carry.snapshot && file.end <= carry.snapshot->file.end && file != carry.snapshot->file) ||
        (carry.merged && merged(*carry.merged)) ||
        std::any_of(carry.replacements.begin(), carry.replacements.end(), merged) ||
        file == store.wronglyCovered) result.push_back(file);
  }
  return result;
}

kj::Promise<bool> coveredWideLog(PruningContext s, ListedFile victim, const CoverageState& boundaries,
    ReplayCovers replay) {
  auto& store = *static_cast<::Source&>(s.source).backend;
  KJ_REQUIRE(store.onWide != nullptr);
  co_return co_await store.onWide(s, victim, boundaries, replay);
}

kj::Promise<void> removeFacet(PruningContext s) {
  auto& store = *static_cast<::Source&>(s.source).backend;
  KJ_REQUIRE(s.db == store.listed && s.db.number != 0);
  s.paused = true;
  if (store.failIntent) ::Store::uncertain();
  store.markPresent = s.deleted = true;
  store.objects.clear();
  co_return;
}
}  // namespace coworkerd::data
#endif

int main() {
  thresholds();
  auto io = kj::setupAsyncIo();
  mixedVersionUploads(io.waitScope);
  boundedMerges(io.waitScope);
  idleSmallLog(io.waitScope);
  mergedLogCount(io.waitScope);
  steadyWrites(io.waitScope);
  pendingMerge(io.waitScope);
  unavailableSnapshot(io.waitScope);
  openingThreshold(io.waitScope, pageSize);
  openingThreshold(io.waitScope, 50 * MiB);
  openingFileRun(io.waitScope);
  openingSnapshotSize(io.waitScope);
  openingSnapshotCount(io.waitScope);
  brokenSnapshotOnEveryWake(io.waitScope);
  deferredMerge(io.waitScope);
  scratchBudget(io.waitScope);
  restoreFirstFile(io.waitScope);
  coveredRetry(io.waitScope);
  goneBeforeUpload(io.waitScope);
  readsOnce(io.waitScope);
  coveredFacet(io.waitScope);
  listedBeforeAnswer(io.waitScope);
  for (bool moved : {true, false}) {
    successiveGaps(io.waitScope, moved);
    sweepGaps(io.waitScope, moved, true);
    sweepGaps(io.waitScope, moved, false);
  }
#ifdef UPLOADER_REPLAY_TEST
  crossingPages(io.waitScope);
  crossingResize(io.waitScope);
  deferredPartnerCount(io.waitScope, true);
  deferredPartnerCount(io.waitScope, false);
  openingSingleton(io.waitScope);
  delayedSnapshot(io.waitScope);
  uploadPressure(io.waitScope);
  coveredFiles(io.waitScope);
  lateRemovals(io.waitScope);
  selectedCover(io.waitScope, false);
  selectedCover(io.waitScope, true);
  directoryTies();
  for (bool suffix : {false, true}) {
    identicalRanges(io.waitScope, false, suffix);
    identicalRanges(io.waitScope, true, suffix);
  }
  latestStart(io.waitScope, File::SMALL_LOG);
  latestStart(io.waitScope, File::MERGED_LOG);
  competingThresholds(io.waitScope);
  latePartnerPut(io.waitScope);
  handedOver(io.waitScope);
  idleMergedLogs(io.waitScope);
  selectedSmallLogs(io.waitScope);
  logCountWithoutSnapshot(io.waitScope);
#else
  selectedSmallLogs(io.waitScope);
  logCountWithoutSnapshot(io.waitScope);
  competingCompletions(io.waitScope);
  listedProgress(io.waitScope, false);
  listedProgress(io.waitScope, true);
  directoryTies();
  unpublishedFacet(io.waitScope);
  absentOwnerCut(io.waitScope);
  retiredDuringHint(io.waitScope);
  crossingSnapshot(io.waitScope);
  growingSnapshot(io.waitScope);
  recurringFlush(io.waitScope);
  largePageChange(io.waitScope);
  rejectedContinuation(io.waitScope);
  inheritedCut(io.waitScope);
  pendingPolicy(io.waitScope);
  unverifiedConflict(io.waitScope);
  snapshotBeforeFirstLog(io.waitScope);
  firstImage(io.waitScope);
  changingPageSize(io.waitScope);
  resizeAtBoundary(io.waitScope);
  transport(io);
  packing(io.waitScope);
  orderedCreates(io.waitScope);
  pendingSmallLog(io.waitScope);
  overlapRetry(io.waitScope);
  pruningHandoff(io.waitScope);
  mergeAfterSnapshot(io.waitScope);
  interruptedSweep(io.waitScope);
  manySnapshots(io.waitScope, false);
  manySnapshots(io.waitScope, true);
  wideProofs(io.waitScope);
  physicalCovers(io.waitScope);
  selectedSnapshot(io.waitScope);
  planningLimit(io.waitScope);
  compaction(io.waitScope);
  snapshots(io.waitScope);
  uncertainCompletion(io.waitScope);
  discardLoser(io.waitScope);
  cursorCycles(io.waitScope);
  scheduling(io.waitScope);
  selectedBytes(io.waitScope);
  ownerAndLease(io.waitScope);
  delayedAbort(io.waitScope);
  lostAbort(io.waitScope);
  completionDuringRead(io.waitScope);
  largeFiles(io.waitScope);
  alarmHints(io.waitScope);
  snapshotAlarm(io.waitScope);
  shrinkDuringListing(io.waitScope);
  scheduledSnapshot(io.waitScope);
  mergeAlarm(io.waitScope);
  retiredHints(io.waitScope);
  openingCut(io.waitScope);
  pagedGap(io.waitScope);
  lateReplies(io.waitScope);
  expiredReplies(io.waitScope);
  interruptedExpiry(io.waitScope);
  expire(io.waitScope);
  histories(io.waitScope);
#endif
}
