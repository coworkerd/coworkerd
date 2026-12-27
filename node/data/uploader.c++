#include "uploader.h"
#include "small-logs.h"
#include "upload-pruning.h"
#include "upload-scratch.h"
#include "upload-workers.h"

#include <cstring>

#include <kj/debug.h>

#include <algorithm>
#include <array>
#include <bit>
#include <cstdio>
#include <map>
#include <mutex>
#include <semaphore>
#include <set>
#include <tuple>
#include <type_traits>

namespace coworkerd::data {

// Each idle reopen pays for every selected file again. Shorten just
// that replay window without raising any configured threshold.
static uint64_t mergeCount(const UploadPolicy& policy, bool opening) {
  return opening ? std::min<uint64_t>(16, policy.mergeCount) : policy.mergeCount;
}

static constexpr uint64_t BYTE_PRIORITY = 32ull << 20;
static constexpr uint64_t COUNT_PRIORITY = 256ull << 20;

static bool snapshotByCount(const UploadState& state) {
  return state.databaseBytes <= COUNT_PRIORITY && state.selectedSmallLogs > 128;
}

static bool snapshotDue(const UploadPolicy& policy, const UploadState& state) {
  return snapshotByCount(state) ||
      (state.selectedLogBytes && state.selectedLogBytes >= std::max(state.databaseBytes, policy.snapshotFloorBytes));
}

static UploadAction nextCompaction(const UploadPolicy& policy, const UploadState& state,
    bool opening = false, bool mergeFirst = false) {
  if (!state.compactionAllowed || state.mergeOrSnapshotActive) return UploadAction::NONE;
  const bool image = snapshotDue(policy, state);
  const bool preferImage = state.databaseBytes <= BYTE_PRIORITY || snapshotByCount(state);
  if (image && (!opening || (!mergeFirst && preferImage))) return UploadAction::SNAPSHOT;
  auto count = mergeCount(policy, opening);
  if (state.smallCount && (state.smallCount >= count || state.smallBytes >= policy.mergeBytes ||
      (!state.dirty && state.idleMs >= policy.idleMs)))
    return UploadAction::MERGE;
  if (state.mergedCount > 1 && (state.mergedCount >= count || state.mergedBytes >= policy.mergeBytes))
    return UploadAction::MERGE;
  return image ? UploadAction::SNAPSHOT : UploadAction::NONE;
}

UploadAction nextUpload(const UploadPolicy& policy, const UploadState& state) {
  // A long-running snapshot does not pause uploads of subsequent commits.
  if (state.dirty && state.sinceUploadMs >= policy.intervalMs) return UploadAction::SMALL_LOG;
  return nextCompaction(policy, state);
}

namespace {

uint32_t bigEndian(const char* p) {
  auto bytes = reinterpret_cast<const unsigned char*>(p);
  return uint32_t(bytes[0]) << 24 | uint32_t(bytes[1]) << 16 | uint32_t(bytes[2]) << 8 | bytes[3];
}

// The owner has validated WAL salts and rolling checksums. A Commit carries
// only the frames (no WAL header), including exactly one final commit frame.
struct Log {
  ltx::Header header{};
  uint64_t post = 0;
  std::map<uint32_t, std::string> pages;

  void truncate(uint32_t pageCount) {
    pages.erase(pages.upper_bound(pageCount), pages.end());
    header.pageCount = pageCount;
  }

  void requireImage() const {
    KJ_REQUIRE(header.pageSize, "missing image page size");
    const auto lock = 1 + 0x40000000u / header.pageSize;
    const auto count = header.pageCount;
    KJ_REQUIRE(!pages.contains(0) && !pages.contains(lock) &&
        pages.size() == count - (count >= lock), "incomplete log image");
  }

  bool append(const FileKey& target, const Commit& commit, bool measuring = false) {
    const auto& payload = commit.payload;
    KJ_REQUIRE(commit.database == target.database && commit.term == target.file.term,
        "commit belongs to another database or term");
    KJ_REQUIRE(commit.number <= target.file.end, "commit beyond requested range");
    const bool resized = header.pageSize && payload.pageSize != header.pageSize;
    if (header.last == 0) {
      KJ_REQUIRE(commit.number == target.file.start, "missing first commit");
      header.first = commit.number;
      header.preChecksum = commit.preChecksum;
    } else {
      KJ_REQUIRE(header.last < commit.number && commit.number - header.last == 1 &&
          commit.preChecksum == post, "broken commit chain");
    }
    if (resized) pages.clear();
    header.pageSize = payload.pageSize;
    const auto size = header.pageSize;
    KJ_REQUIRE(size >= 512 && size <= 65536 && (size & (size - 1)) == 0, "invalid SQLite page size");
    const auto stride = 24 + size;
    std::string_view frames(payload.frames);
    KJ_REQUIRE(!frames.empty() && frames.size() % stride == 0, "incomplete SQLite frames");
    while (!frames.empty()) {
      auto number = bigEndian(frames.data());
      auto count = bigEndian(frames.data() + 4);
      KJ_REQUIRE(number != 0 && number != 1 + 0x40000000u / size, "invalid SQLite page");
      KJ_REQUIRE((count != 0) == (frames.size() == stride), "invalid commit boundary");
      if (!measuring || resized || commit.number == 1) pages.try_emplace(number);
      if (count) truncate(count);
      frames.remove_prefix(stride);
    }
    header.timestampMs = payload.unixMs;
    header.last = commit.number;
    post = commit.postChecksum;
    // Check this commit now. A later rewrite cannot fill a missing page.
    if (resized || commit.number == 1) {
      requireImage();
      if (measuring) pages.clear();
    }
    return resized;
  }

  void emit(const ltx::Page& sink) const {
    for (const auto& [number, bytes] : pages) sink(number, bytes);
  }
};

class StoreAdapter final: public UploadStore {
public:
  StoreAdapter(ObjectStore& store, std::string body): store(store), formatBody(std::move(body)) {
    KJ_REQUIRE(!formatBody.empty(), "missing bucket format body");
  }

  kj::Promise<ObjectListingPage> list(Database db, std::string token) override {
    return store.listPage(databasePrefix(db), 1000, std::move(token));
  }
  kj::Promise<std::optional<ListedObject>> probe(FileKey file) override {
    return store.headObject(key(file));
  }
  kj::Promise<std::optional<ListedObject>> replacement(FileKey file) override {
    auto name = key(file);
    auto page = co_await store.listPage(name, 1);
    if (page.objects.empty() || page.objects.front().key != name) co_return std::nullopt;
    co_return std::move(page.objects.front());
  }
  kj::Promise<std::string> range(FileKey file, uint64_t offset, uint64_t size, std::string etag) override {
    auto response = co_await store.getRange(key(file), offset, size, std::move(etag));
    co_return std::move(response.bytes);
  }
  kj::Promise<CreateResult> createSmallLog(FileKey file, std::string bytes) override {
    return store.createOnce(key(file), std::move(bytes));
  }
  kj::Promise<std::string> begin(FileKey file) override {
    return store.beginMultipart(key(file));
  }
  kj::Promise<std::string> part(FileKey file, std::string id, uint32_t number, std::string bytes) override {
    return store.uploadPart(key(file), std::move(id), number, std::move(bytes));
  }
  kj::Promise<void> complete(FileKey file, std::string id, std::vector<std::string> tags) override {
    return store.completeMultipart(key(file), std::move(id), std::move(tags));
  }
  kj::Promise<bool> abort(FileKey file, std::string id) override {
    return store.abortMultipart(key(file), std::move(id));
  }
  kj::Promise<MultipartCandidates> multipart(Database db, std::string keyMarker, std::string idMarker) override {
    auto page = co_await store.listMultipartPage(databasePrefix(db), std::move(keyMarker), std::move(idMarker));
    MultipartCandidates result{{}, std::move(page.nextKey), std::move(page.nextUploadId)};
    for (auto& item : page.uploads) {
      auto parsed = parseKey(item.key);
      if (!parsed) continue;
      auto file = std::get_if<FileKey>(&*parsed);
      if (file && file->database == db)
        result.uploads.push_back({*file, std::move(item.uploadId), item.initiatedUnixMs, page.dateUnixMs});
    }
    co_return result;
  }
  kj::Promise<void> remove(FileKey file) override {
    co_await store.removeListed(databasePrefix(file.database), key(file));
  }
  kj::Promise<CreateResult> markFacetIntent(FacetIntentKey intent) override {
    return store.createOnce(key(intent), formatBody);
  }
  kj::Promise<bool> facetIntentPresent(FacetIntentKey intent) override {
    co_return (co_await store.headObject(key(intent))).has_value();
  }
  kj::Promise<void> removeFacetIntent(FacetIntentKey intent) override {
    co_await store.removeListed(facetsPrefix(intent.database.object), key(intent));
  }
  kj::Promise<CreateResult> markFacetDeleted(FacetKey mark) override {
    KJ_REQUIRE(mark.deleted && mark.database.number, "expected facet deletion mark");
    return store.createOnce(key(mark), formatBody);
  }
  kj::Promise<bool> facetDeleted(FacetKey mark) override {
    KJ_REQUIRE(mark.deleted && mark.database.number, "expected facet deletion mark");
    co_return (co_await store.headObject(key(mark))).has_value();
  }
  kj::Promise<void> removeFacetObject(Database db, std::string listedKey) override {
    auto prefix = databasePrefix(db);
    KJ_REQUIRE(db.number && listedKey.starts_with(prefix),
        "object outside deleted facet");
    co_await store.removeListed(std::move(prefix), std::move(listedKey));
  }
private:
  ObjectStore& store;
  std::string formatBody;
};

// Bridge the synchronous LTX callbacks and asynchronous store requests.
// A compaction needs at most three files (output and two scan files).
// In particular sixteen stalled roots of one tenant cannot occupy all
// slots or consume the descriptor reserve needed by other tenants.
class StagingPermit {
  struct Pool {
    std::mutex lock;
    unsigned active = 0;
    std::map<std::string, unsigned> tenants;
  };
  static Pool& pool() {
    static Pool limits;
    return limits;
  }
  bool held = false;

public:
  const std::string tenant;
  const std::shared_ptr<UploadScratch> space;
  const UploadSource::Dispose dispose;
  StagingPermit(std::string_view id, std::shared_ptr<UploadScratch> poolBytes, UploadSource::Dispose dispose = nullptr)
      : tenant(id), space(std::move(poolBytes)), dispose(dispose) {
    auto& p = pool();
    std::lock_guard guard(p.lock);
    if (p.active >= 4 || p.tenants[tenant] >= 2) return;
    ++p.tenants[tenant];
    ++p.active;
    held = true;
  }
  KJ_DISALLOW_COPY_AND_MOVE(StagingPermit);
  ~StagingPermit() {
    if (!held) return;
    auto& p = pool();
    std::lock_guard guard(p.lock);
    auto entry = p.tenants.find(tenant);
    if (entry == p.tenants.end() || !entry->second || !p.active) {
      KJ_LOG(ERROR, "invalid staging permit release");
      return;
    }
    --p.active;
    if (--entry->second == 0) p.tenants.erase(entry);
  }
  explicit operator bool() const { return held; }
};

void requireCapacity(bool ok, const char* detail) {
  if (!ok) kj::throwFatalException(storageFailure(kj::Exception::Type::OVERLOADED, kj::str(detail)));
}

std::shared_ptr<UploadScratch> nodeUploadScratch() {
  static auto pool = std::make_shared<UploadScratch>(scratchPoolBytes(), scratchPoolBytes() / 2);
  return pool;
}

// A running worker and the waiting coroutine share ownership. In
// particular, cancellation cannot destroy a file underneath a worker.
class Staged {
public:
  explicit Staged(std::shared_ptr<StagingPermit> permit): permit(std::move(permit)) {}
  KJ_DISALLOW_COPY_AND_MOVE(Staged);
  ~Staged() {
    if (file && permit->dispose) {
      permit->dispose([permit = permit, handle = file.release(), charged = charged] {
        std::fclose(handle);
        permit->space->release(permit->tenant, charged);
      });
    } else {
      KJ_IF_SOME(error, kj::runCatchingExceptions([&] { close(); })) {
        KJ_LOG(ERROR, "failed to release upload scratch", error);
      }
    }
  }

  using Encode = std::function<void(const ltx::Chunk&)>;
  Encode stream;
  uint64_t bound = 0;

  void image(ltx::Header h, Encode encode) {
    // Only live sources supply immutable pins that outlive the visitor.
    // A permanently undersized share needs no temporary file. Contention
    // for a fitting share still refuses the pass before encoding starts.
    if (permit->dispose && h.version == 3 && !h.flags) {
      bound = imageScratchBytes(h.pageSize, h.pageCount);
      if (bound > permit->space->tenantLimit()) {
        stream = std::move(encode);
        return;
      }
      permit->space->acquire(permit->tenant, bound);
      charged = bound;
    }
    encode([&](std::string_view bytes) { append(bytes); });
    flush();
  }

  void close() {
    stream = {};
    file.reset();
    if (charged) permit->space->release(permit->tenant, std::exchange(charged, 0));
  }

  void flush() {
    requireStorage(file && std::fflush(file.get()) == 0, "failed to flush staged file");
  }
  void append(std::string_view chunk) {
    if (chunk.empty()) return;
    // Charge the file high water mark in 64 KiB units. LTX emits
    // separate small headers, so rounding each callback wastes space.
    constexpr uint64_t unit = 65536;
    requireCapacity(chunk.size() <= UINT64_MAX - length - (unit - 1), "upload scratch overflow");
    auto needed = (length + chunk.size() + unit - 1) / unit * unit;
    auto& pool = *permit->space;
    if (needed > charged) {
      pool.acquire(permit->tenant, needed - charged);
      charged = needed;
    }
    if (!file) {
      file.reset(std::tmpfile());
      requireStorage(file != nullptr, "cannot stage upload file");
    }
    if (pool.before) pool.before(UploadScratch::Operation::WRITE, chunk.size());
    requireStorage(std::fwrite(chunk.data(), 1, chunk.size(), file.get()) == chunk.size(),
        "failed to stage upload file");
    length += chunk.size();
  }

  std::string read(uint64_t offset, uint64_t count) const {
    auto& pool = *permit->space;
    if (pool.before) pool.before(UploadScratch::Operation::READ, count);
    requireStorage(offset <= length && count <= length - offset &&
        ::fseeko(file.get(), offset, SEEK_SET) == 0, "invalid staged range");
    std::string result(count, '\0');
    requireStorage(std::fread(result.data(), 1, count, file.get()) == count, "short staged range");
    return result;
  }
  uint64_t size() const { return length; }

private:
  std::shared_ptr<StagingPermit> permit;
  std::unique_ptr<std::FILE, decltype(&std::fclose)> file{nullptr, std::fclose};
  uint64_t length = 0, charged = 0;
};

// A listing block contains whole records. Keep one partial block on
// the loop and pass owned buffers to workers for every file operation.
class Capture {
  struct Record {
    ListedFile ref;
    uint64_t size;
    size_t tagBytes;
  };
  static_assert(std::is_trivially_copyable_v<Record>);
  UploadSource& source;
  std::shared_ptr<Staged> file;
  std::string buffer;
  size_t count = 0;
  uint64_t offset = 0;

public:
  struct Item {
    ListedFile ref;
    uint64_t size;
    std::string etag;

    ListedObject object(const Database& db) const {
      return {key(FileKey{db, ref.file}), ref.lastModifiedUnixMs, etag, size, ref.pageDateUnixMs};
    }
  };
  std::vector<Item> batch;

  Capture(UploadSource& source, std::shared_ptr<StagingPermit> permit)
      : source(source), file(std::make_shared<Staged>(permit)) {}

  void append(const File& name, const ListedObject& item) {
    Record record{{name, item.lastModifiedUnixMs, item.pageDateUnixMs}, item.size, item.etag.size()};
    buffer.append(reinterpret_cast<const char*>(&record), sizeof(record));
    buffer += item.etag;
    ++count;
  }

  bool full() const { return buffer.size() >= 64 * 1024; }
  kj::Promise<void> flush() {
    if (buffer.empty()) return kj::READY_NOW;
    return source.stage([file = file, bytes = std::exchange(buffer, {})] {
      size_t size = bytes.size();
      file->append({reinterpret_cast<const char*>(&size), sizeof(size)});
      file->append(bytes);
      file->flush();
    });
  }

  kj::Promise<void> close() {
    if (!count) return kj::READY_NOW;
    return source.stage([file = file] { file->close(); });
  }

  size_t size() const { return count; }
  void rewind() { offset = 0; }

  kj::Promise<bool> read() {
    batch.clear();
    if (offset == file->size()) co_return false;
    auto block = std::make_shared<std::string>();
    co_await source.stage([file = file, offset = offset, block] {
      size_t size;
      auto prefix = file->read(offset, sizeof(size));
      std::memcpy(&size, prefix.data(), sizeof(size));
      *block = file->read(offset + sizeof(size), size);
    });
    offset += sizeof(size_t) + block->size();
    std::string_view rest(*block);
    while (!rest.empty()) {
      Record record;
      requireCapacity(rest.size() >= sizeof(record), "short upload entry");
      std::memcpy(&record, rest.data(), sizeof(record));
      rest.remove_prefix(sizeof(record));
      requireCapacity(rest.size() >= record.tagBytes, "short upload validator");
      batch.push_back({record.ref, record.size, std::string(rest.substr(0, record.tagBytes))});
      rest.remove_prefix(record.tagBytes);
    }
    co_return true;
  }
};

void encodeSnapshot(ltx::Header h, uint64_t expected, const ltx::Pages& pages, const ltx::Chunk& output,
    const ltx::Codec& codec, const ltx::Checksums& checksums) {
  const auto lock = 1 + 0x40000000u / h.pageSize;
  std::vector<uint64_t> sums;
  auto trailer = codec.write(h, expected, [&](const ltx::Page& sink) {
    pages([&](uint32_t number, std::string_view bytes) {
      if (number == lock) return;
      if (sums.size() + 1 == lock) sums.push_back(0);
      KJ_REQUIRE(number == sums.size() + 1 && number <= h.pageCount && bytes.size() == h.pageSize,
          "incomplete snapshot page sequence");
      sums.push_back(checksums.pageChecksum(number, bytes));
      sink(number, bytes);
    });
  }, output);
  if (sums.size() + 1 == lock && h.pageCount == lock) sums.push_back(0);
  KJ_REQUIRE(sums.size() == h.pageCount && checksums.databaseChecksum(h.pageSize, sums) == expected &&
      trailer.postChecksum == expected, "snapshot does not match the chain");
}

// The synchronous LTX encoder and the upload loop alternate ownership
// of one part. Only the loop talks to the store. The last partial part
// and completion wait for both the page chain and trailer checks.
class ImageStream {
  std::counting_semaphore<2> resume{0};
  kj::Own<kj::CrossThreadPromiseFulfiller<void>> ready;
  struct Cancelled {};

public:
  std::string bytes;
  bool done = false;

  kj::Promise<void> next() {
    auto pair = kj::newPromiseAndCrossThreadFulfiller<void>();
    ready = kj::mv(pair.fulfiller);
    resume.release();
    return kj::mv(pair.promise);
  }
  // Wake a paused worker even if the owner disappears during a PUT.
  void cancel() { resume.release(); }

  void run(const Staged::Encode& encode, size_t partSize) {
    resume.acquire();
    if (!ready || !ready->isWaiting()) return;
    try {
      encode([&](std::string_view chunk) {
        while (!chunk.empty()) {
          if (bytes.empty()) bytes.reserve(partSize);
          auto n = std::min(partSize - bytes.size(), chunk.size());
          bytes.append(chunk.substr(0, n));
          chunk.remove_prefix(n);
          if (bytes.size() == partSize) {
            auto signal = kj::mv(ready);
            signal->fulfill();
            resume.acquire();
            if (!ready || !ready->isWaiting()) throw Cancelled{};
          }
        }
      });
      done = true;
    } catch (const Cancelled&) {
      return;
    }
  }
};

// Ordinary compaction and a restore both require the same conditional
// completion, abort and exact-name resolution after an uncertain PUT.
struct Multipart {
  UploadStore& store;
  struct Attempt {
    std::string id;
    bool completionSent = false;
  };
  std::map<std::string, Attempt> outstanding;
  std::optional<std::pair<FileKey, std::string>> transferring;

  // Publication is settled by an exact lookup. Keep the discard alive
  // independently and cancel it before destroying the outstanding ids.
  struct Discards final: private kj::TaskSet::ErrorHandler {
    kj::TaskSet tasks{*this};
    void taskFailed(kj::Exception&& error) override {
      KJ_LOG(WARNING, "multipart discard unconfirmed, leaving it to expiry", error);
    }
  } discards;

  // Expiry and a retry may both be waiting for the same abort. Never
  // hold an iterator across either request or erase a successor's id.
  std::optional<std::string> pending(const std::string& name) const {
    if (auto it = outstanding.find(name); it != outstanding.end()) return it->second.id;
    return std::nullopt;
  }

  bool stoppedBeforeComplete(const std::string& name, const std::string& id) const {
    auto it = outstanding.find(name);
    return it != outstanding.end() && it->second.id == id && !it->second.completionSent;
  }

  void settled(const std::string& name, const std::string& id) {
    if (pending(name) == id) outstanding.erase(name);
  }

  kj::Promise<void> discardPublished(FileKey file, std::string name, std::string id, bool live) {
    if (pending(name) != id) co_return;
    // Publication is settled. Transfer just this ID to the discard task.
    // Expiry can rediscover surviving parts if the answer is lost.
    settled(name, id);
    if (!live) co_return;
    co_await store.abort(file, id);
  }

  kj::Promise<std::optional<uint64_t>> publish(FileKey file, std::shared_ptr<Staged> scratch,
      std::function<bool()> live, std::function<void()> checkWrite, RestoreUploader::Stage stage,
      std::function<kj::Promise<void>()> confirm = {}, std::function<bool()> stopped = {}) {
    auto& output = *scratch;
    // Preserve the upload id across cancellation and failed probes. A new
    // attempt must settle the old one before starting another upload.
    auto name = fileName(file.file);
    const auto maxBytes = output.stream ? output.bound : output.size();
    const auto partSize = std::max<uint64_t>(8 * 1024 * 1024, (maxBytes + 9999) / 10000);
    for (unsigned attempt = 0;; ++attempt) {
      // An expiry sweep can finish while this lookup is in flight. Keep
      // the id we saw before it so an older negative cannot justify retry.
      auto old = pending(name);
      if (auto item = co_await store.probe(file)) {
        requireStorage(item->key == key(file), "unexpected multipart lookup key");
        if (old) discards.tasks.add(discardPublished(file, name, *old, live()));
        co_return item->size;
      }
      if (old) {
        KJ_REQUIRE(live(), "upload lease lost");
        // Both an acknowledged discard and NoSuchUpload require a fresh
        // lookup. A lost abort answer leaves this exact id outstanding.
        co_await store.abort(file, *old);
        auto completed = co_await store.probe(file);
        settled(name, *old);
        if (completed) {
          requireStorage(completed->key == key(file), "unexpected post-discard lookup key");
          co_return completed->size;
        }
      }
      requireStorage(attempt < 2, "multipart publication not confirmed");
      if (confirm) co_await confirm();
      checkWrite();
      // The initial HEAD can span owner close. Settle a prior upload
      // above, but admit no new merge after stop. Once begun, keep the
      // whole publication, including any uncertain completion retries.
      if (!attempt && stopped && stopped()) co_return std::nullopt;
      auto id = co_await store.begin(file);
      outstanding[name] = {id};
      transferring.emplace(file, id);
      KJ_DEFER(transferring.reset());
      std::vector<std::string> tags;
      uint64_t sent = 0;
      auto send = [&](std::string bytes) -> kj::Promise<void> {
        if (confirm) co_await confirm();
        checkWrite();
        sent += bytes.size();
        tags.push_back(co_await store.part(file, id, tags.size() + 1, std::move(bytes)));
      };
      if (output.stream) {
        auto pipe = std::make_shared<ImageStream>();
        auto worker = StagingWorkers::instance().submit([pipe, scratch, partSize] {
          pipe->run(scratch->stream, partSize);
        }).fork();
        KJ_DEFER(pipe->cancel());
        do {
          co_await pipe->next().exclusiveJoin(worker.addBranch());
          if (!pipe->bytes.empty()) co_await send(std::exchange(pipe->bytes, {}));
        } while (!pipe->done);
      } else {
        while (sent < output.size()) {
          auto count = std::min(output.size() - sent, partSize);
          auto bytes = std::make_shared<std::string>();
          co_await stage([scratch, bytes, sent, count] { *bytes = scratch->read(sent, count); });
          co_await send(std::move(*bytes));
        }
      }
      if (confirm) co_await confirm();
      checkWrite();
      try {
        outstanding.at(name).completionSent = true;
        co_await store.complete(file, id, std::move(tags));
      } catch (const kj::Exception& error) {
        if (!isWriteOutcomeUnknown(error) && !isWriteConflict(error)) throw;
        continue;
      }
      settled(name, id);
      co_return sent;
    }
  }
};

}  // namespace

struct RestoreUploader::State {
  Multipart transfer;
  const ltx::Codec& codec;
  const ltx::Checksums& sums;
  bool busy = false;
};

RestoreUploader::RestoreUploader(UploadStore& store, const ltx::Codec& codec, const ltx::Checksums& sums)
    : state(new State{{store}, codec, sums}) {}

RestoreUploader::~RestoreUploader() = default;

kj::Promise<bool> RestoreUploader::settle(FileKey first, std::function<bool()> live) {
  auto& s = *state;
  KJ_REQUIRE(!s.busy, "restore upload still running");
  s.busy = true;
  KJ_DEFER(s.busy = false);
  auto& transfer = s.transfer;
  auto name = fileName(first.file);
  auto id = transfer.pending(name);
  if (!id) co_return false;
  auto item = co_await transfer.store.probe(first);
  if (!item) {
    KJ_REQUIRE(live(), "cannot abort after lease loss");
    co_await transfer.store.abort(first, *id);
    item = co_await transfer.store.probe(first);
  }
  requireStorage(!item || item->key == key(first), "unexpected restore settlement key");
  transfer.settled(name, *id);
  co_return item.has_value();
}

kj::Promise<void> RestoreUploader::publish(FileKey first, ltx::Header h, uint64_t checksum,
    ltx::Pages pages, Access access) {
  auto& s = *state;
  KJ_REQUIRE(!s.busy && !access.tenant.empty() && access.current && access.confirm && access.stage,
      "restore upload unavailable");
  const auto& file = first.file;
  KJ_REQUIRE(!first.database.number && file.kind == File::SNAPSHOT && file.start == 1 &&
      validTerm(file.term) && file.end &&
      h.first == 1 && h.last == file.end && !h.preChecksum && h.timestampMs > 0 &&
      h.pageSize >= 512 && h.pageSize <= 65536 && !(h.pageSize & (h.pageSize - 1)) &&
      h.pageCount < UINT32_MAX && pages, "invalid first snapshot");
  s.busy = true;
  KJ_DEFER(s.busy = false);
  auto check = [&] { KJ_REQUIRE(access.current(), "restore grant lost"); };
  check();
  auto permit = std::make_shared<StagingPermit>(access.tenant,
      access.scratch ? access.scratch : nodeUploadScratch(),
      [](std::function<void()> work) { StagingWorkers::instance().dispose(std::move(work)); });
  requireCapacity(bool(*permit), "no restore staging slot");
  auto output = std::make_shared<Staged>(permit);
  auto format = s.codec.outputFormat();
  h.version = format.version;
  h.flags = format.flags;
  co_await access.stage([h, checksum, pages = std::move(pages), output, &codec = s.codec, &sums = s.sums] {
    output->image(h, [h, checksum, pages, &codec, &sums](const ltx::Chunk& emit) {
      encodeSnapshot(h, checksum, pages, emit, codec, sums);
    });
  });
  check();
  co_await s.transfer.publish(std::move(first), output, access.current, check,
      access.stage, std::move(access.confirm));
  co_await access.stage([output] { output->close(); });
  check();
}

struct Uploader::State {
  Database db;
  Term term;
  UploadPolicy policy;
  UploadStore& store;
  UploadSource& source;
  const ltx::Codec& codec;
  const ReadRules& rules;
  const ltx::Checksums& checksums;

  std::shared_ptr<UploadScratch> space;

  // Names and selection survive local eviction. Keep subsequent publications
  // made while a snapshot's paged listing is in progress.
  struct Entry {
    uint64_t size = 0, modified = 0, date = 0;
    bool removed = false;
  };
  using Directory = std::map<std::string, Entry, std::less<>>;
  Directory files;
  ReadPlan plan{};
  Multipart transfer{store};
  // One conditional PUT at a time. Retain at most singleRequestBytes
  // until its exact name is confirmed or a snapshot covers the range.
  struct SmallPut {
    FileKey file;
    std::string bytes;
  };
  std::optional<SmallPut> pendingSmall;
  // While DELETE is outstanding either directory may be visible. Keep
  // the survivor bound through a lost answer until we install a fresh plan.
  size_t postDeleteRecords = 0;
  static size_t records(const ReadPlan& p) { return p.logs.size() + p.excluded.size(); }
  bool canAppend(size_t limit = UPLOAD_PRESSURE_RECORDS) const {
    return records(plan) < limit && postDeleteRecords < limit;
  }
  // One warning for an inherited backlog, then at the next powers of two.
  static constexpr uint64_t FIRST_WARNING = 513;
  uint64_t smallLogs = 0, nextWarning = FIRST_WARNING;
  struct Decision {
    const char* action;
    const char* reason;
  } last = {"open", "inherited"};
  // A verified replay can select a different chain at the same tip.
  // Only suppress the rejected target while its selection is unchanged.
  std::optional<File> rejectedMerge;
  void install(ReadPlan selected) {
    if (rejectedMerge && (selected.snapshot != plan.snapshot || selected.logs != plan.logs))
      rejectedMerge.reset();
    plan = std::move(selected);
    // Only the selected suffix after the last merge is part of the
    // backlog. Keep node state reads constant time per open database.
    const auto& logs = plan.logs;
    smallLogs = std::find_if(logs.rbegin(), logs.rend(), [](const File& file) {
      return file.kind != File::SMALL_LOG;
    }) - logs.rbegin();
    if (smallLogs < FIRST_WARNING) nextWarning = FIRST_WARNING;
  }
  UploadAction firstAction(const UploadState& st, bool compactOnly) const {
    // At capacity, shrink the published prefix before admitting more logs.
    return !compactOnly && canAppend() ? nextUpload(policy, st) : nextCompaction(policy, st, compactOnly, mergeFirst);
  }
  uint64_t lastUpload = source.monotonicMs(), retryImageAt = 0, retryMergeAt = 0;
  bool retryOpening = false;
  // A reader lost during every copy must still leave a turn for a merge.
  // Save one turn per database and consume it once, across owner lifetimes.
  bool mergeFirst = false;
  bool failedCopy(bool remember) {
    static std::mutex lock;
    static std::array<std::string, 256> recent;
    static unsigned cursor = 0;
    auto name = databasePrefix(db);
    std::lock_guard guard(lock);
    auto it = std::find(recent.begin(), recent.end(), name);
    if (it != recent.end()) {
      if (!remember) it->clear();
      return true;
    }
    if (remember) recent[cursor++ % recent.size()] = std::move(name);
    return false;
  }
  // Bound both the selected input and page expansion. Four concurrent
  // timer merges can hold at most 128 MiB of decoded page payload.
  static constexpr uint64_t MAX_MERGE_PAGES_BYTES = 32ull << 20;
  // Allow a final small log to cross the default 32 MiB byte trigger.
  static constexpr uint64_t MAX_MERGE_INPUT = 64ull << 20;
  uint64_t mergeAfter = 0;
  // The warning history is also a bounded hint across reopens. Only a
  // matching immutable key can skip a read. Never change the replay plan.
  bool skipOversized(const File& file, const char* limit) {
    static std::mutex lock;
    static std::array<std::pair<std::string, uint64_t>, 256> recent;
    static unsigned cursor = 0;
    auto entry = std::pair{key(FileKey{db, file}), files.at(fileName(file)).size};
    {
      std::lock_guard guard(lock);
      bool known = std::find(recent.begin(), recent.end(), entry) != recent.end();
      if (!known && !limit) return false;
      mergeAfter = file.end;
      if (known) return true;
      recent[cursor++ % recent.size()] = entry;
    }
    KJ_LOG(WARNING, "skipping oversized merge input", entry.first.c_str(), file.start, file.end, limit);
    return true;
  }
  bool compacting = false, uploading = false, paused = false, deleted = false;

  bool openingSweep = false;
  // A late partner file can change the count at the same position and size.
  struct DeferredImage { uint64_t through, logBytes, smallLogs; };
  std::optional<DeferredImage> deferred;

  // Only the pruning module knows which proofs passed the final probes,
  // age and lease checks. Observe the actual deletes rather than predicting
  // them from the replay plan or issuing a second directory listing.
  struct PruningStore final: UploadStore {
    State& owner;
    UploadStore& inner;
    explicit PruningStore(State& owner): owner(owner), inner(owner.store) {}
    // A rejected preview also yields the next tick to compaction. Never
    // reserve survivor capacity or install a hypothetical replay plan.
    void previewRemoval(const File& file) override {
      owner.beforeRemoval(file, false);
    }
    kj::Promise<void> remove(FileKey file) override {
      auto proposed = owner.beforeRemoval(file.file, true);
      // An interrupted DELETE might already have removed the object.
      // Leave a fresh scan pending even if this coroutine is cancelled.
      auto prior = owner.openingSweep;
      owner.openingSweep = true;
      owner.checkWrite();
      co_await inner.remove(file);
      owner.openingSweep = prior;
      auto it = owner.files.find(fileName(file.file));
      if (it == owner.files.end()) co_return;
      it->second.removed = true;
      owner.replan = true;
      if (proposed && proposed->through == owner.plan.through) owner.install(std::move(*proposed));
      if (file.file.kind == File::SMALL_LOG) owner.source.evictLog(file);
    }
    kj::Promise<ObjectListingPage> list(Database db, std::string token) override {
      return inner.list(db, std::move(token));
    }
    kj::Promise<std::optional<ListedObject>> probe(FileKey file) override { return inner.probe(file); }
    kj::Promise<std::optional<ListedObject>> replacement(FileKey file) override { return inner.replacement(file); }
    kj::Promise<std::string> range(FileKey file, uint64_t offset, uint64_t size, std::string tag) override {
      return inner.range(file, offset, size, std::move(tag));
    }
    kj::Promise<CreateResult> createSmallLog(FileKey file, std::string bytes) override {
      return inner.createSmallLog(file, std::move(bytes));
    }
    kj::Promise<std::string> begin(FileKey file) override { return inner.begin(file); }
    kj::Promise<std::string> part(FileKey file, std::string id, uint32_t part, std::string bytes) override {
      return inner.part(file, std::move(id), part, std::move(bytes));
    }
    kj::Promise<void> complete(FileKey file, std::string id, std::vector<std::string> tags) override {
      return inner.complete(file, std::move(id), std::move(tags));
    }
    kj::Promise<bool> abort(FileKey file, std::string id) override { return inner.abort(file, std::move(id)); }
    kj::Promise<MultipartCandidates> multipart(Database db, std::string key, std::string id) override {
      return inner.multipart(db, std::move(key), std::move(id));
    }
    kj::Promise<CreateResult> markFacetIntent(FacetIntentKey k) override { return inner.markFacetIntent(k); }
    kj::Promise<bool> facetIntentPresent(FacetIntentKey k) override { return inner.facetIntentPresent(k); }
    kj::Promise<void> removeFacetIntent(FacetIntentKey k) override { return inner.removeFacetIntent(k); }
    kj::Promise<CreateResult> markFacetDeleted(FacetKey k) override { return inner.markFacetDeleted(k); }
    kj::Promise<bool> facetDeleted(FacetKey k) override { return inner.facetDeleted(k); }
    kj::Promise<void> removeFacetObject(Database db, std::string k) override {
      return inner.removeFacetObject(db, std::move(k));
    }
  } pruning{*this};
  bool replan = false;

  PruningContext context(PruningProgress* progress = nullptr) {
    return {db, term, policy.retentionMs, pruning, source, rules, paused, deleted, progress};
  }

  enum class Selection { PUBLICATION, LISTING, PRUNED };

  void afterPruning() {
    if (!replan) return;
    auto kept = files;
    std::erase_if(kept, [](const auto& entry) { return entry.second.removed; });
    requireStorage(!select(kept, Selection::PRUNED), "pruning left a gap");
    files = std::move(kept);
    replan = false;
  }

  void checkLease() const {
    KJ_REQUIRE(source.leaseValid(term), "upload lease lost");
  }

  void checkWrite() const {
    KJ_REQUIRE(!paused && !deleted, "facet is closed for deletion");
    KJ_REQUIRE(source.cutAnswered(db, term), "opening cut not confirmed");
    checkLease();
  }

  void index(Directory& directory, const ListedObject& item) const {
    auto prefix = databasePrefix(db);
    if (!item.key.starts_with(prefix)) return;
    auto relative = item.key.substr(prefix.size());
    auto file = parseFileName(relative);
    if (!file || (plan.snapshot && file->end <= plan.snapshot->end && *file != *plan.snapshot)) return;
    directory[relative] = {item.size, item.lastModifiedUnixMs, item.pageDateUnixMs};
  }

  std::variant<ReadPlan, ReadFailure> replay(const Directory& directory, std::string_view omit = {}) {
    auto planner = rules.newPlanner();
    enum class Pass { BOUNDARIES, LOGS, ALL };
    auto feed = [&](Pass pass) {
      std::vector<std::string_view> page;
      for (const auto& [name, entry] : directory) {
        if (entry.removed || name == omit) continue;
        if (pass != Pass::ALL) {
          auto kind = parseFileName(name)->kind;
          if ((kind == File::SMALL_LOG || kind == File::MERGED_LOG) != (pass == Pass::LOGS)) continue;
        }
        page.push_back(name);
        if (page.size() == 1000) {
          planner->add(page);
          page.clear();
        }
      }
      if (!page.empty()) planner->add(page);
    };
    feed(Pass::BOUNDARIES);
    planner->beginLogs();
    feed(Pass::LOGS);
    while (planner->repeat()) feed(Pass::ALL);
    auto result = planner->finish();
    if (auto failure = std::get_if<ReadFailure>(&result)) {
      // A rejected hypothetical removal leaves the installed plan
      // usable. Let the next merge shrink it before sweeping again.
      if (!omit.empty() && failure->reason == ReadFailure::LIMIT) openingSweep = false;
      requireCapacity(failure->reason != ReadFailure::LIMIT, "upload plan exceeds record limit");
      KJ_REQUIRE(failure->reason == ReadFailure::GAP, "invalid upload directory");
    }
    return result;
  }

  // A wide partner log can hide several shorter merges. Reserve the
  // expanded output before issuing DELETE. If neither names nor positions
  // leave a spare slot for a concurrent PUT, plan the survivors exactly.
  std::optional<ReadPlan> beforeRemoval(const File& file, bool reserve) {
    if (file.kind != File::SMALL_LOG) return {};
    auto it = std::lower_bound(plan.logs.begin(), plan.logs.end(), file.end,
        [](const File& log, uint64_t end) { return log.end < end; });
    if (it == plan.logs.end() || *it != file) return {};
    if (files.size() <= MAX_PLANNING_RECORDS) {
      if (reserve) postDeleteRecords = files.size() - 1;
      return {};
    }
    auto base = plan.snapshot ? plan.snapshot->end : 0;
    if (plan.through - base < MAX_PLANNING_RECORDS - plan.excluded.size()) {
      if (reserve) postDeleteRecords = plan.through - base + plan.excluded.size();
      return {};
    }
    auto result = replay(files, fileName(file));
    auto surviving = std::get_if<ReadPlan>(&result);
    requireStorage(surviving && surviving->through == plan.through, "pruning would leave a gap");
    // A PUT already admitted may still be invisible to the listing.
    if (pendingSmall && records(*surviving) == MAX_PLANNING_RECORDS) {
      openingSweep = false;
      requireCapacity(false, "pending upload needs the last replay record");
    }
    if (reserve) postDeleteRecords = records(*surviving);
    return std::move(*surviving);
  }

  // Return the stop position if the directory cannot replace the installed plan.
  std::optional<uint64_t> select(const Directory& directory, Selection reason = Selection::PUBLICATION) {
    auto selected = replay(directory);
    if (auto gap = std::get_if<ReadFailure>(&selected)) return gap->through;
    auto& next = std::get<ReadPlan>(selected);
    if (reason == Selection::LISTING && next.through < plan.through) return next.through;
    if (reason == Selection::PRUNED)
      requireStorage(next.through == plan.through, "pruning changed the replay endpoint");
    if (reason == Selection::LISTING && next.through > plan.through) {
      // A completed listing can be the first answer for a lost PUT.
      // Report exact files in order before retiring any pending bytes.
      auto through = plan.through;
      auto confirm = [&](const File& file) {
        if (file.end <= through) return;
        requireStorage(file.term == term && file.start <= through + 1, "unexpected publication suffix");
        checkWrite();
        // The listing may win the race with this exact PUT's reply.
        // A different covering file only retires the pending bytes.
        if (pendingSmall && pendingSmall->file.file == file) {
          source.cacheLog(pendingSmall->file, std::move(pendingSmall->bytes));
          pendingSmall.reset();
        }
        source.published({db, file});
        through = file.end;
      };
      if (next.snapshot) confirm(*next.snapshot);
      for (auto& log : next.logs) confirm(log);
      if (pendingSmall && pendingSmall->file.file.end <= through) pendingSmall.reset();
    }
    install(std::move(next));
    if (reason != Selection::PUBLICATION) postDeleteRecords = 0;
    return std::nullopt;
  }

  void remember(const FileKey& file, uint64_t size) {
    auto name = fileName(file.file);
    if (file.file.kind == File::SNAPSHOT) {
      std::erase_if(files, [&](const auto& entry) {
        auto old = *parseFileName(entry.first);
        if (old.end > file.file.end) return false;
        if (old.kind == File::SMALL_LOG) source.evictLog({db, old});
        return true;
      });
    }
    if (!plan.snapshot || file.file.end > plan.snapshot->end || file.file.kind == File::SNAPSHOT)
      files[name] = {size};
    KJ_REQUIRE(!select(files), "publication left a gap");
    if (pendingSmall && plan.through >= pendingSmall->file.file.end) pendingSmall.reset();
    source.published(file);
  }

  static void encode(const ltx::Codec& codec, Log& log, const ltx::Chunk& chunk,
      const ltx::Pages& retained = {}) {
    // A file starting at 1 is a full image even under a log name. The
    // ordered map already drops truncated pages and coalesces rewrites.
    if (log.header.first == 1) {
      KJ_REQUIRE(log.header.preChecksum == 0, "invalid first log header");
      log.requireImage();
    }
    auto format = codec.outputFormat();
    log.header.version = format.version;
    log.header.flags = format.flags;
    auto emit = [&](const ltx::Page& sink) {
      if (retained) retained(sink);
      else log.emit(sink);
    };
    auto trailer = codec.write(log.header, log.post, emit, chunk);
    KJ_REQUIRE(trailer.postChecksum == log.post, "encoded log checksum mismatch");
  }

  // Of the setters that one file brings into the bucket, only the last one can
  // still name the time of the alarm (§11).
  static void addHint(std::vector<AlarmHint>& hints, const Commit& commit) {
    const auto& db = commit.database;
    if (auto due = commit.payload.alarmDueUnixMs) {
      KJ_REQUIRE(db.number == 0, "facet cannot set an alarm");
      hints.clear();
      hints.push_back({{db.object.namespaceId, commit.shard}, db.object.objectId, commit.term, commit.number, *due});
    }
  }

  kj::Promise<void> ensureHints(std::vector<AlarmHint> hints) {
    for (auto& hint : hints) {
      // A concurrent publication may have covered and retired this
      // hint while the previous hint's answer was outstanding.
      if (hint.commit <= plan.through) continue;
      checkWrite();
      co_await source.ensureHint(std::move(hint));
    }
  }

  // Only first publication needs the original alarm metadata. An owner
  // replacing history may no longer have its records, and the hint for an
  // earlier position may already have been retired under section 11.
  kj::Promise<void> ensureTailHints(uint64_t end) {
    auto through = plan.through;
    // Registration is required on reopen even for a replacement that
    // needs no original commits. A new tail also needs released records.
    if (db.number) {
      KJ_REQUIRE(source.prefixInBucket(db, term, through), "facet prefix not confirmed");
    }
    if (end <= plan.through) co_return;
    std::vector<AlarmHint> hints;
    source.commits({db, {File::SMALL_LOG, through + 1, end, term}}, [&](const Commit& commit) {
      KJ_REQUIRE(commit.database == db && commit.term == term && commit.number <= end &&
          commit.number == through + 1, "invalid publication tail");
      through = commit.number;
      addHint(hints, commit);
    });
    KJ_REQUIRE(through == end, "incomplete publication tail");
    co_await ensureHints(std::move(hints));
  }

  // A size change at a file boundary needs the same complete image as
  // one inside a batch. The preceding WAL may already have been retired.
  uint32_t precedingSize(uint64_t first) const {
    if (first == 1) return 0;
    auto size = source.chainPageSize(db, first - 1);
    KJ_REQUIRE(size >= 512 && size <= 65536 && (size & (size - 1)) == 0, "invalid predecessor page size");
    return size;
  }

  kj::Promise<void> sendSmall(bool retry) {
    const auto file = pendingSmall->file;
    std::optional<ListedObject> present;
    if (retry) present = co_await store.probe(file);
    if (!pendingSmall || paused || deleted) co_return;
    uint64_t size = pendingSmall->bytes.size();
    if (!present) {
      KJ_REQUIRE(source.prefixInBucket(db, term, file.file.start - 1), "preceding log not confirmed");
      checkWrite();
      CreateResult result;
      try {
        result = co_await store.createSmallLog(file, pendingSmall->bytes);
      } catch (const kj::Exception& error) {
        if (!isWriteOutcomeUnknown(error)) throw;
      }
      if (!result.created) {
        // Neither 409 nor 412 proves which object is present.
        present = co_await store.probe(file);
        requireStorage(present.has_value(), "conditional upload not yet confirmed");
      }
    }
    if (present) {
      requireStorage(present->key == key(file), "unexpected conditional upload name");
      size = present->size;
    }
    // A concurrent snapshot can retire the range before this reply.
    if (!pendingSmall || paused || deleted) co_return;
    checkLease();
    auto bytes = std::move(pendingSmall->bytes);
    pendingSmall.reset();
    if (postDeleteRecords) ++postDeleteRecords;
    source.cacheLog(file, std::move(bytes));
    remember(file, size);
    co_await source.saveCoverage();
  }

  struct Packed {
    Log log;
    std::vector<AlarmHint> hints;
    std::string bytes;

    void add(const FileKey& file, const Commit& commit) {
      bool resized = log.append(file, commit);
      KJ_REQUIRE(!resized || commit.number == file.file.start, "small log partition changed");
      addHint(hints, commit);
    }

    void finish(const FileKey& file, const ltx::Codec& codec, uint64_t limit, ltx::Pages pages) {
      KJ_REQUIRE(bool(pages) && log.header.last == file.file.end, "incomplete small log");
      encode(codec, log, [&](std::string_view chunk) {
        requireCapacity(chunk.size() <= limit - bytes.size(), "small log exceeds request limit");
        bytes.append(chunk);
#ifdef MEASURE_UPLOAD_PAGES
        uploadPages.output(bytes.size(), log.header.pageSize);
#endif
      }, pages);
    }
  };

  // Only immutable released records cross the loop boundary. A worker
  // locks one weak reference at a time, so retirement and cancellation
  // never leave the waiting range pinned by the encoder.
  struct Batch {
    uint64_t first, limit;
    UploadSource::Index index;
    SmallLogs logs{first - 1, limit};
    std::vector<uint64_t> ends;
    bool retired = false;
#ifdef MEASURE_UPLOAD_PAGES
    UploadPagePeak usage = uploadPages;
#endif

    void visit(const FileKey& file, UploadSource* local, const std::function<void(const Commit&)>& sink) {
      if (local) return local->commits(file, sink);
      for (auto n = file.file.start;; ++n) {
        auto commit = index.at(n - first).lock();
        if (!commit) {
          retired = true;
          return;
        }
        sink(*commit);
        if (n == file.file.end) break;
      }
    }

    void measure(const FileKey& file, uint32_t width, const ltx::Codec& codec, UploadSource* local) {
      Log check;
      check.header.pageSize = width;
      visit(file, local, [&](const Commit& commit) {
        check.append(file, commit, true);
#ifdef MEASURE_UPLOAD_PAGES
        usage.borrow(commit, check.pages);
#endif
        logs.measure(commit);
      });
      if (retired) return;
      KJ_REQUIRE(check.header.last == file.file.end, "missing last commit");
      ends = logs.partition(codec);
    }

    void pack(const FileKey& file, Packed& result, const ltx::Codec& codec, UploadSource* local) {
#ifdef MEASURE_UPLOAD_PAGES
      uploadPages = usage;
#endif
      SmallLogs::Request request(logs, file.file);
      visit(file, local, [&](const Commit& commit) {
        result.add(file, commit);
        request.add(commit);
      });
      if (retired) return;
      result.finish(file, codec, limit, request.pages());
#ifdef MEASURE_UPLOAD_PAGES
      usage = uploadPages;
#endif
    }
  };

  kj::Promise<void> startSmall(FileKey file, const RetainedPack* retained, bool periodic) {
    key(file);  // Validate the identity and range before consuming any input.
    checkWrite();
    KJ_REQUIRE(!uploading && file.file.start - 1 <= plan.through, "out of order upload");
    uploading = true;
    KJ_DEFER(uploading = false);
    auto started = source.monotonicMs();
    auto before = plan.through;
    co_await small(std::move(file), retained, periodic);
    if (plan.through > before) lastUpload = started;
  }

  kj::Promise<void> small(FileKey file, const RetainedPack* retained, bool periodic) {
    if (pendingSmall && plan.through >= pendingSmall->file.file.end) pendingSmall.reset();
    if (pendingSmall && file.file.end > plan.through) {
      // A later tick may include more commits. Settle the previous PUT
      // without repacking it before selecting the new suffix.
      KJ_REQUIRE(file.file.end >= pendingSmall->file.file.end, "shorter than unresolved small log");
      co_await sendSmall(true);
      if (paused || deleted) co_return;
    }
    // The owner can discard confirmed commits. A retry of a split range
    // may overlap the prefix, even when all of it has already landed.
    if (file.file.end <= plan.through) co_return;
    file.file.start = std::max(file.file.start, plan.through + 1);
    if (retained) {
      Packed result;
      result.log.header.pageSize = precedingSize(file.file.start);
      auto pages = co_await (*retained)([&](const Commit& commit) { result.add(file, commit); });
      result.finish(file, codec, policy.singleRequestBytes, std::move(pages));
      co_await putSmall(file, std::move(result), periodic);
      co_return;
    }

    auto batch = std::make_shared<Batch>(file.file.start, policy.singleRequestBytes, source.uploadIndex(file));
    auto width = precedingSize(file.file.start);
    if (batch->index.empty()) {
      batch->measure(file, width, codec, &source);
    } else {
      co_await source.packLogs([batch, file, width, &codec = codec] {
        batch->measure(file, width, codec, nullptr);
      });
    }
    if (batch->retired) {
      KJ_REQUIRE(plan.through >= file.file.start, "unconfirmed records retired");
      co_return;
    }
    for (auto end: batch->ends) {
      // A concurrent snapshot can retire part or all of the next request.
      if (paused || deleted || plan.through >= file.file.end) co_return;
      // A split timer upload can reach the pressure threshold mid-batch.
      if (periodic && !canAppend()) co_return;
      if (end <= plan.through) continue;
      checkWrite();
      FileKey part{db, {File::SMALL_LOG, plan.through + 1, end, term}};
      auto result = std::make_shared<Packed>();
      result->log.header.pageSize = precedingSize(part.file.start);
      if (batch->index.empty()) {
        batch->pack(part, *result, codec, &source);
      } else {
        co_await source.packLogs([batch, part, result, &codec = codec] {
          batch->pack(part, *result, codec, nullptr);
        });
        if (part.file.start <= plan.through) {
          if (batch->retired) co_return;
          if (end <= plan.through) continue;
        }
        KJ_REQUIRE(!batch->retired, "unconfirmed records retired");
      }
#ifdef MEASURE_UPLOAD_PAGES
      uploadPages = batch->usage;
#endif
      co_await putSmall(part, std::move(*result), periodic);
    }
  }

  kj::Promise<void> putSmall(FileKey file, Packed result, bool periodic) {
    if (paused || deleted || file.file.end <= plan.through) co_return;
    KJ_REQUIRE(file.file.start == 1 || result.log.header.preChecksum == source.chainChecksum(db, file.file.start - 1),
        "bad small log pre-checksum");
    KJ_REQUIRE(source.prefixInBucket(db, term, file.file.start - 1), "preceding log not confirmed");
    co_await ensureHints(std::move(result.hints));
    if (file.file.end <= plan.through) co_return;
    checkWrite();
    // A DELETE can have reserved the last slot during a hint or an
    // earlier part of this split upload. Check each new PUT at admission.
    if (periodic && !canAppend()) co_return;
    requireCapacity(canAppend(MAX_PLANNING_RECORDS), "small upload exceeds replay record limit");
    pendingSmall.emplace(std::move(file), std::move(result.bytes));
    co_await sendSmall(false);
  }

  // Workers never borrow a coroutine frame. The decoder, accumulator
  // and file live through the last outstanding call after cancellation.
  struct Merge {
    struct WindowFull {};
    uint64_t remaining = UINT64_MAX;
    bool full = false;
    Log log;
    ltx::Metadata meta;
    uint32_t size = 0, lastPage = 0;
    void decode(const ltx::Codec& codec, uint64_t length, const ltx::ReadRange& read) try {
      size = lastPage = 0;
      // Keep the current file separate until its last page and trailer
      // fit. Even a resize or an overwrite cannot change the prefix on
      // overflow. Both maps share the same decoded byte budget.
      decltype(log.pages) pending;
      meta = codec.read(length, read, [&](uint32_t page, std::string_view bytes) {
        if (!size) {
          KJ_REQUIRE(bytes.size() >= 512 && bytes.size() <= 65536, "invalid merge page size");
          size = bytes.size();
        }
        KJ_REQUIRE(page > lastPage && bytes.size() == size && page != 1 + 0x40000000u / size,
            "invalid merge page");
        if (bytes.size() > remaining) throw WindowFull{};
        remaining -= bytes.size();
        lastPage = page;
        pending.emplace(page, bytes);
      });
      if (log.header.pageSize && meta.header.pageSize != log.header.pageSize) log.pages.clear();
      for (const auto& entry: pending) log.pages.erase(entry.first);
      log.pages.merge(pending);
    } catch (const WindowFull&) {
      full = true;
    }
  };

  kj::Promise<void> input(FileKey file, std::shared_ptr<Merge> state, std::shared_ptr<StagingPermit> permit) {
    if (auto bytes = source.localLog(file)) {
      state->decode(codec, bytes->size(), [&](uint64_t offset, uint64_t count) {
        return bytes->substr(offset, count);
      });
      co_return;
    }
    auto item = co_await store.probe(file);
    requireStorage(item.has_value() && item->size > 0 && ObjectStore::strongETag(item->etag),
        "missing or unpinnable merge input");
    auto staged = std::make_shared<Staged>(permit);
    while (staged->size() < item->size) {
      const auto count = std::min<uint64_t>(item->size - staged->size(), 1024 * 1024);
      auto chunk = co_await store.range(file, staged->size(), count, item->etag);
      requireStorage(chunk.size() == count, "short merge input range");
      co_await source.stage([staged, chunk = std::move(chunk)] { staged->append(chunk); });
    }
    co_await source.stage([state, staged, &codec = codec] {
      staged->flush();
      KJ_DEFER(staged->close());
      state->decode(codec, staged->size(), [&](uint64_t offset, uint64_t count) {
        return staged->read(offset, count);
      });
    });
  }

  // An absent end skips an oversized first file. Zero ends the turn
  // without publishing. A positive end covers only verified inputs.
  kj::Promise<std::optional<uint64_t>> merge(File target, const std::vector<File>& inputs,
      std::shared_ptr<Staged> output, std::shared_ptr<StagingPermit> permit, bool scheduled, bool opening) {
    auto state = std::make_shared<Merge>();
    if (scheduled) state->remaining = MAX_MERGE_PAGES_BYTES;
    auto& log = state->log;
    log.header.pageSize = precedingSize(target.start);
    auto through = target.start - 1;
    const auto started = source.monotonicMs();
    for (const auto& file : inputs) {
      if (scheduled && source.maintenanceStopped) co_return 0;
      // Finish the verified prefix before the next use replaces this owner.
      if (opening && log.header.first && source.monotonicMs() - started >= 5000) {
        if (through == inputs.front().end) {
          last.reason = "opening-time-limit";
          co_return 0;
        }
        target.end = through;
        break;
      }
      KJ_REQUIRE((file.kind == File::SMALL_LOG || file.kind == File::MERGED_LOG) &&
          file.term <= term && file.end > through && file.end <= target.end &&
          file.start <= through + 1 && (scheduled || log.header.first || file.start == target.start),
          "invalid merge span");
      co_await input({db, file}, state, permit);
      if (scheduled && source.maintenanceStopped) co_return 0;
      if (state->full) {
        last.reason = "decoded-page-limit";
        if (!log.header.first) {
          skipOversized(file, "decoded pages");
          co_return std::nullopt;
        }
        // The crossing file is still eligible for the next window.
        // Copying a single file would not shorten the selected chain.
        if (through == inputs.front().end) {
          mergeAfter = through;
          co_return 0;
        }
        target.end = through;
        break;
      }
      const auto& meta = state->meta;
      auto size = state->size, lastPage = state->lastPage;
      const auto& h = meta.header;
      KJ_REQUIRE(h.first == file.start && h.last == file.end && h.pageSize >= 512 &&
          h.pageSize <= 65536 && (h.pageSize & (h.pageSize - 1)) == 0 &&
          (!size || size == h.pageSize) && lastPage <= h.pageCount, "merge header mismatch");
      bool resized = log.header.pageSize && h.pageSize != log.header.pageSize;
      if (file.start == through + 1) {
        KJ_REQUIRE(h.preChecksum == source.chainChecksum(db, through), "bad merge pre-checksum");
      }
      KJ_REQUIRE(meta.trailer.postChecksum == source.chainChecksum(db, file.end), "bad merge post-checksum");
      if (!log.header.first) {
        log.header = h;
        // Replay can enter a log in the middle. Its original header
        // describes the whole file, but we publish only the suffix.
        if (file.start < target.start) {
          log.header.first = target.start;
          log.header.preChecksum = source.chainChecksum(db, through);
        }
      }
      log.header.pageSize = h.pageSize;
      log.header.last = h.last;
      log.header.timestampMs = h.timestampMs;
      log.truncate(h.pageCount);
      if (resized || file.start == 1) log.requireImage();
      log.post = meta.trailer.postChecksum;
      through = file.end;
    }
    KJ_REQUIRE(through == target.end, "incomplete merge");
    co_await source.stage([state, output, &codec = codec] {
      encode(codec, state->log, [&](std::string_view bytes) { output->append(bytes); });
      output->flush();
    });
    co_return through;
  }

  enum class SnapshotEnd { EXACT, AT_LEAST };
  enum class Compaction { PUBLISHED, DEFERRED, NO_PIN, SKIPPED };
  kj::Promise<Compaction> compact(FileKey, std::vector<File>, SnapshotEnd, bool compactOnly = false);

  // Keep every snapshot boundary. Merges are relevant only to the small
  // logs on this page. Split before any DELETE if the range is too wide
  // or its proofs could exceed the planner's contributor limit.
  kj::Promise<void> prunePage(std::span<const Capture::Item> page, Capture& covers,
      const CoverageState& boundaries, PruningProgress* progress) {
    auto replay = [&](CoverageState& carry, std::span<const ListedFile> victims) -> kj::Promise<bool> {
      try {
        carry.retentionMs = policy.retentionMs;
        auto& selected = carry.replacements;
        selected = ReplacementFiles::forPage(victims);
        do {
          covers.rewind();
          while (co_await covers.read()) for (const auto& cover: covers.batch) {
            // Only restore needs merges crossing another merge's or a
            // snapshot's endpoint. Still pass any superseding term through.
            if (cover.ref.file.kind == File::MERGED_LOG && !selected.needsLogRanges() &&
                cover.ref.file.term <= term) continue;
            selected.push_back(cover.ref);
          }
        } while (carry.repeat(victims, term));
        if (!progress) co_return true;

        // A repeated pass can change the selected identity without
        // changing the count. Bind versions only after selection finishes.
        auto identity = [](const File& file) {
          return std::tuple{file.kind, file.term, file.start, file.end};
        };
        std::set<decltype(identity(File{}))> wanted;
        decltype(progress->versions) versions;
        for (const auto& ref : selected) {
          auto it = progress->versions.find(key(FileKey{db, ref.file}));
          if (it != progress->versions.end()) versions.insert(*it);
          else wanted.insert(identity(ref.file));
        }
        // The selected terms are now bounded. Revisit every snapshot,
        // including those dropped when choosing the physical witnesses.
        progress->startPage(selected);
        covers.rewind();
        while (co_await covers.read()) for (const auto& cover: covers.batch) {
          progress->noteBoundary(cover.ref.file);
          if (wanted.empty() || !wanted.erase(identity(cover.ref.file))) continue;
          auto item = cover.object(db);
          if (item.lastModifiedUnixMs && (!policy.retentionMs || item.pageDateUnixMs) && !item.etag.empty())
            versions.emplace(item.key, std::move(item));
        }
        progress->finishPage();
        requireStorage(wanted.empty(), "replacement missing from captured listing");
        progress->versions = std::move(versions);
        co_return true;
      } catch (const std::length_error&) {
        co_return false;
      }
    };
    while (!page.empty()) {
      checkWrite();
      auto count = page.size();
      CoverageState carry;
      bool wide = false;
      for (;;) {
        carry = boundaries;
        std::vector<ListedFile> victims;
        for (const auto& item : page.first(count)) victims.push_back(item.ref);
        if (!co_await replay(carry, victims)) {
          if (count > 1) {
            count /= 2;
            continue;
          }
          const auto& file = victims.front().file;
          requireCapacity(file.kind == File::SMALL_LOG && file.start < file.end,
              "upload evidence exceeds single-position capacity");
          carry = {};
          wide = true;
          break;
        }
        bool fits = true;
        size_t budget = MAX_PLANNING_RECORDS;
        for (const auto& ref : victims) {
          const auto& file = ref.file;
          // Each distinct witness wins at least one position.
          auto cost = file.kind == File::SMALL_LOG
              ? std::min<uint64_t>(carry.replacements.size(), file.end - file.start + 1) : 1;
          if (cost > budget) {
            fits = false;
            break;
          }
          budget -= cost;
        }
        if (fits) break;
        count /= 2;
      }
      if (wide) {
        co_await pruneWideLog(context(progress), page.front().ref, boundaries, replay);
      } else if (progress) {
        std::vector<ListedObject> objects;
        for (const auto& victim : page.first(count)) objects.push_back(victim.object(db));
        co_await pruneUploads(context(progress), std::move(objects), carry);
      }
      page = page.subspan(count);
    }
  }

  // A null progress requests a capacity check only. If even one file
  // cannot fit, fail the whole scan before submitting the first DELETE.
  kj::Promise<void> visitPages(Capture& captured, Capture& covers, const CoverageState& boundaries,
      PruningProgress* progress) {
    captured.rewind();
    std::vector<Capture::Item> victims;
    while (co_await captured.read()) for (auto& item: captured.batch) {
      // Skip only as a victim. Its bytes still exist and the full capture
      // must still feed replay selection and proofs for other files.
      if (source.cleanup.reportedFile(item.ref.file)) continue;
      victims.push_back(std::move(item));
      if (victims.size() == 1000) {
        co_await prunePage(victims, covers, boundaries, progress);
        victims.clear();
      }
    }
    if (!victims.empty()) co_await prunePage(victims, covers, boundaries, progress);
  }

  // Capture once per attempt. Resolve cuts and snapshots first, replay
  // log names next, then prune victims from precisely that same listing.
  kj::Promise<void> sweep(std::shared_ptr<StagingPermit> permit) {
    openingSweep = true;
    const bool prune = source.cleanup.enabled();
    auto prefix = databasePrefix(db);
    // Either planner can find the gap. Compare only the last commit reached,
    // never the later file that exposed it. A moved gap leaves the sweep
    // pending for the next tick instead of starting a third walk here.
    std::optional<uint64_t> previousGap;
    auto retry = [&](uint64_t through, const char* message) {
      requireStorage(previousGap != through, message);
      if (previousGap) return false;
      previousGap = through;
      return true;
    };
    for (;;) {
      auto planner = rules.newPlanner();
      CoverageState boundaries;
      PruningProgress progress;
      const auto initial = plan.through;
      Directory directory;
      Capture captured(source, permit), covers(source, permit);
      ListingProgress listing;
      std::string token;
      do {
        checkWrite();
        auto page = co_await store.list(db, token);
        if (paused || deleted) co_return;
        listing.advance(page.nextToken);
        std::vector<std::string_view> names;
        for (const auto& item : page.objects) {
          requireStorage(item.key.starts_with(prefix), "unexpected database prefix");
          auto relative = std::string_view(item.key).substr(prefix.size());
          auto file = parseFileName(relative);
          if (!file) continue;
          captured.append(*file, item);
          if (captured.full()) co_await captured.flush();
          if (file->kind == File::CUT || file->kind == File::SNAPSHOT) names.push_back(relative);
          if (file->kind == File::CUT && file->term <= term && source.cutAnswered(db, file->term))
            progress.ownerCut = item;
          if (prune && (file->kind == File::SNAPSHOT || file->kind == File::MERGED_LOG)) covers.append(*file, item);
          if (covers.full()) co_await covers.flush();
        }
        planner->add(names);
        token = std::move(page.nextToken);
      } while (!token.empty());
      co_await captured.flush();
      co_await covers.flush();
      planner->beginLogs();
      auto feed = [&](bool logsOnly) -> kj::Promise<void> {
        captured.rewind();
        while (co_await captured.read()) for (const auto& item: captured.batch) {
          if (logsOnly && (item.ref.file.kind == File::CUT || item.ref.file.kind == File::SNAPSHOT)) continue;
          auto name = fileName(item.ref.file);
          std::string_view relative = name;
          planner->add({&relative, 1});
        }
      };
      co_await feed(true);
      while (planner->repeat()) co_await feed(false);
      auto result = planner->finish();
      if (auto failure = std::get_if<ReadFailure>(&result)) {
        requireCapacity(failure->reason != ReadFailure::LIMIT, "upload plan exceeds record limit");
        requireStorage(failure->reason == ReadFailure::GAP, "invalid upload directory");
        if (!retry(failure->through, "invalid upload directory")) co_return;
        continue;
      }
      auto& observed = std::get<ReadPlan>(result);
      boundaries.cutChain = std::move(observed.cutChain);
      // Keep the exact listed version for the entire pass. The pruning
      // gate compares it with HEAD before removing each off-chain cut.
      if (progress.ownerCut && !boundaries.cutChain.empty() &&
          progress.ownerCut->key == key(FileKey{db, boundaries.cutChain.front()})) {
        boundaries.ownCut = ListedFile{boundaries.cutChain.front(),
            progress.ownerCut->lastModifiedUnixMs, progress.ownerCut->pageDateUnixMs};
      } else {
        progress.ownerCut.reset();
      }
      covers.rewind();
      while (co_await covers.read()) for (const auto& item: covers.batch) {
        if (item.ref.file == observed.snapshot) boundaries.snapshot = item.ref;
      }
      // Rebuild from the completed listing. An earlier DELETE can have
      // landed without an answer, and a late snapshot can now supply
      // part of the prefix. Neither the old inputs nor just the newly
      // selected logs suffice to plan the survivors of the next DELETE.
      auto base = observed.snapshot ? observed.snapshot->end : 0;
      bool wide = observed.through - base > MAX_PLANNING_RECORDS - observed.excluded.size();
      captured.rewind();
      while (co_await captured.read()) for (const auto& item: captured.batch) {
        const auto& file = item.ref.file;
        if (!wide && file.end <= base && file != observed.snapshot) continue;
        directory.emplace(fileName(file), Entry{item.size, item.ref.lastModifiedUnixMs, item.ref.pageDateUnixMs});
      }
      // Keep locally answered publications behind the listing cursor.
      if (plan.through > initial) {
        for (const auto& entry : files)
          if (parseFileName(entry.first)->end > initial) directory.insert(entry);
      }
      if (auto gap = select(directory, Selection::LISTING)) {
        if (!retry(*gap, "gap after fresh upload listing")) co_return;
        continue;
      }
      for (const auto& [name, entry] : files) {
        if (directory.contains(name)) continue;
        auto old = *parseFileName(name);
        if (old.kind == File::SMALL_LOG && !entry.removed) source.evictLog({db, old});
      }
      files = std::move(directory);
      replan = false;
      co_await source.saveCoverage();
      // A late partner PUT still needs the refreshed plan above even
      // when this stream has no cleanup to run.
      if (prune) {
        // Larger directories must admit every narrowed query before any page is applied.
        if (covers.size() > MAX_PLANNING_RECORDS)
          co_await visitPages(captured, covers, boundaries, nullptr);
        co_await visitPages(captured, covers, boundaries, &progress);
      }
      co_await captured.close();
      co_await covers.close();
      afterPruning();
      openingSweep = false;
      co_return;
    }
  }

  kj::Promise<void> sweepOpening() {
    last = {"sweep", "in-progress"};
    auto permit = std::make_shared<StagingPermit>(source.stagingTenant(), space, source.disposeScratch());
    if (!*permit) {
      last.reason = "staging-slot-denied";
      openingSweep = true;
      co_return;
    }
    compacting = true;
    KJ_DEFER(compacting = false);
    co_await sweep(permit);
    last.reason = openingSweep ? "moving-gap" : "completed";
  }

  kj::Promise<bool> snapshot(File& target, std::shared_ptr<Staged> output,
      SnapshotEnd mode, const UploadSource::Snapshot& pinned) {
    kj::Promise<void> staged = kj::READY_NOW;
    bool read = false;
    bool due = true;
    pinned([&](ltx::Header h, const ltx::Pages& pages) {
      KJ_REQUIRE(!read && h.first == 1 && h.preChecksum == 0 && h.last >= target.end &&
          (mode == SnapshotEnd::AT_LEAST || h.last == target.end) && h.pageSize >= 512 &&
          h.pageSize <= 65536 && (h.pageSize & (h.pageSize - 1)) == 0, "wrong snapshot transaction");
      read = true;
      if (mode == SnapshotEnd::AT_LEAST) {
        const uint64_t bytes = uint64_t{h.pageCount} * h.pageSize;
        auto eligible = measure(bytes, h.last, 0, h.last);
        if (!snapshotDue(policy, eligible)) {
          deferred = DeferredImage{h.last, eligible.selectedLogBytes, eligible.selectedSmallLogs};
          due = false;
          return;
        }
        deferred.reset();
      }
      // tick() may have awaited a log while the kernel committed more
      // writes. Freeze the key, checksum and hint boundary together here.
      target.end = h.last;
      auto format = codec.outputFormat();
      h.version = format.version;
      h.flags = format.flags;
      const auto expected = source.chainChecksum(db, h.last);
      // Resolve ownership, history and the key on the event loop. Only
      // immutable pages, the process codecs and scratch cross threads.
      staged = source.stage([h, expected, pages, output, &codec = codec, &checksums = checksums] {
        output->image(h, [h, expected, pages, &codec, &checksums](const ltx::Chunk& emit) {
          encodeSnapshot(h, expected, pages, emit, codec, checksums);
        });
      });
    });
    KJ_REQUIRE(read, "snapshot transaction missing");
    co_await staged;
    co_return due;
  }

  UploadState measure(uint64_t databaseBytes, uint64_t committed, uint64_t written,
      std::optional<uint64_t> pinned = {}) const {
    auto now = source.monotonicMs();
    UploadState st{};
    st.databaseBytes = databaseBytes;
    st.sinceUploadMs = now - std::min(now, lastUpload);
    st.idleMs = now - std::min(now, written);
    st.dirty = committed > plan.through;
    st.mergeOrSnapshotActive = compacting;
    if (!pinned) st.compactionAllowed = source.compactionAllowed();
    auto add = [](uint64_t& total, uint64_t value) { total += std::min(UINT64_MAX - total, value); };
    // A crossing input belongs to a later snapshot. Merge thresholds
    // still count the full file, including a partially replayed suffix.
    for (auto& file : plan.logs) {
      auto size = files.at(fileName(file)).size;
      if (!pinned || file.end <= *pinned) {
        add(st.selectedLogBytes, size);
        // Until the first snapshot merged logs count too: a large
        // database does not merge them with each other (below).
        if (file.kind == File::SMALL_LOG || !plan.snapshot) ++st.selectedSmallLogs;
      }
      // A small database may merge its merged logs again. Without a
      // snapshot, large databases only merge the trailing small logs:
      // never rewrite their level-one image on the next threshold.
      if (file.end <= mergeAfter ||
          (!plan.snapshot && databaseBytes >= (4ull << 20) && file.kind != File::SMALL_LOG)) {
        st.smallCount = st.mergedCount = 0;
        st.smallBytes = st.mergedBytes = 0;
      } else if (file.kind == File::SMALL_LOG) {
        ++st.smallCount;
        add(st.smallBytes, size);
      } else {
        ++st.mergedCount;
        add(st.mergedBytes, size);
      }
    }
    if (now < retryMergeAt) {
      st.smallCount = st.mergedCount = 0;
      st.smallBytes = st.mergedBytes = 0;
    }
    if (!pinned && (now < retryImageAt || (deferred &&
        std::max(committed, plan.through) <= deferred->through &&
        st.selectedLogBytes == deferred->logBytes && st.selectedSmallLogs == deferred->smallLogs))) {
      st.selectedLogBytes = st.selectedSmallLogs = 0;
    }
    return st;
  }
};

std::unique_ptr<UploadStore> makeUploadStore(ObjectStore& store, std::string formatBody) {
  return std::make_unique<StoreAdapter>(store, std::move(formatBody));
}

Uploader::Uploader(Database db, Term term, UploadPolicy policy, UploadStore& store,
    UploadSource& source, const ltx::Codec& codec, const ReadRules& rules, const ltx::Checksums& checksums,
    std::shared_ptr<UploadScratch> space)
    : state(new State{std::move(db), term, policy, store, source, codec, rules, checksums,
          space ? std::move(space) : nodeUploadScratch()}) {}
Uploader::~Uploader() = default;

void Uploader::firstOpen(std::span<const ListedObject> logs, const ReadPlan& plan) {
  auto& s = *state;
  s.install(plan);
  s.postDeleteRecords = 0;
  s.replan = false;
  s.openingSweep = true;
  s.files.clear();
  for (const auto& item : logs) s.index(s.files, item);
  for (const auto& cut : plan.cutChain) s.files.try_emplace(fileName(cut));
  if (plan.snapshot) s.files.try_emplace(fileName(*plan.snapshot));
  for (const auto& log : plan.logs) {
    KJ_REQUIRE(s.files.contains(fileName(log)), "missing selected log metadata");
  }
  s.mergeFirst = s.failedCopy(false);
  checkSmallLogs();
}

std::variant<Uploader::Selected, const char*> Uploader::selected() const {
  auto& s = *state;
  if (s.pendingSmall) return "a small log without an answer";
  if (s.transfer.transferring) return "an unfinished multipart upload";
  if (s.postDeleteRecords || s.replan) return "a deletion without a new plan";
  if (s.compacting || s.uploading) return "a running compaction";
  if (s.paused || s.deleted) return "a deleted facet";
  Selected result{s.plan, {}, s.openingSweep};
  const auto prefix = databasePrefix(s.db);
  for (auto& [name, entry]: s.files) {
    auto file = *parseFileName(name);
    if (entry.removed || (file.kind != File::SMALL_LOG && file.kind != File::MERGED_LOG)) continue;
    result.logs.push_back({prefix + name, entry.modified, {}, entry.size, entry.date});
  }
  return result;
}

void Uploader::swept() { state->openingSweep = false; }

void Uploader::reopened() {
  auto& s = *state;
  s.retryImageAt = 0;
  s.mergeFirst = s.failedCopy(false);
}

uint64_t Uploader::smallLogs() const { return state->smallLogs; }
bool Uploader::takeOpeningRetry() { return std::exchange(state->retryOpening, false); }

void Uploader::checkSmallLogs() {
  auto& s = *state;
  if (s.smallLogs < s.nextWarning) return;
  s.nextWarning = std::bit_ceil(s.smallLogs + 1);
  s.source.warnSmallLogs({s.smallLogs, s.last.action, s.last.reason});
}

bool Uploader::active(const MultipartCandidate& candidate) const {
  auto& s = *state;
  auto& active = s.transfer.transferring;
  return active && active->first == candidate.key && active->second == candidate.id;
}

kj::Promise<void> Uploader::expire() {
  auto& s = *state;
  if (!s.source.cleanup.enabled()) co_return;
  std::string keyMarker, idMarker;
  ListingProgress listing;
  do {
    s.checkLease();
    auto page = co_await s.store.multipart(s.db, keyMarker, idMarker);
    listing.advance(page.nextKeyMarker, page.nextUploadIdMarker);
    for (auto& candidate : page.uploads) {
      const auto& file = candidate.key.file;
      if (candidate.key.database != s.db || file.term > s.term ||
          (file.kind != File::MERGED_LOG && file.kind != File::SNAPSHOT) ||
          candidate.id.empty()) continue;
      auto name = fileName(file);
      auto& mode = s.source.cleanup;
      auto abandoned = [&] {
        if (mode.recordOnly && mode.reported.uploads.contains({name, candidate.id})) return false;
        candidate.stoppedBeforeComplete = s.transfer.stoppedBeforeComplete(name, candidate.id);
        return !active(candidate) && s.source.abandoned(candidate);
      };
      if (!abandoned()) continue;
      if (!(co_await s.source.latest(s.term))) co_return;
      s.checkWrite();
      if (!abandoned()) continue;
      if (mode.recordOnly) {
        if (mode.expire) {
          mode.expire(candidate);
          mode.reported.uploads.emplace(name, candidate.id);
        }
        continue;
      }
      bool aborted = co_await s.store.abort(candidate.key, candidate.id);
      if (!aborted) co_await s.store.probe(candidate.key);
      s.transfer.settled(name, candidate.id);
    }
    keyMarker = std::move(page.nextKeyMarker);
    idMarker = std::move(page.nextUploadIdMarker);
  } while (!keyMarker.empty());
}

kj::Promise<void> Uploader::deleteFacet() {
  return removeFacet(state->context());
}

kj::Promise<void> Uploader::prune(std::vector<ListedObject> page, CoverageState& carry) {
  if (!state->source.cleanup.enabled()) co_return;
  // A second sweep must not replace an outstanding DELETE's reservation.
  KJ_REQUIRE(!state->compacting, "compaction already running");
  state->compacting = true;
  KJ_DEFER(state->compacting = false);
  if (carry.ownCut && !state->source.cutAnswered(state->db, carry.ownCut->file.term)) carry.ownCut.reset();
  co_await pruneUploads(state->context(), std::move(page), carry);
  state->afterPruning();
}

kj::Promise<void> Uploader::upload(FileKey file, std::vector<File> inputs, RetainedPack retained) {
  auto& s = *state;
  KJ_REQUIRE(file.database == s.db && file.file.term == s.term && file.file.kind != File::CUT,
      "wrong database, term or upload kind");
  if (file.file.kind == File::SMALL_LOG) {
    KJ_REQUIRE(inputs.empty(), "unexpected small log inputs");
    s.last = {"small-log", "explicit-upload"};
    co_await s.startSmall(std::move(file), retained ? &retained : nullptr, false);
    checkSmallLogs();
    co_return;
  }
  key(file);
  co_await s.compact(std::move(file), std::move(inputs), State::SnapshotEnd::EXACT);
}

kj::Promise<Uploader::State::Compaction> Uploader::State::compact(
    FileKey file, std::vector<File> inputs, SnapshotEnd mode, bool compactOnly) {
  checkWrite();
  KJ_REQUIRE(!compacting, "compaction already running");
  last = {file.file.kind == File::MERGED_LOG ? "merge" : "snapshot", "in-progress"};
  if (compactOnly && !source.canCompactWithoutReplay(file.file, inputs)) {
    last.reason = "needs-replay";
    co_return Compaction::DEFERRED;
  }
  compacting = true;
  KJ_DEFER(compacting = false);
  if (file.file.kind == File::MERGED_LOG) {
    KJ_REQUIRE(file.file.start - 1 <= plan.through, "merge would leave a gap");
    if (mode == SnapshotEnd::AT_LEAST && source.maintenanceStopped) {
      last.reason = "stopped";
      co_return Compaction::DEFERRED;
    }
    if (mode == SnapshotEnd::AT_LEAST && rejectedMerge == file.file &&
        !source.canCompactWithoutReplay(file.file, inputs)) {
      last.reason = "changed-merge-inputs";
      co_return Compaction::DEFERRED;
    }
    try {
      bool prepared = co_await source.prepareMerge(file.file.start - 1, inputs);
      // A cancelled replay did not install the predecessor of this prefix.
      if (mode == SnapshotEnd::AT_LEAST && source.maintenanceStopped) {
        last.reason = "stopped";
        co_return Compaction::DEFERRED;
      }
      if (!prepared && mode == SnapshotEnd::AT_LEAST) {
        rejectedMerge = file.file;
        openingSweep = true;  // Refresh the selection before trying again.
      }
      KJ_REQUIRE(prepared, "changed merge inputs");
      retryMergeAt = 0;
    } catch (...) {
      retryMergeAt = source.monotonicMs() + 2 * policy.intervalMs;
      throw;
    }
    checkWrite();
  }
  auto permit = std::make_shared<StagingPermit>(source.stagingTenant(), space, source.disposeScratch());
  if (!*permit) {
    requireCapacity(mode == SnapshotEnd::AT_LEAST, "no compaction staging slot");
    last.reason = "staging-slot-denied";
    retryOpening = compactOnly;
    if (file.file.kind == File::SNAPSHOT) source.snapshotSlotDenied();
    co_return Compaction::DEFERRED;
  }
  auto output = std::make_shared<Staged>(permit);
  UploadSource::Snapshot pinned;
  if (file.file.kind == File::SNAPSHOT) {
    KJ_REQUIRE(inputs.empty(), "snapshot does not take log inputs");
    KJ_ON_SCOPE_FAILURE(if (compactOnly) failedCopy(true));
    // A successful pin below the threshold has a separate eligibility
    // check. Let the very next log make that image eligible.
    try {
      pinned = co_await source.prepareSnapshot(db, file.file.end);
    } catch (...) {
      retryImageAt = source.monotonicMs() + 2 * policy.intervalMs;
      throw;
    }
    if (!pinned) {
      if (compactOnly) retryOpening = true;
      else retryImageAt = source.monotonicMs() + 2 * policy.intervalMs;
      KJ_REQUIRE(mode == SnapshotEnd::AT_LEAST, "snapshot unavailable");
      last.reason = "no-pin";
      co_return Compaction::NO_PIN;
    }
    checkWrite();
    try {
      if (!co_await snapshot(file.file, output, mode, pinned)) {
        last.reason = "below-pinned-threshold";
        co_return Compaction::DEFERRED;
      }
      // A staged image is independent. A streaming upload may read the
      // transaction again on retry, so retain that pin until publication.
      if (!output->stream) pinned = {};
      retryImageAt = 0;
    } catch (const kj::Exception& error) {
      if (error.getType() == kj::Exception::Type::OVERLOADED && isStorageFailure(error)) {
        // Leave the next periodic pass available for ordinary merges.
        retryImageAt = source.monotonicMs() + 2 * policy.intervalMs;
      }
      throw;
    }
    checkWrite();
  } else {
    auto end = co_await merge(file.file, inputs, output, permit, mode == SnapshotEnd::AT_LEAST, compactOnly);
    if (!end) co_return Compaction::SKIPPED;
    if (!*end) {
      if (source.maintenanceStopped) last.reason = "stopped";
      co_return Compaction::DEFERRED;
    }
    file.file.end = *end;
    while (inputs.back().end > *end) inputs.pop_back();
  }
  // Only a streamed snapshot still needs its reader through publication.
  KJ_ON_SCOPE_FAILURE(if (compactOnly && pinned) failedCopy(true));
  co_await ensureTailHints(file.file.end);
  if (file.file.kind == File::MERGED_LOG && mode == SnapshotEnd::AT_LEAST && source.maintenanceStopped) {
    last.reason = "stopped";
    co_return Compaction::DEFERRED;
  }
  auto size = co_await transfer.publish(file, output, [this] { return source.leaseValid(term); },
      [this] { checkWrite(); }, [this](auto work) { return source.stage(std::move(work)); }, {},
      [this, scheduledMerge = file.file.kind == File::MERGED_LOG && mode == SnapshotEnd::AT_LEAST] {
        return scheduledMerge && source.maintenanceStopped;
      });
  if (!size) {
    last.reason = "stopped";
    co_return Compaction::DEFERRED;
  }
  pinned = {};
  co_await source.stage([output] { output->close(); });
  if (paused || deleted) {
    last.reason = "stopped";
    co_return Compaction::DEFERRED;
  }
  checkLease();
  remember(file, *size);
  co_await source.saveCoverage();
  if (file.file.kind == File::MERGED_LOG) {
    // Keep cache retirement independent of retention and pruning I/O.
    for (const auto& old : inputs)
      if (old.kind == File::SMALL_LOG && old.start >= file.file.start) source.evictLog({db, old});
  }
  // A partner may have landed its first PUT since the opening scan.
  // Include even unseen overlaps in the normal multi-cover pruning pass.
  if (!compactOnly) co_await sweep(permit);
  last.reason = "published";
  co_return Compaction::PUBLISHED;
}

kj::Promise<void> Uploader::sweep() {
  KJ_REQUIRE(!state->compacting, "overlapping directory sweep");
  return state->sweepOpening();
}

bool Uploader::due(uint64_t bytes, uint64_t committed, uint64_t written, Trigger trigger) const {
  auto& s = *state;
  if (s.paused || s.deleted) return false;
  const bool compactOnly = trigger == Trigger::COMPACTION_ONLY;
  if (!compactOnly && s.openingSweep && !s.compacting) return true;
  auto st = s.measure(bytes, committed, written);
  // This is a timer eligibility check. Explicit publication never moves
  // the periodic deadline.
  st.sinceUploadMs = s.policy.intervalMs;
  return s.firstAction(st, compactOnly) != UploadAction::NONE;
}

kj::Promise<void> Uploader::uploadDue(uint64_t committed, Trigger trigger) {
  auto& s = *state;
  if (s.uploading || committed <= s.plan.through || !s.canAppend()) co_return;
  auto now = s.source.monotonicMs();
  if (trigger == Trigger::ON_DEMAND && now - std::min(now, s.lastUpload) < s.policy.intervalMs) co_return;
  auto before = s.plan.through;
  FileKey key{s.db, {File::SMALL_LOG, before + 1, committed, s.term}};
  co_await s.startSmall(std::move(key), nullptr, true);
}

kj::Promise<void> Uploader::tick(uint64_t databaseBytes, uint64_t committed, uint64_t written,
    Trigger trigger) {
  auto& s = *state;
  KJ_DEFER(checkSmallLogs());
  KJ_ON_SCOPE_FAILURE(s.last.reason = "failed");
  s.last = {"none", "below-threshold"};
  s.retryOpening = false;
  auto sample = [&] {
    s.source.resample(databaseBytes, committed, written);
    auto current = s.measure(databaseBytes, committed, written);
    if (trigger != Trigger::ON_DEMAND) current.sinceUploadMs = s.policy.intervalMs;
    return current;
  };
  auto st = sample();
  const bool compactOnly = trigger == Trigger::COMPACTION_ONLY;
  if (s.firstAction(st, compactOnly) == UploadAction::SMALL_LOG) {
    s.last = {"small-log", "in-progress"};
    if (s.uploading) co_return;
    co_await uploadDue(committed, trigger);
    s.last.reason = "below-compaction-threshold";
    st = sample();
  }
  // The pass has had its one chance to upload a small log. A commit
  // released during PUT or LIST must not displace a due compaction.
  auto next = [&] { return nextCompaction(s.policy, st, compactOnly, s.mergeFirst); };
  // Opening and periodic cleanup share one walk (and one retry). In
  // particular, a moving gap defers all pruning until the next pass.
  bool cleanup = trigger == Trigger::CLEANUP && s.source.cleanup.enabled();
  if (!compactOnly && (s.openingSweep || cleanup) && !s.compacting && !s.paused && !s.deleted &&
      (cleanup || next() != UploadAction::SNAPSHOT)) {
    co_await s.sweepOpening();
    if (s.openingSweep) co_return;
    st = sample();
  }
  if (s.paused || s.deleted) co_return;
  auto action = next();
  if (action == UploadAction::NONE && s.source.monotonicMs() < s.retryMergeAt)
    s.last = {"merge", "retry-backoff"};
  if (action == UploadAction::SNAPSHOT) {
    FileKey target{s.db, {File::SNAPSHOT, 1, std::max(committed, s.plan.through), s.term}};
    auto result = co_await s.compact(std::move(target), {}, State::SnapshotEnd::AT_LEAST, compactOnly);
    if (result != State::Compaction::NO_PIN || compactOnly || s.paused || s.deleted) co_return;
    // The pin can wait across a small PUT. Recompute the merge inputs
    // after releasing the snapshot permit, respecting both retry clocks.
    st = sample();
    action = next();
  }
  unsigned available = 512;
  while (action == UploadAction::MERGE && available > 1) {
    // Start at the oldest eligible input so that repeated byte-limited
    // passes never strand a small-log prefix behind a newer merge.
    auto first = s.plan.logs.end() - (st.smallCount + st.mergedCount);
    auto count = mergeCount(s.policy, compactOnly);
    bool smallOnly = st.smallCount &&
        (st.mergedCount < 2 || (st.mergedCount < count && st.mergedBytes < s.policy.mergeBytes));
    auto sizeOf = [&](const File& f) { return s.files.at(fileName(f)).size; };
    const bool shortRun = compactOnly && st.databaseBytes > COUNT_PRIORITY;
    const uint64_t limit = shortRun ? 4ull << 20 : State::MAX_MERGE_PAGES_BYTES;
    auto fits = [&](const File& f) {
      return (!smallOnly || f.kind == File::SMALL_LOG) && sizeOf(f) <= limit;
    };
    bool skipped = false;
    for (; first != s.plan.logs.end(); ++first) {
      if (smallOnly && first->kind != File::SMALL_LOG) continue;
      // A singleton before a large file must not consume the opening
      // turn. Keep looking for a useful run in the same forward scan.
      auto second = std::next(first);
      if (shortRun && (!fits(*first) || second == s.plan.logs.end())) continue;
      if (compactOnly && second != s.plan.logs.end() && !fits(*second)) continue;
      if (!s.skipOversized(*first, sizeOf(*first) > State::MAX_MERGE_PAGES_BYTES ? "encoded bytes" : nullptr))
        break;
      skipped = true;
      s.last = {"merge", "oversized-input"};
    }
    if (first == s.plan.logs.end()) co_return;
    auto last = first;
    auto remaining = State::MAX_MERGE_INPUT;
    // Tiny logs can fit thousands of remote reads under the byte cap.
    for (; last != s.plan.logs.end() && last - first < available; ++last) {
      if (!fits(*last)) break;
      auto size = sizeOf(*last);
      if (size > remaining) break;
      remaining -= size;
    }
    if (skipped && std::next(first) == last) co_return;
    if (std::next(first) == last && (first->kind == File::MERGED_LOG ||
        (last != s.plan.logs.end() && sizeOf(*last) > std::min(remaining, State::MAX_MERGE_PAGES_BYTES)))) {
      s.mergeAfter = first->end;
      s.last = {"merge", "single-input"};
      co_return;
    }
    std::vector<File> inputs(first, last);
    // Use the end selected by replay. A snapshot or a wider partner
    // log may have hidden the original predecessor of the first input.
    auto predecessor = first != s.plan.logs.begin() ? std::prev(first)->end :
        (s.plan.snapshot ? s.plan.snapshot->end : 0);
    FileKey target{s.db, {File::MERGED_LOG, predecessor + 1, inputs.back().end, s.term}};
    auto result = co_await s.compact(std::move(target), std::move(inputs), State::SnapshotEnd::AT_LEAST, compactOnly);
    if (result != State::Compaction::SKIPPED || s.source.maintenanceStopped || s.paused || s.deleted) co_return;
    // Decoding the first input exhausted the page budget. A concurrent
    // PUT may have changed the suffix. Start its own five seconds there.
    --available;
    st = sample();
    action = next();
  }
}

}  // namespace coworkerd::data
