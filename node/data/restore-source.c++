#include "restore-source.h"
#include "temporary-file.h"
#include "bucket-history.h"
#include "ltx.h"
#include "support.h"

#include <kj/async-io.h>
#include <kj/debug.h>

#include <atomic>
#include <bit>
#include <condition_variable>
#include <cstring>
#include <deque>
#include <exception>
#include <fcntl.h>
#include <map>
#include <mutex>
#include <semaphore>
#include <thread>

namespace coworkerd::data {
namespace {

// Four maximum-size SQLite pages per transfer. Both object and file
// ranges repeat for arbitrarily large inputs.
constexpr uint64_t WINDOW = RestoreWorkers::WINDOW_BYTES;

std::string readBytes(const kj::ReadableFile& file, uint64_t at, size_t n) {
  std::string bytes(n, 0);
  requireStorage(file.read(at, kj::arrayPtr(bytes.data(), n).asBytes()) == n, "short restore file");
  return bytes;
}

// Private to one lookup, never persisted or shared between machines.
// The index stores one extent per 1,000 rows. Hash the complete page,
// including clocks and tags, before using a spilled row as evidence.
class Listing final: public RestoreSource::Scratch {
  using Page = RestoreSource::Page;
  struct Record {
    size_t name, tag;
    uint64_t modified, bytes, date, replayOnly;
    RestoreSource::End end;
  };
  struct Extent {
    uint64_t at;
    size_t size;
    std::string digest;
  };
  struct Storage { kj::Own<const kj::File> file; };
  std::unique_ptr<Storage> storage;
  std::vector<Extent> index;
  uint64_t offset = 0;

public:
  explicit Listing(const kj::Directory& dir)
      : storage(std::make_unique<Storage>(Storage{temporaryFile(dir)})) {}
  kj::Promise<void> append(Page page) override {
    std::string block;
    for (auto& row : page) {
      auto& o = row.object;
      KJ_REQUIRE(row.file == parseFileName(o.key));
      Record r{o.key.size(), o.etag.size(), o.lastModifiedUnixMs, o.size, o.pageDateUnixMs,
          row.replayOnly, row.end};
      block.append(reinterpret_cast<const char*>(&r), sizeof(r));
      block += o.key;
      block += o.etag;
    }
    KJ_REQUIRE(offset <= UINT64_MAX - block.size());
    storage->file->write(offset, kj::arrayPtr(block.data(), block.size()).asBytes());
    index.push_back({offset, block.size(), sha256Hex(block)});
    offset += block.size();
    return kj::READY_NOW;
  }
  kj::Promise<Page> read(size_t i) override {
    const auto& entry = index.at(i);
    auto block = readBytes(*storage->file, entry.at, entry.size);
    requireStorage(sha256Hex(block) == entry.digest, "restore scratch changed");
    std::string_view rest(block);
    Page page;
    while (!rest.empty()) {
      Record r;
      KJ_REQUIRE(rest.size() >= sizeof(r));
      std::memcpy(&r, rest.data(), sizeof(r));
      rest.remove_prefix(sizeof(r));
      KJ_REQUIRE(r.name <= rest.size() && r.tag <= rest.size() - r.name);
      auto name = rest.substr(0, r.name);
      page.push_back({{std::string(name), r.modified, std::string(rest.substr(r.name, r.tag)),
          r.bytes, r.date}, parseFileName(name), r.end, r.replayOnly != 0});
      rest.remove_prefix(r.name + r.tag);
    }
    return page;
  }
};

struct Lookup {
  RestoreBucket store;
  const kj::Directory& dir;
  Database database;
  std::function<bool()> current;
  RestoreSize reserve;
  std::string changed;
  RestoreImage image{};
  int64_t unixMs = 0;
  std::shared_ptr<const kj::OwnFd> file;
  File lastFile = {};

  void live() const { KJ_REQUIRE(current(), "restore lookup cancelled"); }
  void drift(const std::string& name) {
    changed = name;
    KJ_FAIL_REQUIRE("restore validator changed");
  }
};

// The codec pulls sequential ranges synchronously. For a multi-window
// object, hand off one input window or one batch of output pages at a
// time. Only the lookup thread touches the bucket, scratch or callbacks.
// The two sides alternate exclusive access to the buffers. The async
// side can always cancel, even with a bucket read outstanding.
class DecodeStream {
  std::counting_semaphore<2> resume{0};
  kj::Own<kj::CrossThreadPromiseFulfiller<void>> ready;
  std::thread worker;
  struct Cancelled {};
  void pause() {
    auto signal = kj::mv(ready);
    signal->fulfill();
    resume.acquire();
    if (!ready) throw Cancelled{};
  }

public:
  std::string input;
  std::vector<std::pair<uint32_t, std::string>> pages;
  std::optional<ltx::Metadata> result;
  std::exception_ptr failure;

  explicit DecodeStream(uint64_t size) {
    worker = std::thread([this, size] {
      resume.acquire();
      if (!ready) return;
      try {
        uint64_t next = 0;
        size_t used = 0, output = 0;
        result = ltx::codec().read(size, [&](uint64_t at, uint64_t n) {
          KJ_REQUIRE(at == next, "nonsequential restore input");
          if (used == input.size()) {
            input.clear();
            pause();
            used = output = 0;
          }
          // The codec may read ahead farther than one restore window.
          // Return a short range without fetching or retaining another.
          KJ_REQUIRE(input.size() <= WINDOW && used < input.size(), "invalid restore input window");
          auto bytes = input.substr(used, n);
          used += bytes.size();
          next += bytes.size();
          return bytes;
        }, [&](uint32_t n, std::string_view bytes) {
          if (output + bytes.size() > WINDOW) {
            pause();
            output = 0;
          }
          pages.emplace_back(n, bytes);
          output += bytes.size();
        });
      } catch (const Cancelled&) {
        return;
      } catch (...) {
        failure = std::current_exception();
      }
      auto signal = kj::mv(ready);
      signal->fulfill();
    });
  }
  KJ_DISALLOW_COPY_AND_MOVE(DecodeStream);

  kj::Promise<void> step() {
    auto pair = kj::newPromiseAndCrossThreadFulfiller<void>();
    ready = kj::mv(pair.fulfiller);
    resume.release();
    return kj::mv(pair.promise);
  }
  ~DecodeStream() noexcept(false) {
    // One extra permit lets a running codec stop at its next yield.
    // A moved-out fulfiller distinguishes cancellation from another step.
    resume.release();
    worker.join();
  }
};

class Source final: public RestoreSource {
  Lookup& job;

  // Inspection and replay each use their own pinned, bounded range reads.
  kj::Promise<ltx::Metadata> decode(const FileKey& id, const std::string& tag,
      uint64_t listedBytes, ltx::Page visit) {
    job.live();
    KJ_REQUIRE(id.database == job.database && id.file.kind != File::CUT && ObjectStore::strongETag(tag));
    auto name = key(id);
    auto head = co_await job.store.head(name);
    job.live();
    requireStorage(head && head->key == name && head->size && ObjectStore::strongETag(head->etag),
        "missing restore input");
    if (head->etag != tag) job.drift(name);
    requireStorage(head->size == listedBytes, "restore length changed under one validator");
    auto fetch = [&](uint64_t at) -> kj::Promise<std::string> {
      auto count = std::min(WINDOW, head->size - at);
      ObjectResponse response;
      try {
        response = co_await job.store.range(name, at, count, tag);
      } catch (const kj::Exception& e) {
        if (describeObjectCreateFailure(e).status == 412) job.drift(name);
        throw;
      }
      job.live();
      if (response.status == 412) job.drift(name);
      requireStorage(response.status == 206 && response.etag == tag && response.bytes.size() == count,
          "invalid restore range");
      co_return std::move(response.bytes);
    };
    auto first = co_await fetch(0);
    ltx::Metadata m;
    if (head->size <= WINDOW) {
      m = ltx::codec().read(head->size, [&](uint64_t at, uint64_t n) {
        return first.substr(at, n);
      }, visit);
    } else {
      DecodeStream stream(head->size);
      stream.input = std::move(first);
      uint64_t next = stream.input.size();
      for (;;) {
        co_await stream.step();
        if (stream.failure) std::rethrow_exception(stream.failure);
        job.live();
        for (auto& [n, bytes]: stream.pages) visit(n, bytes);
        stream.pages.clear();
        if (stream.result) {
          m = std::move(*stream.result);
          break;
        }
        if (stream.input.empty()) {
          KJ_REQUIRE(next < head->size, "restore input exhausted");
          stream.input = co_await fetch(next);
          next += stream.input.size();
        }
      }
    }
    KJ_REQUIRE(m.header.first == id.file.start && m.header.last == id.file.end,
        "restore file does not match its key");
    co_return m;
  }

public:
  explicit Source(Lookup& job): job(job) {}
  std::unique_ptr<Scratch> newScratch() override { return std::make_unique<Listing>(job.dir); }
  kj::Promise<ObjectListingPage> list(std::string prefix, std::string token) override {
    job.live();
    KJ_REQUIRE(prefix == databasePrefix(job.database));
    return job.store.list(std::move(prefix), std::move(token));
  }
  kj::Promise<End> inspect(FileKey id, std::string tag, uint64_t listedBytes) override {
    auto m = co_await decode(id, tag, listedBytes, [](uint32_t, std::string_view) {});
    co_return End{m.header.timestampMs, m.header.preChecksum, m.trailer.postChecksum};
  }
  kj::Promise<void> streamImage(const Database& db, std::span<const Part> parts,
      RestoreImageDigest& digest) override {
    KJ_REQUIRE(db == job.database && !parts.empty() && !job.file);
    auto file = temporaryFile(job.dir);
    std::vector<uint64_t> slots;
    std::optional<PageBoundary> prior;
    auto& sums = ltx::checksums();
    uint64_t sum = 0;
    for (auto& part : parts) {
      auto before = sum;
      size_t count = 0;
      FileKey id{db, part.file};
      auto m = co_await decode(id, part.etag, part.listedBytes, [&](uint32_t n, std::string_view bytes) {
        job.live();
        if (count++ == 0 && (!prior || prior->pageSize != bytes.size() || part.file.start == 1)) {
          slots.clear();
          sum = sums.databaseChecksum(bytes.size(), {});
        }
        auto lock = 0x40000000u / bytes.size() + 1;
        if (n > slots.size()) {
          if (slots.size() + 1 == lock) slots.push_back(0);
          KJ_REQUIRE(n == slots.size() + 1, "missing restore page");
          slots.push_back(0);
        }
        auto next = sums.pageChecksum(n, bytes);
        sum = sums.replacePage(sum, slots[n - 1], next);
        slots[n - 1] = next;
        if (job.reserve) job.reserve(uint64_t(n) * bytes.size());
        file->write(uint64_t(n - 1) * bytes.size(), kj::arrayPtr(bytes.data(), bytes.size()).asBytes());
      });
      auto& h = m.header;
      auto post = m.trailer.postChecksum;
      KJ_REQUIRE(h.timestampMs == part.end.unixMs && h.preChecksum == part.end.preChecksum &&
          post == part.end.postChecksum && count == m.index.size(), "restore metadata changed");
      KJ_REQUIRE(validPageJoin(prior, id, {{true, h.preChecksum, post, 0}, h.pageSize, h.pageCount, count}),
          "incomplete restore image");
      KJ_REQUIRE(!prior || h.first != prior->through + 1 || before == h.preChecksum,
          "restore predecessor mismatch");
      auto lock = 0x40000000u / h.pageSize + 1;
      KJ_REQUIRE(h.pageCount <= slots.size() || (h.pageCount == lock && slots.size() == lock - 1));
      if (!h.pageCount) {
        sum = sums.databaseChecksum(h.pageSize, {});
      } else {
        for (size_t i = h.pageCount; i < slots.size(); ++i) {
          if (i + 1 != lock) sum = sums.replacePage(sum, slots[i], 0);
        }
      }
      slots.resize(h.pageCount);
      KJ_REQUIRE(sum == post, "wrong restore database checksum");
      if (job.reserve) job.reserve(uint64_t(h.pageSize) * h.pageCount);
      file->truncate(uint64_t(h.pageSize) * h.pageCount);
      prior.emplace(PageBoundary{db, part.file.term, part.file.end, h.pageSize, h.pageCount});
    }
    auto& last = *prior;
    digest.begin(last.pageSize, last.pageCount);
    auto lock = 0x40000000u / last.pageSize + 1;
    for (uint64_t n = 1; n <= last.pageCount; ++n) {
      job.live();
      if (n == lock) continue;
      auto bytes = readBytes(*file, (n - 1) * last.pageSize, last.pageSize);
      KJ_REQUIRE(sums.pageChecksum(n, bytes) == slots[n - 1], "changed restore page");
      digest.page(n, bytes);
    }
    job.image = {last.pageSize, last.pageCount, last.through, sum};
    job.unixMs = parts.back().end.unixMs;
    job.lastFile = parts.back().file;
    job.file = std::make_shared<const kj::OwnFd>(
        KJ_SYSCALL_FD(fcntl(KJ_ASSERT_NONNULL(file->getFd()), F_DUPFD_CLOEXEC, 0)));
  }
};

}  // namespace

kj::Promise<RestoreSelection> lookupRestore(RestoreBucket store, const kj::Directory& dir,
    Database db, std::variant<int64_t, Bookmark> requested, uint64_t retentionMs,
    std::function<bool()> current, RestoreSize reserve) {
  std::set<std::string> restarted;
  for (;;) {
    Lookup job{store, dir, db, current, reserve, {}, {}, 0, {}};
    auto select = nodeRestoreSelector([&](const Database&) { return std::make_unique<Source>(job); },
        retentionMs);
    try {
      auto request = co_await select(db, requested);
      job.live();
      if (!request) co_return RestoreSelection{};
      KJ_REQUIRE(bool(job.file) && request->resolved.through == job.image.through &&
          request->resolved.checksum == job.image.checksum);
      co_return std::make_shared<const RestoreSnapshot>(
          RestoreSnapshot{std::move(*request), job.image, std::move(job.file), job.unixMs, job.lastFile});
    } catch (const kj::Exception&) {
      // Drop both listings and the entire image, even if only the last
      // range changed. A second change of that same key is terminal.
      if (!current() || job.changed.empty() || !restarted.insert(job.changed).second) throw;
      // Match the opener's working budget. Each selected log and the
      // snapshot may change once during this lookup.
      if (restarted.size() > MAX_PLANNING_RECORDS + 1) throw;
    }
  }
}

std::string RestoreSnapshot::read(uint32_t first) const {
  KJ_REQUIRE(first && first <= image.pageCount && image.pageSize && file);
  auto reader = kj::newDiskReadableFile(KJ_SYSCALL_FD(fcntl(*file, F_DUPFD_CLOEXEC, 0)));
  return readBytes(*reader, uint64_t(first - 1) * image.pageSize,
      std::min(WINDOW, uint64_t(image.pageCount - first + 1) * image.pageSize));
}

kj::Promise<bool> streamRestore(RestoreSelection selection, Bookmark point, RestorePages& sink,
    RestoreWindow read) {
  if (!selection || selection->request.resolved != point) co_return false;
  auto& image = selection->image;
  KJ_REQUIRE(image.through == point.through && image.checksum == point.checksum &&
      image.pageSize >= 512 && image.pageSize <= 65536 && std::has_single_bit(image.pageSize));
  co_await sink.begin(image);
  auto lock = 0x40000000u / image.pageSize + 1;
  for (uint64_t n = 1; n <= image.pageCount;) {
    auto bytes = co_await read(selection, n);
    KJ_REQUIRE(bytes.size() == std::min(WINDOW, (image.pageCount - n + 1) * image.pageSize),
        "short restore window");
    for (size_t at = 0; at < bytes.size(); at += image.pageSize, ++n) {
      if (n != lock) co_await sink.page(n, std::string_view(bytes).substr(at, image.pageSize));
    }
  }
  co_return true;
}

RestoreSelection runRestoreLookup(ObjectStoreConfig config, const std::filesystem::path& scratch,
    Database source, RestoreAddress requested, uint64_t retentionMs, std::function<bool()> current,
    RestoreSize reserve) {
  KJ_REQUIRE(current(), "cancelled before restore dispatch");
  auto io = kj::setupAsyncIo();
  ObjectStore objects(std::move(config), io.provider->getNetwork(), io.provider->getTimer());
  auto directory = kj::newDiskDirectory(KJ_SYSCALL_FD(open(scratch.c_str(), O_DIRECTORY | O_RDONLY | O_CLOEXEC)));
  return lookupRestore(RestoreBucket::from(objects), *directory, std::move(source), std::move(requested),
      retentionMs, std::move(current), std::move(reserve)).wait(io.waitScope);
}

namespace {
kj::Promise<std::optional<RestoreRequest>> selectOnWorker(ScheduleRestore run, Database source,
    RestoreAddress requested) {
  auto result = co_await run(source, requested);
  if (!result) co_return std::nullopt;
  auto& r = result->request;
  KJ_REQUIRE(r.sourceNamespaceId == source.object.namespaceId && r.resolved.database == source &&
      r.requested == requested, "restore worker returned another selection");
  co_return r;
}
}  // namespace

NodeRestoreSelector bucketRestoreSelector(ScheduleRestore run) {
  return [run = std::move(run)](Database source, RestoreAddress requested) {
    return selectOnWorker(run, std::move(source), std::move(requested));
  };
}

kj::Promise<bool> readRestoreSource(ScheduleRestore run, RestoreWindow read, Bookmark point,
    RestorePages& sink) {
  auto result = co_await run(point.database, point);
  if (!result) co_return false;
  KJ_REQUIRE(result->request.requested == RestoreAddress(point) &&
      result->request.sourceNamespaceId == point.database.object.namespaceId,
      "restore copy requires the reserved bookmark");
  co_return co_await streamRestore(std::move(result), std::move(point), sink, std::move(read));
}

OpenRestoreCopy bucketRestoreCopy(ScheduleRestore run, RestoreWindow read, OpenRestoreTarget open) {
  return nodeRestoreCopy([run = std::move(run), read = std::move(read)](Bookmark point, RestorePages& sink) {
    return readRestoreSource(run, read, std::move(point), sink);
  }, std::move(open));
}

struct RestoreWorkers::Pool {
  // Outlives the worker threads when the destination is still writing.
  struct Budget {
    explicit Budget(Limits limits): limits(limits) {
      KJ_REQUIRE(limits.imagesPerTenant && limits.imagesPerTenant <= limits.images &&
          limits.bytesPerTenant && limits.bytesPerTenant <= limits.bytes, "invalid restore budget");
    }
    struct Usage { uint32_t count = 0; uint64_t bytes = 0; };
    const Limits limits;
    std::mutex lock;
    Usage total;
    std::map<std::string, Usage> tenants;
  };

  struct Charge {
    std::shared_ptr<Budget> budget;
    std::string tenant;
    uint64_t bytes = 0;

    Charge(std::shared_ptr<Budget> state, std::string id)
        : budget(std::move(state)), tenant(std::move(id)) {
      std::lock_guard guard(budget->lock);
      if (budget->total.count == budget->limits.images)
        kj::throwFatalException(KJ_EXCEPTION(OVERLOADED, "restore image limit"));
      auto& owner = budget->tenants[tenant];
      if (owner.count == budget->limits.imagesPerTenant)
        kj::throwFatalException(KJ_EXCEPTION(OVERLOADED, "tenant restore image limit"));
      ++owner.count;
      ++budget->total.count;
    }
    KJ_DISALLOW_COPY_AND_MOVE(Charge);

    // Only the lookup thread grows a charge. Keep its high water mark
    // across truncation and retries. The final handoff may shrink it.
    void resize(uint64_t size, bool final = false) {
      auto window = std::min(WINDOW, size);
      KJ_REQUIRE(size <= UINT64_MAX - window);
      auto next = size + window;
      if (next == bytes || (!final && next < bytes)) return;
      std::lock_guard guard(budget->lock);
      auto& owner = budget->tenants.at(tenant);
      auto& total = budget->total;
      if (next > budget->limits.bytes - (total.bytes - bytes) ||
          next > budget->limits.bytesPerTenant - (owner.bytes - bytes))
        kj::throwFatalException(KJ_EXCEPTION(OVERLOADED, "restore scratch limit"));
      total.bytes = total.bytes - bytes + next;
      owner.bytes = owner.bytes - bytes + next;
      bytes = next;
    }

    ~Charge() {
      std::lock_guard guard(budget->lock);
      auto& owner = budget->tenants.at(tenant);
      budget->total.bytes -= bytes;
      --budget->total.count;
      owner.bytes -= bytes;
      if (--owner.count == 0) budget->tenants.erase(tenant);
    }
  };

  struct Retained {
    std::shared_ptr<Charge> charge;
    std::shared_ptr<const kj::OwnFd> file;
  };

  const std::shared_ptr<Budget> budget;
  const uint32_t concurrency;
  const Lookup lookup;
  std::atomic<bool> stopping = false;
  std::mutex lock;
  std::condition_variable changed;
  uint32_t active = 0;
  std::deque<kj::Function<void()>> queue;
  std::vector<std::thread> threads;

  Pool(uint32_t concurrency, Limits limits, Lookup lookup)
      : budget(std::make_shared<Budget>(limits)), concurrency(concurrency), lookup(std::move(lookup)) {
    KJ_REQUIRE(concurrency && this->lookup, "invalid restore worker configuration");
    try {
      for (uint32_t n = 0; n < concurrency; ++n) threads.emplace_back([this] { run(); });
    } catch (...) {
      stop();
      throw;
    }
  }
  ~Pool() { stop(); }

  void stop() {
    {
      std::lock_guard guard(lock);
      stopping = true;
    }
    changed.notify_all();
    for (auto& worker: threads) worker.join();
  }

  void run() {
    for (;;) {
      std::unique_lock guard(lock);
      changed.wait(guard, [&] { return stopping || !queue.empty(); });
      if (queue.empty()) return;
      auto job = kj::mv(queue.front());
      queue.pop_front();
      guard.unlock();
      job();
    }
  }

  template <typename Result, typename Work>
  kj::Promise<Result> submit(Work work) {
    auto pair = kj::newPromiseAndCrossThreadFulfiller<Result>();
    {
      std::lock_guard guard(lock);
      if (active == concurrency) return KJ_EXCEPTION(OVERLOADED, "restore workers busy");
      queue.emplace_back([this, work = std::move(work), done = kj::mv(pair.fulfiller)]() mutable {
        auto current = [&] { return !stopping && done->isWaiting(); };
        Result result;
        auto failure = kj::runCatchingExceptions([&] {
          KJ_REQUIRE(current(), "cancelled restore job");
          result = work(current);
          KJ_REQUIRE(current(), "obsolete restore result");
        });
        // The next window can be submitted as soon as the writer gets
        // its answer. Cancellation alone never frees a live worker.
        {
          std::lock_guard guard(lock);
          --active;
        }
        KJ_IF_SOME(error, failure) {
          done->reject(kj::mv(error));
        } else {
          done->fulfill(std::move(result));
        }
      });
      ++active;
    }
    changed.notify_one();
    return kj::mv(pair.promise);
  }
};

RestoreWorkers::RestoreWorkers(uint32_t concurrency, Limits limits, Lookup lookup)
    : workers(std::make_shared<Pool>(concurrency, limits, std::move(lookup))) {}

RestoreWorkers::RestoreWorkers(uint32_t concurrency, Limits limits, ObjectStoreConfig config,
    std::filesystem::path scratch, uint64_t retentionMs)
    : RestoreWorkers(concurrency, limits, [config = std::move(config), scratch = std::move(scratch), retentionMs]
        (Database db, RestoreAddress requested, std::function<bool()> current, RestoreSize reserve) {
      return runRestoreLookup(config, scratch, std::move(db), std::move(requested),
          retentionMs, std::move(current), std::move(reserve));
    }) {}

ScheduleRestore RestoreWorkers::schedule(std::string tenantId) const {
  KJ_REQUIRE(!tenantId.empty(), "missing restore tenant");
  return [weak = std::weak_ptr(workers), tenant = std::move(tenantId)](
      Database source, RestoreAddress address) -> kj::Promise<RestoreSelection> {
    auto pool = weak.lock();
    if (!pool) return KJ_EXCEPTION(DISCONNECTED, "restore workers stopped");
    std::shared_ptr<Pool::Charge> reservation;
    KJ_IF_SOME(error, kj::runCatchingExceptions([&] {
      reservation = std::make_shared<Pool::Charge>(pool->budget, tenant);
    })) {
      return kj::mv(error);
    }
    return pool->submit<RestoreSelection>([owner = pool.get(), reservation = std::move(reservation),
        source = std::move(source), address = std::move(address)](auto current) mutable -> RestoreSelection {
      // Release a failed lookup before waking its caller.
      auto charge = std::move(reservation);
      auto selected = owner->lookup(std::move(source), std::move(address), current,
          [charge](uint64_t bytes) { charge->resize(bytes); });
      if (!selected) return {};
      auto& image = selected->image;
      charge->resize(uint64_t(image.pageSize) * image.pageCount, true);
      // Alias the file itself so a queued window or a copied snapshot
      // cannot keep the descriptor open without its reservation.
      auto held = std::make_shared<Pool::Retained>(std::move(charge), selected->file);
      auto file = std::shared_ptr<const kj::OwnFd>(held, held->file.get());
      return std::make_shared<const RestoreSnapshot>(
          RestoreSnapshot{selected->request, image, std::move(file), selected->unixMs, selected->lastFile});
    });
  };
}

kj::Promise<void> RestoreWorkers::stage(std::function<void()> work) const {
  return workers->submit<bool>([work = std::move(work)](auto) {
    work();
    return true;
  }).ignoreResult();
}

RestoreWindow RestoreWorkers::window() const {
  return [weak = std::weak_ptr(workers)](RestoreSelection image, uint32_t page) -> kj::Promise<std::string> {
    auto pool = weak.lock();
    if (!pool) return KJ_EXCEPTION(DISCONNECTED, "restore workers stopped");
    return pool->submit<std::string>([image = std::move(image), page](auto) {
      KJ_REQUIRE(bool(image), "missing restore image");
      return image->read(page);
    });
  };
}

}  // namespace coworkerd::data
