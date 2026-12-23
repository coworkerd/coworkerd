#include "lazy-open.h"
#include "upload-pruning.h"

#include <kj/debug.h>

#include <algorithm>
#include <bit>
#include <condition_variable>
#include <cstdio>
#include <cstring>
#include <list>
#include <map>
#include <mutex>
#include <set>
#include <thread>
#include <utility>

namespace coworkerd::data {
namespace {

struct Directory {
  ReadPlan plan;
  std::vector<ListedObject> objects;
};

void capacity(bool ok, const char* why) {
  if (!ok) kj::throwFatalException(storageFailure(kj::Exception::Type::OVERLOADED, kj::str(why)));
}

}  // namespace

// A worker owns all FILE operations, including creation and close.
// Serialize each tenant's jobs. A second worker can service a different
// tenant even during a slow spill. Only one block per capture is in flight.
struct OpenScratch::Impl {
  struct Stream {
    std::string tenant;
    std::FILE* file = nullptr;
    uint64_t charge = 0;
  };
  enum Op { APPEND, FIRST, NEXT, CLOSE };
  struct Job {
    std::shared_ptr<Stream> stream;
    Op op;
    std::string block;
    kj::Own<kj::CrossThreadPromiseFulfiller<std::string>> answer;
  };
  struct Account { uint64_t bytes = 0; bool busy = false; };
  const uint64_t limit, perTenant;
  Create create;
  std::mutex mutex;
  uint64_t used = 0;
  std::map<std::string, Account> tenants;
  std::list<Job> queue;
  std::condition_variable ready;
  bool stopping = false;
  std::thread first, second;

  Impl(uint64_t bytes, uint64_t tenant, Create create)
      : limit(bytes), perTenant(tenant), create(std::move(create)) {
    KJ_REQUIRE(tenant && tenant <= bytes / 2, "leave room for another tenant");
    first = std::thread([this] { run(); });
    try {
      second = std::thread([this] { run(); });
    } catch (...) {
      stop();
      throw;
    }
  }
  ~Impl() { stop(); }

  void stop() {
    {
      std::lock_guard lock(mutex);
      stopping = true;
    }
    ready.notify_all();
    first.join();
    if (second.joinable()) second.join();
  }

  void enqueue(Job job) {
    {
      std::lock_guard lock(mutex);
      auto& stream = *job.stream;
      if (job.op == APPEND) {
        // Charge before transferring the block to the worker. Round
        // each write up to a 64 KiB allocation unit including framing.
        constexpr uint64_t unit = 64 * 1024;
        uint64_t size = job.block.size() + sizeof(size_t);
        uint64_t charge = ((size + unit - 1) / unit) * unit;
        capacity(charge <= limit - used && charge <= perTenant, "opening scratch exhausted");
        auto& account = tenants[stream.tenant];
        capacity(charge <= perTenant - account.bytes, "tenant opening scratch exhausted");
        queue.push_back(std::move(job));
        account.bytes += charge;
        used += charge;
        stream.charge += charge;
      } else queue.push_back(std::move(job));
    }
    ready.notify_one();
  }

  kj::Promise<std::string> submit(std::shared_ptr<Stream> stream, Op op, std::string block = {}) {
    auto pair = kj::newPromiseAndCrossThreadFulfiller<std::string>();
    enqueue({std::move(stream), op, std::move(block), kj::mv(pair.fulfiller)});
    return kj::mv(pair.promise);
  }

  void io(Job& job) {
    auto& stream = *job.stream;
    auto& file = stream.file;
    if (job.op == CLOSE) {
      if (file) std::fclose(std::exchange(file, nullptr));
    } else if (job.op == APPEND) {
      if (!file) file = create ? create(stream.tenant) : std::tmpfile();
      size_t size = job.block.size();
      capacity(file && std::fwrite(&size, sizeof(size), 1, file) == 1 &&
          std::fwrite(job.block.data(), 1, size, file) == size, "cannot spool database listing");
      job.block.clear();
    } else {
      if (job.op == FIRST) capacity(::fseeko(file, 0, SEEK_SET) == 0, "cannot rewind database listing");
      size_t size;
      capacity(std::fread(&size, sizeof(size), 1, file) == 1 && size <= stream.charge,
          "missing listing block");
      job.block.resize(size);
      capacity(std::fread(job.block.data(), 1, size, file) == size, "short listing block");
    }
  }

  void run() {
    std::unique_lock lock(mutex);
    for (;;) {
      auto it = std::ranges::find_if(queue, [&](const Job& job) {
        return !tenants.at(job.stream->tenant).busy;
      });
      if (it == queue.end()) {
        if (stopping && queue.empty()) return;
        ready.wait(lock);
        continue;
      }
      Job job = std::move(*it);
      queue.erase(it);
      auto& slot = tenants.at(job.stream->tenant);
      slot.busy = true;
      lock.unlock();
      auto error = kj::runCatchingExceptions([&] { io(job); });
      lock.lock();
      slot.busy = false;
      if (job.op == CLOSE) {
        used -= job.stream->charge;
        slot.bytes -= job.stream->charge;
        if (!slot.bytes) tenants.erase(job.stream->tenant);
      }
      lock.unlock();
      ready.notify_all();
      if (job.answer) {
        KJ_IF_SOME(e, error) {
          job.answer->reject(kj::mv(e));
        } else job.answer->fulfill(std::move(job.block));
      }
      lock.lock();
    }
  }
};

OpenScratch::OpenScratch(uint64_t bytes, uint64_t perTenant, Create create)
    : impl(std::make_unique<Impl>(bytes, perTenant, std::move(create))) {}
OpenScratch::~OpenScratch() = default;
uint64_t OpenScratch::reserved() const {
  std::lock_guard lock(impl->mutex);
  return impl->used;
}

// Only the partial block and the selected window stay on the loop.
// Cancellation enqueues close behind any outstanding I/O. No job
// borrows a coroutine frame, store or holder.
class ListingCapture {
  using Pool = OpenScratch::Impl;
  struct Record {
    size_t name, tag;
    uint64_t size, modified, date;
  };
  Pool* pool = nullptr;
  std::shared_ptr<Pool::Stream> stream;
  std::string block;
  size_t blocks = 0;

public:
  ~ListingCapture() {
    if (stream && stream->charge) pool->enqueue({std::move(stream), Pool::CLOSE, {}, {}});
  }

  bool add(std::string_view name, const ListedObject& item) {
    Record r{name.size(), item.etag.size(), item.size, item.lastModifiedUnixMs, item.pageDateUnixMs};
    block.append(reinterpret_cast<const char*>(&r), sizeof(r));
    block.append(name);
    block.append(item.etag);
    return block.size() >= 512 * 1024;
  }

  kj::Promise<void> spill(OpenStore& store) {
    if (!stream) {
      auto space = store.listingSpace();
      KJ_REQUIRE(!space.tenantId.empty(), "missing opening tenant");
      pool = space.pool.impl.get();
      stream = std::make_shared<Pool::Stream>(Pool::Stream{std::move(space.tenantId)});
    }
    block = co_await pool->submit(stream, Pool::APPEND, std::move(block));
    ++blocks;
  }

  kj::Promise<void> close() {
    if (stream) co_await pool->submit(std::move(stream), Pool::CLOSE);
  }

  template <typename Live, typename Visit>
  kj::Promise<void> each(Live live, Visit visit) {
    for (size_t i = 0; i <= blocks; ++i) {
      std::string scratch;
      std::string_view bytes = block;
      if (i < blocks) {
        scratch = co_await pool->submit(stream, i ? Pool::NEXT : Pool::FIRST);
        live();
        bytes = scratch;
      }
      while (!bytes.empty()) {
        Record r;
        capacity(bytes.size() >= sizeof(r), "short listing record");
        std::memcpy(&r, bytes.data(), sizeof(r));
        bytes.remove_prefix(sizeof(r));
        capacity(r.name <= bytes.size() && r.tag <= bytes.size() - r.name, "short listing evidence");
        visit(bytes.substr(0, r.name), bytes.substr(r.name, r.tag), r.size, r.modified, r.date);
        bytes.remove_prefix(r.name + r.tag);
      }
    }
  }
};

namespace {

struct Attempt {
  OpenStore& store;
  LocalDatabase& local;
  Database db;
  Term term;
  Handoff handoff;
  const ReadRules& rules;
  const ltx::Codec& codec;
  const ltx::Checksums& sums;
  FirstOpen install;

  void live() const {
    KJ_REQUIRE(local.openAndLeased(term), "database open lost its grant");
  }

  kj::Promise<void> authority() const {
    live();
    if (db.number) {
      bool deleted = co_await store.facetDeleted({db, true});
      live();
      KJ_REQUIRE(!deleted, "facet permanently deleted");
    }
    bool current = co_await store.latest(term);
    live();
    KJ_REQUIRE(current, "database owner replaced");
  }

  // A gap among late old uploads cannot prevent re-sending an intent.
  // If that exact cut is absent, resolve only after the conditional PUT.
  kj::Promise<Directory> scan(std::optional<File> pending = {}) const {
    const auto prefix = databasePrefix(db);
    std::optional<uint64_t> previousGap;
    for (;;) {
      auto planner = rules.newPlanner();
      ListingCapture capture;
      std::string last;
      size_t sinceYield = 0;
      bool found = false;
      ListingProgress progress;
      std::string cursor;
      do {
        live();
        auto page = co_await store.list(db, std::move(cursor));
        live();
        progress.advance(page.nextToken);
        requireStorage(page.commonPrefixes.empty(), "grouped database listing");
        for (auto& item : page.objects) {
          requireStorage(item.key.starts_with(prefix), "foreign database key");
          auto name = std::string_view(item.key).substr(prefix.size());
          auto file = parseFileName(name);
          if (!file) continue;
          KJ_REQUIRE(file->term <= term, "newer database owner");
          requireStorage(last < name, "unordered database listing");
          last = name;
          if (pending && file->kind == File::CUT && file->term >= pending->term) {
            KJ_REQUIRE(*pending == *file, "different cut for this term");
            found = true;
          }
          planner->add({&name, 1});
          item.pageDateUnixMs = page.dateUnixMs;
          if (capture.add(name, item)) {
            co_await capture.spill(store);
            live();
          }
          if (++sinceYield == 4096) {
            co_await kj::yield();
            live();
            sinceYield = 0;
          }
        }
        cursor = std::move(page.nextToken);
      } while (!cursor.empty());
      if (pending && !found) {
        co_await capture.close();
        co_return Directory{};
      }
      while (planner->repeat()) {
        co_await capture.each([this] { live(); }, [&](std::string_view name, auto...) {
          planner->add({&name, 1});
        });
        live();
      }
      auto result = planner->finish();
      if (auto failure = std::get_if<ReadFailure>(&result)) {
        capacity(failure->reason != ReadFailure::LIMIT, "database history exceeds planning resources");
        // Decision 134. Only two consecutive complete walks stopping
        // at the same position prove a gap. The later witness may differ.
        // Nothing else survives the walk. Yield for the caller's deadline.
        if (failure->reason == ReadFailure::GAP && previousGap != failure->through) {
          previousGap = failure->through;
          co_await capture.close();
          co_await kj::yield();
          continue;
        }
        KJ_FAIL_REQUIRE("broken database history", unsigned(failure->reason), failure->through);
      }
      // Only retain evidence for the bounded replay window. Match a
      // sorted list of selected relative names in one sequential pass.
      auto plan = std::get<ReadPlan>(std::move(result));
      std::vector<std::string> wanted;
      if (plan.snapshot) wanted.push_back(fileName(*plan.snapshot));
      for (const auto& log : plan.logs) wanted.push_back(fileName(log));
      std::ranges::sort(wanted);
      std::vector<ListedObject> objects;
      if (!wanted.empty()) {
        co_await capture.each([this] { live(); }, [&](std::string_view name, std::string_view tag,
            uint64_t size, uint64_t modified, uint64_t date) {
          if (objects.size() < wanted.size() && wanted[objects.size()] == name)
            objects.push_back({prefix + std::string(name), modified, std::string(tag), size, date});
        });
        live();
        requireStorage(objects.size() == wanted.size(), "incomplete planned inputs");
      }
      co_await capture.close();
      live();
      co_return Directory{std::move(plan), std::move(objects)};
    }
  }

  kj::Promise<Directory> select(File& cut) const {
    live();
    auto sent = local.sentCut(term);
    auto answered = local.answeredCut();
    // Decision 120 binds the *sent* name to the whole uninterrupted
    // ownership. The current grant authorizes the retry, not a new name.
    if (handoff != Handoff::SAME_PROCESS) {
      if (sent && sent->term != term) sent.reset();
      if (answered && answered->term != term) answered.reset();
    }
    if (db.number && !sent && !answered) {
      auto decision = co_await store.beforeFirstCut();
      live();
      KJ_REQUIRE(decision == FacetOpening::MAY_CHOOSE_CUT, "facet closed before cut");
    }
    if (db.number && (sent || answered)) co_await authority();
    auto directory = co_await scan(sent);
    live();
    auto& plan = directory.plan;
  store.planned(directory.objects.size());
    auto head = plan.cutChain.empty() ? nullptr : &plan.cutChain.front();
    if (answered) {
      cut = *answered;
      KJ_REQUIRE(cut.kind == File::CUT && cut.term <= term && (!sent || *sent == cut),
          "inconsistent holder answer");
      KJ_REQUIRE((head && *head == cut) ||
          ((!head || head->term < cut.term) && plan.snapshot &&
              plan.snapshot->term >= cut.term && plan.snapshot->end >= cut.start),
          "lost opening boundary");
      co_return directory;
    }
    if (head && head->term == (sent ? sent->term : term)) {
      KJ_REQUIRE(!sent || *sent == *head, "conflicting opening cut");
      cut = *head;
      co_await authority();
      if (!sent) local.rememberCut(cut);
    } else {
      if (sent) {
        cut = *sent;
      } else {
        KJ_REQUIRE(plan.through != UINT64_MAX, "database position exhausted");
        auto next = plan.through + 1;
        cut = {File::CUT, next, next, term};
        for (const auto& prior : plan.cutChain) {
          if (prior.start < next) {
            cut.previousCut = prior.term;
            break;
          }
        }
      }
      KJ_REQUIRE(cut.kind == File::CUT && cut.term <= term, "foreign cut intent");
      co_await authority();
      if (!sent) local.rememberCut(cut);
      live();
      auto result = co_await store.createCutOnce({db, cut});
      live();
      requireStorage(result.created || result.status == 409 || result.status == 412,
          "uncertain cut creation");
      directory = {};  // release the provisional capture before the second LIST
      directory = co_await scan();
      requireStorage(!plan.cutChain.empty() && plan.cutChain.front() == cut, "opening cut unconfirmed");
      co_await authority();
    }
    live();
    local.acknowledgeCut(cut);
    co_return directory;
  }

  kj::Promise<std::optional<OpenedDatabase>> replay(std::set<std::string>& changed) const;
  kj::Promise<OpenedDatabase> run() const;
};

// Replay keeps one checksum per page. Only a serving open writes page bytes.
struct Image {
  const Attempt& a;
  std::set<std::string>& changedFiles;
  uint32_t size = 0;
  std::vector<uint64_t> slots;
  uint64_t through = 0, checksum = 0;

  // A retained checksum or a matching number alone is not evidence of
  // membership. Require the exact verified endpoint and its immutable
  // listing identity. A different merge/snapshot can force a full replay.
  kj::Promise<bool> recover(const ReadPlan& plan, const std::vector<ListedObject>& listing) {
    if (a.handoff != Handoff::PROCESS_RESTART) co_return false;
    auto record = a.local.recorded();
    if (!record) co_return false;
    const auto& [position, endpoint] = *record;
    // At zero there is no file to prove a local position (decision 119).
    if (!position.through || !endpoint || position.through > plan.through ||
        endpoint->key.database != a.db || endpoint->etag.empty()) co_return false;
    const auto& file = endpoint->key.file;
    if (file.term != position.term || file.end != position.through ||
        endpoint->checksum != position.checksum) co_return false;
    // scan() retained only selected inputs. This exact key lookup also
    // proves membership, even if a different merge covers the same end.
    auto name = key(FileKey{a.db, file});
    auto item = std::ranges::lower_bound(listing, name, {}, &ListedObject::key);
    if (item == listing.end() || item->key != name || item->etag != endpoint->etag ||
        !item->size || item->size != endpoint->bytes) co_return false;
    auto pin = co_await a.local.truncateAndVerify(position);
    a.live();
    if (!pin || !pin->pages || pin->pageSize != endpoint->pageSize ||
        pin->pageCount != endpoint->pageCount || pin->pageSize < 512 ||
        pin->pageSize > 65536 || !std::has_single_bit(pin->pageSize)) co_return false;

    // Rebuild every slot from the pin. A sidecar written before a swap
    // can have the right total and the wrong checksum for both pages.
    std::vector<uint64_t> rebuilt;
    auto lock = 0x40000000u / pin->pageSize + 1;
    auto total = a.sums.databaseChecksum(pin->pageSize, {});
    // At most 256 KiB of checksumming per turn, even if every fetch
    // completes synchronously. Include the lock slot in the page range.
    while (rebuilt.size() < pin->pageCount) {
      auto first = uint32_t(rebuilt.size()) + 1;
      auto count = std::min((256u * 1024) / pin->pageSize, pin->pageCount - first + 1);
      size_t end = rebuilt.size() + count;
      bool complete = true;
      co_await pin->pages(first, count, [&](uint32_t n, std::string_view bytes) {
        if (rebuilt.size() + 1 == lock) rebuilt.push_back(0);
        if (!complete || n != rebuilt.size() + 1 || n > end || bytes.size() != pin->pageSize) {
          complete = false;
          return;
        }
        auto sum = a.sums.pageChecksum(n, bytes);
        rebuilt.push_back(sum);
        total = a.sums.replacePage(total, 0, sum);
      });
      a.live();
      if (end == lock && rebuilt.size() + 1 == lock) rebuilt.push_back(0);
      if (!complete || rebuilt.size() != end) co_return false;
      if (end < pin->pageCount) {
        co_await kj::yield();
        a.live();
      }
    }
    if (total != position.checksum) co_return false;
    slots = std::move(rebuilt);
    size = pin->pageSize;
    through = position.through;
    checksum = position.checksum;
    co_return true;
  }

  kj::Promise<bool> apply(const File& file, const ListedObject& item) {
    const auto previous = checksum;
    uint32_t width = 0, last = 0;
    size_t changed = 0;
    auto page = [&](uint32_t n, std::string_view bytes) {
      a.live();
      if (!width) {
        KJ_REQUIRE(bytes.size() >= 512 && bytes.size() <= 65536 && std::has_single_bit(bytes.size()));
        width = bytes.size();
        if (size != width || file.start == 1) {
          slots.clear();
          checksum = a.sums.databaseChecksum(width, {});
        }
      }
      auto lock = 0x40000000u / width + 1;
      KJ_REQUIRE(n > last && n != lock && bytes.size() == width, "invalid page");
      if (n > slots.size()) {
        if (slots.size() + 1 == lock) slots.push_back(0);
        KJ_REQUIRE(n == slots.size() + 1, "missing new page");
        slots.push_back(0);
      }
      auto next = a.sums.pageChecksum(n, bytes);
      checksum = a.sums.replacePage(checksum, slots[n - 1], next);
      slots[n - 1] = next;
      if (a.install) a.local.stagePage(n, bytes);
      last = n;
      ++changed;
    };
    a.live();
    auto metadata = co_await a.store.read({a.db, file}, item, a.codec, page);
    a.live();
    if (!metadata) {
      // Reject mixed versions even on the last permitted attempt.
      // Give each selected key its own retry behind the same answer.
      if (a.install) a.local.reset();
      requireStorage(changedFiles.insert(item.key).second, "repeated file validator change");
      capacity(changedFiles.size() <= MAX_PLANNING_RECORDS + 1, "too many changing inputs");
      co_return false;
    }
    const auto& h = metadata->header;
    KJ_REQUIRE(h.first && h.first - 1 <= through && through < h.last &&
        h.first == file.start && h.last == file.end && h.pageSize >= 512 &&
        h.pageSize <= 65536 && std::has_single_bit(h.pageSize) && (!width || width == h.pageSize) &&
        last <= h.pageCount, "wrong LTX header");
    KJ_REQUIRE(file.start != 1 || h.preChecksum == 0, "wrong initial checksum");
    KJ_REQUIRE(file.start != through + 1 || h.preChecksum == previous, "wrong predecessor");
    auto lock = 0x40000000u / h.pageSize + 1;
    if (size != h.pageSize || file.start == 1) {
      KJ_REQUIRE(changed == h.pageCount - (h.pageCount >= lock), "incomplete replacement image");
    } else {
      KJ_REQUIRE(slots.size() >= h.pageCount ||
          (h.pageCount == lock && slots.size() == lock - 1), "missing resulting pages");
    }
    // A sparse update touches only overwritten and dropped slots. A
    // committed truncation to zero retains the LTX empty-set checksum.
    if (!h.pageCount) {
      checksum = a.sums.databaseChecksum(h.pageSize, {});
    } else {
      for (size_t i = h.pageCount; i < slots.size(); ++i) {
        if (i + 1 != lock) checksum = a.sums.replacePage(checksum, slots[i], 0);
      }
    }
    slots.resize(h.pageCount);
    size = h.pageSize;
    KJ_REQUIRE(checksum == metadata->trailer.postChecksum, "wrong resulting checksum");
    through = file.end;
    if (a.install) a.local.finishFile(size, h.pageCount);
    co_return true;
  }
};

kj::Promise<OpenedDatabase> Attempt::run() const {
  std::set<std::string> changed;
  for (;;) {
    auto opened = co_await replay(changed);
    if (opened) co_return *opened;
    co_await kj::yield();
  }
}

kj::Promise<std::optional<OpenedDatabase>> Attempt::replay(std::set<std::string>& changed) const {
  File cut{};
  auto directory = co_await select(cut);
  live();
  auto& plan = directory.plan;
  store.planned(directory.objects.size());
  Image image{*this, changed, 0, {}};
  if (install && changed.empty() && !co_await image.recover(plan, directory.objects)) local.reset();
  live();
  auto entry = [&](const File& file) -> const ListedObject& {
    auto name = key(FileKey{db, file});
    auto it = std::ranges::lower_bound(directory.objects, name, {}, &ListedObject::key);
    requireStorage(it != directory.objects.end() && it->key == name, "missing planned input");
    return *it;
  };
  std::vector<ListedObject> logs;
  if (plan.snapshot && plan.snapshot->end > image.through &&
      !co_await image.apply(*plan.snapshot, entry(*plan.snapshot))) co_return std::nullopt;
  for (const auto& log : plan.logs) {
    logs.push_back(entry(log));
    if (log.end > image.through && !co_await image.apply(log, logs.back())) co_return std::nullopt;
  }
  KJ_REQUIRE(image.through == plan.through, "incomplete replay");
  live();
  if (install) co_await local.checkpoint();
  co_await authority();
  live();
  const File* end = plan.logs.empty() ? (plan.snapshot ? &*plan.snapshot : nullptr) : &plan.logs.back();
  LocalPosition position{end ? end->term : Term{}, image.through, image.checksum};
  auto count = uint32_t(image.slots.size());
  if (install) {
    LocalCheckpoint saved{position, {}};
    if (end) {
      const auto& item = entry(*end);
      saved.endpoint = VerifiedEndpoint{{db, *end}, item.etag, item.size, image.checksum, image.size, count};
    }
    local.save(std::move(saved), {image.size, std::move(image.slots)});
    live();
    install(logs, plan);
    live();
    local.serve();
  }
  co_return OpenedDatabase{position, cut, image.size, count};
}

}  // namespace

uint64_t evictDatabases(std::span<const CachedDatabase> entries, uint64_t now, uint64_t idle,
    uint64_t budget) {
  uint64_t total = 0;
  for (const auto& entry : entries) {
    KJ_REQUIRE(entry.bytes <= UINT64_MAX - total, "cache size overflow");
    total += entry.bytes;
  }
  // The usual below-budget scan needs no scratch space. Only positive
  // sizes left after expiry can help with pressure.
  auto eligible = [&](const CachedDatabase& entry) {
    return entry.idleSinceMs && *entry.idleSinceMs <= now && entry.published == entry.last &&
        !entry.local.openingNow();
  };
  for (const auto& entry : entries) {
    if (eligible(entry) && now - *entry.idleSinceMs >= idle) {
      entry.local.evict();
      total -= entry.bytes;
    }
  }
  if (total > budget) {
    std::vector<const CachedDatabase*> candidates;
    for (const auto& entry : entries) {
      if (entry.bytes && eligible(entry) && now - *entry.idleSinceMs < idle)
        candidates.push_back(&entry);
    }
    std::ranges::sort(candidates, {}, &CachedDatabase::idleSinceMs);
    for (auto entry : candidates) {
      if (total <= budget) break;
      entry->local.evict();
      total -= entry->bytes;
    }
  }
  return total;
}

// The last waiter cancels the operation. The holder, not the promise,
// remembers the dispatched cut. Failed opens never poison later attempts.
struct Opening {
  Database db;
  Term term;
  bool serving;
  kj::ForkedPromise<OpenedDatabase> result{nullptr};

  static kj::Promise<OpenedDatabase> start(Attempt a, std::weak_ptr<Opening> mine) {
    // A late reply or cancellation must not clear the next grant's join.
    KJ_DEFER(if (mine.lock() == a.local.opening.lock()) a.local.opening.reset());
    co_await kj::evalLater([] {});
    co_return co_await a.run();
  }

  static kj::Promise<OpenedDatabase> join(Attempt a) {
    auto& slot = a.local.opening;
    if (auto current = slot.lock()) {
      KJ_REQUIRE(current->db == a.db, "different database in active slot");
      if (current->term == a.term) {
        if (!a.install || current->serving) return current->result.addBranch().attach(kj::mv(current));
        return current->result.addBranch().then([a = std::move(a)](OpenedDatabase) mutable {
          return join(std::move(a));
        }).attach(kj::mv(current));
      }
      // The holder keeps its cut intent. A newer live grant starts a
      // fresh join even while old callers are awaiting their replies.
      KJ_REQUIRE(a.term > current->term && !a.local.openAndLeased(current->term),
          "competing opening grants");
      a.live();
    }
    auto shared = std::make_shared<Opening>();
    shared->db = a.db;
    shared->term = a.term;
    shared->serving = bool(a.install);
    slot = shared;
    shared->result = start(std::move(a), shared).fork();
    return shared->result.addBranch().attach(kj::mv(shared));
  }
};

kj::Promise<LocalPosition> openDatabase(OpenStore& store, LocalDatabase& local, Database db,
    Term term, Handoff handoff, const ReadRules& rules, const ltx::Codec& codec, FirstOpen install,
    const ltx::Checksums& sums) {
  KJ_REQUIRE(bool(install), "missing uploader callback");
  return Opening::join({store, local, std::move(db), term, handoff, rules, codec, sums, std::move(install)})
      .then([](OpenedDatabase opened) { return opened.position; });
}

kj::Promise<OpenedDatabase> measureDatabase(OpenStore& store, LocalDatabase& local, Database db,
    Term term, Handoff handoff, const ReadRules& rules, const ltx::Codec& codec, const ltx::Checksums& sums) {
  return Opening::join({store, local, std::move(db), term, handoff, rules, codec, sums, {}});
}

}  // namespace coworkerd::data
