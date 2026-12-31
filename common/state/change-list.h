#pragma once

#include "keys.h"
#include "object-store.h"

#include <kj/async.h>

#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

// docs/bucket-format.md §§4, 6.1, 7.1. The reserved writer preserves the
// existing key and deployment receipt format. Manifest writer ids stay unique.
namespace coworkerd::state {

inline constexpr char GLOBAL_WRITER[] = "0000000000000000";
inline constexpr uint64_t CHANGE_RETENTION_MS = 24ull * 60 * 60 * 1000;

using Cursor = std::map<std::string, uint64_t>;  // writer -> last consumed
// Policy for a disposable hint. The combined count covers all three
// collections, including a deployment that updates multiple tenants.
inline constexpr size_t MAX_CHANGE_ITEMS = 4096;
inline constexpr size_t MAX_CHANGE_BYTES = 2 * 1024 * 1024;
struct Change {
  std::map<std::string, uint64_t> revisions;
  std::vector<std::string> deletedNamespaces, claimedHostnames;
  bool operator==(const Change&) const = default;
};
std::string encodeChange(const Change&);
std::optional<Change> decodeChange(std::string_view);
struct Changes {
  Cursor through;
  std::vector<Change> entries;
  bool recheckLoaded = false;
  // entryKeys[i] names the exact source of entries[i]. A writer's
  // upper bound in through cannot identify what another writer changed.
  std::vector<ChangeKey> entryKeys{};
  // Only a complete discovery authorizes retirement. An engaged empty
  // map means no writers remain. These heads are never acknowledgements.
  std::optional<Cursor> observedHeads{};
  // With recheckLoaded: the periodic check is due and no entry was lost.
  // What is in memory goes on until the check has found something else.
  bool routine = false;
};

struct ChangeWindow {
  Cursor first, heads;  // inclusive, from the same paged walk when available
};

// A fake loses entries, adds writers while a load is pending and expires
// history. Discover writers periodically by paged listing. Read entries by
// exact name. Report the cursor only after applying the corresponding changes.
class ChangeStore {
public:
  virtual ~ChangeStore() = default;
  // For a local writer resuming its own immutable publication. Positions
  // are dispatched without gaps and leave unresolved only on confirmation.
  // This says nothing about bytes supplied by another caller or writer.
  virtual kj::Promise<void> publish(ChangeKey& at, Change change);
  virtual bool locallyConfirmed(const ChangeKey& at) const {
    auto it = dispatched.find(at.writer);
    return at.sequence && it != dispatched.end() && at.sequence <= it->second.high &&
        !it->second.unresolved.contains(at.sequence);
  }
  virtual kj::Promise<bool> createOnce(ChangeKey, Change) = 0;
  virtual kj::Promise<std::optional<Change>> read(ChangeKey) = 0;
  // Runs once a notice is confirmed in the bucket.
  std::function<kj::Promise<void>()> published = {};
  // Typed fakes can use read(). A bucket supplies the original bytes
  // for exact read-back. Unknown versions and sizes outside the local
  // policy need gap recovery, independently of missing or failed GETs.
  // So does a version that is not a positive integer, which is also
  // damaged: a faulty writer to log and count.
  struct Hint {
    std::optional<Change> change;
    bool unsupported = false;
    std::optional<std::string> bytes{};
    bool damaged = false;
  };
  virtual kj::Promise<Hint> lookup(ChangeKey at) {
    co_return Hint{co_await read(std::move(at))};
  }
  virtual kj::Promise<Cursor> heads() = 0;
  // Discover new writers and expired prefixes in the background. Read a
  // newly discovered writer from its first retained entry, inclusively.
  virtual kj::Promise<Cursor> firstKept() = 0;
  virtual kj::Promise<ChangeWindow> discover() {
    auto first = co_await firstKept();
    co_return ChangeWindow{std::move(first), co_await heads()};
  }
  // One discovery driver per store. A partial walk never supplies
  // writer membership. A new reader starts with a fresh store or heads().
  virtual kj::Promise<std::optional<ChangeWindow>> discoverStep() {
    co_return co_await discover();
  }

private:
  friend class ChangeWriter;
  friend kj::Promise<void> appendChange(ChangeStore&, ChangeKey, Change);
  friend kj::Promise<Cursor> startAtHeads(ChangeStore&);
  friend kj::Promise<Changes> advance(ChangeStore&, Cursor, uint32_t);
  // Only locally publishing writers, never the writers seen in a listing.
  struct Publications {
    uint64_t high = 0;
    // A serial writer may lose the fork notification after dispatch
    // succeeds. Keep one receipt until the next position is allocated.
    std::string confirmedDigest;
    struct Attempt {
      std::string digest;
      bool possiblySent = false;
      std::weak_ptr<kj::ForkedPromise<void>> active;
    };
    std::map<uint64_t, Attempt> unresolved;
    void confirm(uint64_t sequence);
  };
  kj::Promise<void> dispatch(ChangeKey, Change, std::string bytes);
  std::map<std::string, Publications> dispatched;
  ChangeWindow previous;
  std::string lastProbe;
};

// Flat pages in key order. A failed GET must reject, only absence gives
// nullopt. Each create is conditional and each remove is sent once.
class ChangeBucket {
public:
  virtual ~ChangeBucket() = default;
  virtual uint64_t storeTime() const { return 0; }
  virtual kj::Promise<bool> createOnce(std::string name, std::string bytes) = 0;
  virtual kj::Promise<std::optional<std::string>> read(std::string name) = 0;
  // Map startAfter to ObjectStore::listPage's last parameter. It is an
  // exclusive key for a new ordered search, never a continuation token.
  virtual kj::Promise<ObjectListingPage> listPage(std::string prefix, uint32_t limit,
      std::string token, std::string startAfter) = 0;
  virtual kj::Promise<void> remove(std::string name) = 0;
};

class PagedChangeStore: public ChangeStore {
public:
  // At 1,000 keys/page, 8,000 entries from a busy writer can fill
  // eight pages. Seek its tail for discovery and let the next prune
  // take the next expired prefix. A discovery tick counts seeks too.
  PagedChangeStore(ChangeBucket&, uint32_t pageSize, uint32_t pagesPerPoll = 8);
  ~PagedChangeStore() override;
  kj::Promise<bool> createOnce(ChangeKey, Change) override;
  kj::Promise<std::optional<Change>> read(ChangeKey) override;
  kj::Promise<Hint> lookup(ChangeKey) override;
  kj::Promise<Cursor> heads() override;
  kj::Promise<Cursor> firstKept() override;
  kj::Promise<ChangeWindow> discover() override;
  kj::Promise<std::optional<ChangeWindow>> discoverStep() override;
  // Across all pages, stop each writer's prefix on the first unexpired
  // entry or missing clock. A pass bounds work per writer too. The
  // next pass can continue a longer expired prefix from its new first key.
  kj::Promise<void> prune(uint64_t keepMs);
  // Damaged entries read so far, each also logged with its key.
  uint64_t damagedEntries() const { return damaged; }

protected:
  kj::Promise<Cursor> streamHeads(std::string prefix, std::string after, uint64_t* sampled = nullptr);

private:
  ChangeBucket& bucket;
  uint32_t pageSize, pagesPerPoll;
  uint64_t damaged = 0;
  struct Scan;
  std::unique_ptr<Scan> scan;
  kj::Promise<bool> nextPage(Scan&);
};

// One shared stream per bucket. Only a confirmed conditional create chooses
// a position. Each concurrent publisher holds just a hint of the tail.
class GlobalChangeLog final: public PagedChangeStore {
public:
  explicit GlobalChangeLog(ChangeBucket& bucket): PagedChangeStore(bucket, 1000), io(bucket) {}
  kj::Promise<void> publish(ChangeKey& at, Change change) override;
  bool locallyConfirmed(const ChangeKey& at) const override {
    return at.writer == GLOBAL_WRITER && at.sequence != 0;
  }
  kj::Promise<Cursor> heads() override;
  kj::Promise<void> prune(uint64_t keepMs);

  // Both warm startup and live polling stream exact keys until NoSuchKey.
  // The batch bound limits scratch memory, never the size of the backlog.
  struct Batch {
    Changes changes;
    bool caughtUp = false;
    std::optional<kj::Exception> failure;
  };
  kj::Promise<Batch> readBatch(Cursor cursor, uint32_t limit);

private:
  ChangeBucket& io;
  std::optional<uint64_t> tail;
  uint64_t sampled = 0;
  kj::Promise<void> append(ChangeKey& at, std::string bytes);
};

// Pass the first key to the tenant store. Reserve each subsequent key
// once, after confirming every fact it announces, at first dispatch.
// Concurrent retries of one position share the same dispatch and result.
// A retry keeps the same key and exact bytes. Include only hostnames
// whose conditional claim was confirmed.
ChangeKey newChangeWriter();
// Allocate only for a new publication. Retries keep the returned key.
ChangeKey takeChangePosition(ChangeKey& next);
kj::Promise<void> appendChange(ChangeStore&, ChangeKey, Change);

// A serial publisher for callers without their own publication record.
// Each append is a new publication, even if its body repeats. Resolve a
// prior uncertain position first. Only retryPending resumes the same call.
class ChangeWriter {
public:
  explicit ChangeWriter(ChangeStore&);
  KJ_DISALLOW_COPY_AND_MOVE(ChangeWriter);
  kj::Promise<ChangeKey> append(Change);
  kj::Promise<ChangeKey> retryPending();
  kj::Promise<ChangeKey> announceClaim(std::string hostname, kj::Promise<bool> confirmed);

private:
  ChangeStore& store;
  kj::Promise<ChangeKey> finish();
  ChangeKey next;
  std::optional<Change> pending;
  bool busy = false;
};

// Start at the heads without replay. Capture the cursor before the first
// read of a tenant. Count in-flight loads as loaded. On a gap, recheck
// all loaded tenants and resume at the new heads. A periodic recheck also
// covers a missing last entry. Invalidate both hostname hits and misses.
kj::Promise<Cursor> startAtHeads(ChangeStore&);
kj::Promise<Changes> advance(ChangeStore&, Cursor, uint32_t maxEntries);

// Drive one background poll at a time on the catalog's event loop.
// Defer a timer that fires mid-poll. Concurrent first requests for
// one tenant must share a load, including while a refresh is pending.
// Refresh has the TenantCatalog::refresh contract. It acts on namespace
// deletions and both kinds of hostname result, reloads only resident or
// loading tenants and rejects on incomplete application. No request lists
// writers. The caller chooses the discovery and full recheck ticks.
// When a recheck is due, only that refresh carries the writer set.
// A failed recheck keeps its discovery until a newer complete walk.
// Never retire writers from through or an absent observedHeads.
class ChangeReader {
public:
  using Refresh = std::function<kj::Promise<void>(Changes)>;
  ChangeReader(ChangeStore&, Cursor start, Refresh);
  KJ_DISALLOW_COPY_AND_MOVE(ChangeReader);
  kj::Promise<void> poll(uint32_t maxEntries, bool discover, bool recheck);
  kj::Promise<void> consume(GlobalChangeLog& log, uint32_t maxEntries);
  kj::Promise<void> reset(Cursor heads);
  const Cursor& applied() const { return cursor; }
  // What the last poll established, also after it threw.
  // A walk over the writers can take several polls. Ended: this poll
  // finished or discarded it, the next one starts anew. Complete: it
  // finished, every entry up to the heads it found was read by name and
  // applied, and nothing is outstanding. A gap is never complete. The
  // recheck that recovers from it reads loaded tenants only, so what the
  // lost entries said about anybody else stays unknown. Missed: an entry
  // was gone, unreadable or of an unknown kind. A request that failed is
  // repeated and misses nothing.
  struct Reach { bool ended = false, complete = false, missed = false; };
  const Reach& reach() const { return reached; }
  // After a partial failure the successful writers are already visible.
  // Retry failed writers on idle or full recheck ticks. New work for a
  // healthy writer does not wait behind those retries.
  std::optional<Changes> pending() const;

  // For a first load outside the catalog's own load fence. Stage from a
  // captured cursor, discarding the result if a refresh raced this read.
  // Only publish the final result, before acknowledging the batch.
  // Share one load per id. A null revision means proved absence.
  struct Staged {
    std::optional<uint64_t> revision;
    std::function<void()> publish;
  };
  using Stage = std::function<kj::Promise<Staged>(Cursor)>;
  kj::Promise<void> load(std::string tenantId, Stage);

private:
  struct Loading {
    bool dirty = false;
    uint64_t floor = 0;
    kj::Own<kj::PromiseFulfiller<void>> done;
  };
  ChangeStore& store;
  Cursor cursor;
  Refresh refresh;
  void invalidate(const Change*);
  kj::Promise<void> apply(Changes);
  std::map<std::string, Changes> outstanding;
  bool recheckPending = false, recheckHasDiscovery = false;
  std::map<std::string, Loading> loading;
  ChangeWindow known;
  std::string lastWriter, lastRetry;
  bool polling = false;
  Reach reached;
};

}  // namespace coworkerd::state
