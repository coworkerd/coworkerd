#include "partner-log.h"
#include "support.h"

#include <kj/debug.h>
#include <kj/vector.h>

#include <algorithm>
#include <bit>
#include <exception>
#include <list>
#include <map>
#include <set>
#include <span>
#include <tuple>

namespace coworkerd::data {
namespace {

using Append = rpc::Append::Reader;

struct StreamId {
  Database database;
  uint32_t shard;
  Term term;

  auto fields() const {
    // Keep all live streams of a shard term adjacent for settlement.
    return std::tie(database.object.namespaceId, shard, term, database.object.objectId, database.number);
  }
  bool operator<(const StreamId& other) const { return fields() < other.fields(); }

  Shard scope() const { return {database.object.namespaceId, shard}; }
  PartnerPosition position(uint64_t through) const { return {database, shard, term, through}; }
};

StreamId identify(rpc::Position::Reader pos) {
  auto shard = pos.getShard();
  auto db = pos.getDatabase();
  auto ns = shard.getNamespaceId();
  auto object = db.getObjectId();
  return {{{{ns.begin(), ns.size()}, {object.begin(), object.size()}}, db.getNumber()},
      shard.getShard(), shard.getTerm()};
}

bool validId(std::string_view id) {
  return id.size() == 64 && id.find_first_not_of("0123456789abcdef") == std::string_view::npos;
}

struct Metadata {
  int64_t time;
  uint64_t pre, post;
  uint32_t pageSize;
  bool prefixInBucket;
  bool operator==(const Metadata&) const = default;
};

Metadata metadata(Append part) {
  return {part.getUnixMs(), part.getPreChecksum(), part.getPostChecksum(), part.getPageSize(), part.getPrefixInBucket()};
}

std::string_view bytes(Append part) {
  auto data = part.getFrames();
  return {reinterpret_cast<const char*>(data.begin()), data.size()};
}

// An original import and its retry share the same two slots even
// across changes of term. Keep only databases with live reservations.
using Slots = std::map<std::tuple<std::string, std::string, uint32_t>, unsigned>;

struct Budget {
  uint32_t count = 0;
  uint64_t bytes = 0;
};

// Move with the payload, including when ownership passes from a sink
// to a disk task. The budget outlives the streams and their tasks.
struct Charge {
  Budget* budget;
  uint64_t bytes;

  Charge(Budget& b, uint64_t size): budget(&b), bytes(size) {
    ++budget->count;
    budget->bytes += bytes;
  }
  Charge(Charge&& other) noexcept: budget(std::exchange(other.budget, nullptr)), bytes(other.bytes) {}
  ~Charge() {
    if (budget) {
      --budget->count;
      budget->bytes -= bytes;
    }
  }
};

// Only the stream ID and its operation wait for a slot. No WAL or
// encoded bytes are staged until an earlier publisher releases one.
struct UploadSlots {
  uint32_t available;
  std::list<kj::Own<kj::PromiseFulfiller<void>>> scans;

  explicit UploadSlots(uint32_t count): available(count) {
    KJ_REQUIRE(count > 0, "partner upload concurrency must be positive");
  }

  // A scan between pages has no queue entry to receive a handoff.
  kj::Promise<void> waitForSlot() {
    auto pair = kj::newPromiseAndFulfiller<void>();
    auto it = scans.insert(scans.end(), kj::mv(pair.fulfiller));
    return pair.promise.attach(kj::defer([this, it] { scans.erase(it); }));
  }

  void wakeScan() {
    if (!available) return;
    for (auto& scan : scans) {
      if (scan->isWaiting()) {
        scan->fulfill();
        return;
      }
    }
  }
};

struct Waiter {
  const StreamId& id;
  bool finish, closed;
  kj::Own<kj::PromiseFulfiller<UploadSlots*>> wake;
};
using Queue = std::list<Waiter>;

struct Partial {
  Metadata meta;
  uint64_t number, total, lastPiece;
  Slots::iterator slots;
  Charge charge;
  std::string frames;
};

uint32_t bigEndian(const char* p) {
  auto b = reinterpret_cast<const uint8_t*>(p);
  return uint32_t(b[0]) << 24 | uint32_t(b[1]) << 16 | uint32_t(b[2]) << 8 | b[3];
}

// Only page images and the final database size contribute to a commit.
// A retry can have different WAL salts, checksums and superseded frames.
struct Changes {
  uint32_t count = 0;
  std::map<uint32_t, std::string_view> pages;
  bool operator==(const Changes&) const = default;
};

std::optional<Changes> decode(uint32_t pageSize, std::string_view frames) {
  Changes result;
  if (pageSize < 512 || pageSize > 65536 || !std::has_single_bit(pageSize)) return {};
  size_t stride = 24 + pageSize;
  if (frames.empty() || frames.size() % stride) return {};
  while (!frames.empty()) {
    auto page = bigEndian(frames.data());
    result.count = bigEndian(frames.data() + 4);
    if (!page || page == 0x40000000u / pageSize + 1 || (result.count != 0) != (frames.size() == stride)) return {};
    result.pages[page] = frames.substr(24, pageSize);
    frames.remove_prefix(stride);
  }
  result.pages.erase(result.pages.upper_bound(result.count), result.pages.end());
  return result;
}

bool completeImage(const Changes& changes, uint32_t pageSize) {
  auto lockPage = 0x40000000u / pageSize + 1;
  return changes.pages.size() == changes.count - (changes.count >= lockPage);
}

struct Writing {
  Charge charge;
  Commit commit;
  kj::ForkedPromise<PartnerReply> reply;
  std::shared_ptr<uint32_t> waiters;
};

struct Prefix {
  uint64_t through = 0;
  uint64_t bucket = 0;
  std::optional<uint64_t> uploadedChecksum;
  std::optional<uint32_t> uploadedPageSize;

  // The boundary and its checksum refer to the same commit. A delayed
  // completion can supply missing evidence but cannot rewind either.
  void covered(uint64_t n, std::optional<uint64_t> checksum, std::optional<uint32_t> size = {}) {
    if (n < bucket) return;
    if (n == bucket) {
      if (!checksum) checksum = uploadedChecksum;
      if (!size) size = uploadedPageSize;
      KJ_REQUIRE(!uploadedChecksum || uploadedChecksum == checksum, "broken partner chain");
      KJ_REQUIRE(!uploadedPageSize || uploadedPageSize == size, "broken partner layout");
    }
    bucket = n;
    uploadedChecksum = checksum;
    uploadedPageSize = size;
    through = std::max(through, n);
  }
};

struct Stream: Prefix {
  // Highest record ever admitted to disk work, even if a barrier later
  // fenced it unsaved. Settlement must reach it (§6.1). Kept across
  // eviction (release()) while it exceeds the durable position.
  uint64_t admitted = 0;
  std::map<PartnerAttempt*, Partial> parts;
  std::map<uint64_t, Writing> writing;
  kj::Canceler pendingWrites;
  // A marked facet settles instead of publishing and stays closed (§4.1).
  bool superseded = false;
  bool deleted = false, needsDiscard = false, facetMarked = false;
  // A worker may own a copy after the flush wait ends. Keep its
  // reservation, including across failed discard retries.
  std::map<uint64_t, Charge> workerCharges;
  std::optional<kj::ForkedPromise<void>> settling;
  std::optional<kj::ForkedPromise<void>> uploading;
  std::optional<kj::ForkedPromise<void>> trimming;
  std::optional<kj::ForkedPromise<void>> discarding;
  // Only the first scan queues. Further scans can lend their pool to
  // this entry and share its result, including independent owner proof.
  std::optional<Queue::iterator> waiting;
  bool readingMark = false;
  kj::Own<kj::PromiseFulfiller<void>> proof;
  kj::ForkedPromise<void> proven{nullptr};
  unsigned users = 0;
  uint64_t target = 0;
  uint64_t notified = 0;
  std::optional<std::pair<uint64_t, uint64_t>> queuedNotice;  // position, receipt time
  Prefix published;
  // Coverage reaching this record ends its predecessor read early.
  uint64_t verifying = 0;
  std::string capture;
  std::optional<std::pair<uint64_t, uint64_t>> original;
  kj::Own<kj::PromiseFulfiller<void>> bypass;

  void covered(uint64_t n, std::optional<uint64_t> checksum, std::optional<uint32_t> size = {}) {
    Prefix::covered(n, checksum, size);
    if (bypass && bucket >= verifying) {
      bypass->fulfill();
      bypass = nullptr;
    }
  }

  void observe(const PartnerRecovery& row, bool independent = true) {
    covered(row.uploadedThrough, row.uploadedChecksum, row.uploadedPageSize);
    notified = std::max(notified, row.notifiedThrough);
    through = std::max(through, row.durable.through);
    admitted = std::max({admitted, row.durable.through, row.closedThrough.value_or(0)});
    if (row.closedThrough || row.settledThrough) deleted = facetMarked = true;
    // An owner notice can prove publication, never settlement of a
    // deleted facet. The visit must still join its disk operation.
    if (independent && !deleted && !readingMark && proof.get() && bucket >= target) {
      proof->fulfill();
      proof = nullptr;
    }
  }

  PartnerReply reply(const StreamId& id, uint64_t number) const {
    if (number > through) return {PartnerReply::PENDING, {}};
    return {PartnerReply::FLUSHED, id.position(through)};
  }
};

using Fence = std::tuple<std::string, uint32_t, Term>;
Fence fence(const Shard& shard, Term term) { return {shard.namespaceId, shard.number, term}; }

}  // namespace

struct PartnerLog::State final: kj::TaskSet::ErrorHandler {
  std::string nodeId;
  PartnerIO& io;
  uint64_t interval, limit;
  const ltx::Codec& codec;
  PartnerLimits limits;
  Slots slots;
  Budget retained;
  UploadSlots recoveryUploads{limits.recoveryUploads}, finishUploads{limits.finishUploads};
  std::optional<kj::ForkedPromise<void>> scanning;
  Queue queue;
  uint64_t queuedUploads = 0, slotHandoffs = 0, termOver = 0;
  using Checks = std::list<kj::ForkedPromise<void>>;
  Checks checking;
  struct Window;
  std::list<Window*> completedScans;
  std::optional<uint64_t> pendingTime;
  bool pendingPressure = false;
  UploadSlots backgroundDiscards{PAGE};
  std::map<StreamId, Stream> streams;
  // Negative only. A hit may postpone replay, never authorize removal.
  std::map<StreamId, std::string> inconclusive;
  uint64_t settlementVisits = 0;
  size_t pendingDiscards = 0;
  std::set<Fence> closing, unfinished;
  std::optional<Fence> lastRetry, lastUploadRetry;
  std::string departureCursor;
  std::map<Fence, kj::ForkedPromise<void>> finishing;
  std::map<Fence, kj::ForkedPromise<void>> completing;
  bool stopping = false;
  bool drainRequested = false;
  std::optional<kj::ForkedPromise<void>> leaving;
  bool pressureActive = false;
  bool pressureAgain = false;
  // Mark reads in flight per exact database, and whether one of them
  // found the mark (§2.1).
  using MarkKey = std::tuple<std::string, std::string, uint32_t>;
  static MarkKey markKey(const Database& d) { return {d.object.namespaceId, d.object.objectId, d.number}; }
  std::map<MarkKey, std::pair<unsigned, bool>> markReads;
  // Durable §6.1: after a restart each holder verifies the exact mark. A
  // closure interrupted before it was durable leaves no field behind, so
  // a facet stream held at startup admits and answers nothing until this
  // life has read its mark. Listed at the first facet append; only shrinks.
  std::optional<std::map<MarkKey, std::set<StreamId>>> unverified;
  std::set<StreamId> verifying;
  // Facet streams trimmed before the list was built; merged into it.
  std::map<MarkKey, std::set<StreamId>> trimmedHeld;
  // A queued reply may be consumed after the log was destroyed.
  struct Epoch { PartnerIO& io; State& state; };
  std::shared_ptr<Epoch> epoch = std::make_shared<Epoch>(io, *this);
  kj::TaskSet tasks{*this};
  kj::Canceler canceler;

  ~State() { stopping = true; }
  void taskFailed(kj::Exception&& error) override { KJ_LOG(ERROR, error); }

  State(std::string nodeId, PartnerIO& io, uint64_t interval, uint64_t limit, const ltx::Codec& codec, PartnerLimits limits)
      : nodeId(std::move(nodeId)), io(io), interval(interval), limit(limit), codec(codec), limits(limits) {}

  // The disk owns the term's database list. Only streams with outstanding
  // work need memory between pages. The first tick after restart treats
  // recovered frames without a clock sample as due.
  static constexpr uint32_t PAGE = 32;

  PartnerNamespace checkedNamespace(std::string_view ns) const {
    auto state = io.namespaceState(ns);
    KJ_REQUIRE(state.status != PartnerNamespace::UNVERIFIED, "unverified namespace");
    return state;
  }

  bool live(std::string_view ns) const {
    return checkedNamespace(ns).status == PartnerNamespace::REGISTERED;
  }

  static bool placed(const Database& database, uint32_t shard, uint32_t count) {
    return count && validId(database.object.objectId) && shardOf(database.object.objectId, count) == shard;
  }

  bool placed(const Database& database, uint32_t shard) const {
    auto& ns = database.object.namespaceId;
    if (!validId(ns)) return false;
    auto state = checkedNamespace(ns);
    return state.status == PartnerNamespace::REGISTERED && placed(database, shard, state.shardCount);
  }

  Commit read(const StreamId& id, uint64_t n) {
    auto c = io.readCommit(id.position(n));
    KJ_REQUIRE(c.database == id.database && c.term == id.term && c.shard == id.shard && c.number == n,
        "incomplete partner replay");
    return c;
  }

  // Cache only active operations. A failed flush can have reached disk
  // even when another operation still holds this stream in memory.
  using Entry = std::pair<const StreamId, Stream>;
  Entry& load(StreamId key, const PartnerRecovery* recovery) {
    if (recovery) {
      auto& pos = recovery->durable;
      KJ_REQUIRE(pos.database == key.database && pos.term == key.term && pos.shard == key.shard);
      KJ_REQUIRE(recovery->notifiedThrough <= recovery->uploadedThrough &&
          recovery->uploadedThrough <= pos.through);
    }
    auto& entry = *streams.try_emplace(std::move(key)).first;
    if (recovery) {
      entry.second.observe(*recovery);
      // A fresh lookup can see a durable trim before its reply. End
      // covered attempts here even if this notice needs no more I/O.
      discardThrough(entry.second, std::max(entry.second.bucket, entry.second.published.bucket));
    }
    return entry;
  }

  Entry& lookup(StreamId key) {
    auto recovery = io.lookup(key.position(0));
    return load(std::move(key), recovery ? &*recovery : nullptr);
  }

  bool full(uint64_t total) const {
    return retained.count >= limits.assemblyCount || total > limits.assemblyBytes - retained.bytes;
  }

  void releaseSlot(Slots::iterator slot) {
    if (--slot->second == 0) slots.erase(slot);
  }

  void discard(Stream& stream, PartnerAttempt* attempt) {
    auto it = stream.parts.find(attempt);
    if (it == stream.parts.end()) return;
    attempt->release = nullptr;
    releaseSlot(it->second.slots);
    stream.parts.erase(it);
  }

  void discardThrough(Stream& stream, uint64_t n) {
    for (auto it = stream.parts.begin(); it != stream.parts.end();) {
      auto& [attempt, part] = *it++;
      if (part.number <= n) discard(stream, attempt);
    }
  }

  // A disk worker can own a copy before there is any recovery row.
  // Keep its write visible to settlement until the disk has fenced it.
  // A marked facet stays in memory, closed, until its settlement is durable.
  kj::Promise<void> retire(const StreamId& id, Stream& stream) {
    KJ_DEFER(stream.discarding.reset(); release(id, stream));
    stream.deleted = true;
    discardThrough(stream, UINT64_MAX);
    if ((!stream.writing.empty() || !stream.workerCharges.empty() || stream.facetMarked) &&
        !stream.needsDiscard) {
      stream.needsDiscard = true;
      ++pendingDiscards;
    }
    // Namespace deletion forgets the stream (§10). A deleted facet keeps
    // its row as evidence of possible exposure, settled through the last
    // admitted record (§4.1). The closure is durable before any other
    // step, so a restart in the middle keeps the stream closed (§6.1).
    // Namespace deletion during either step still reclaims everything.
    auto& ns = id.database.object.namespaceId;
    if (stream.facetMarked && live(ns)) {
      auto bound = std::max(stream.admitted, stream.through);
      co_await io.closeDeleted(id.position(bound));
      forgetUnverified(id);
      if (live(ns)) co_await io.settleDeleted(id.position(bound));
    }
    if (!stream.facetMarked || !live(ns)) co_await io.discardDeleted(id.position(0));
    stream.workerCharges.clear();
    if (std::exchange(stream.needsDiscard, false)) --pendingDiscards;
    stream.pendingWrites.cancel("deleted database");
    removeWaiter(stream);
  }

  // Durable §4.1: a confirmed facet mark settles the stream instead of
  // publishing it. Retry until the settlement is durable.
  kj::Promise<void> settleFacet(const StreamId& id, Stream& stream) {
    stream.facetMarked = true;
    if (!stream.needsDiscard) {
      stream.needsDiscard = true;
      ++pendingDiscards;
    }
    return discardDeleted(id.position(0));
  }

  // Durable §2.1: the mark is permanent and belongs to one exact
  // database. A negative reply still in flight when any read of that
  // database, under any term, found the mark counts as found.
  kj::Promise<bool> facetMark(Database database) {
    auto key = markKey(database);
    ++markReads[key].first;
    KJ_DEFER({
      auto it = markReads.find(key);
      if (--it->second.first == 0) markReads.erase(it);
    });
    auto marked = co_await io.facetDeleted(std::move(database));
    auto& found = markReads.at(key).second;
    if (marked) found = true;
    // Confirmed absence also proves that no earlier read found the mark.
    else if (!found && unverified) unverified->erase(key);
    co_return found;
  }

  void listUnverified() {
    if (unverified) return;
    auto held = trimmedHeld;
    std::set<std::string> cursors;
    std::string cursor;
    do {
      auto page = io.recover({}, cursor, PAGE);
      KJ_REQUIRE(page.positions.size() <= PAGE &&
          (page.next.empty() || cursors.insert(page.next).second), "stalled partner journal");
      for (auto& entry : page.positions) {
        auto& pos = entry.durable;
        if (pos.database.number && !entry.closedThrough && !entry.settledThrough)
          held[markKey(pos.database)].insert({pos.database, pos.shard, pos.term});
      }
      cursor = std::move(page.next);
    } while (!cursor.empty());
    unverified = std::move(held);
    trimmedHeld.clear();
  }

  void forgetUnverified(const StreamId& id) {
    if (!unverified) return;
    auto it = unverified->find(markKey(id.database));
    if (it != unverified->end() && it->second.erase(id) && it->second.empty()) unverified->erase(it);
  }

  // Refuse with FULL, so the owner retries, and read the mark once.
  bool heldUnverified(const StreamId& id) {
    if (!id.database.number) return false;
    listUnverified();
    auto it = unverified->find(markKey(id.database));
    if (it == unverified->end() || !it->second.contains(id)) return false;
    if (verifying.insert(id).second) tasks.add(verifyHeld(id));
    return true;
  }

  kj::Promise<void> verifyHeld(StreamId key) {
    KJ_DEFER(verifying.erase(key));
    if (!co_await facetMark(key.database)) co_return;
    auto& [id, stream] = lookup(key);
    ++stream.users;
    KJ_DEFER(--stream.users; release(id, stream));
    co_await settleFacet(id, stream);
  }

  // Settled through the closure bound and every admitted record.
  static bool settledFacet(const std::optional<PartnerRecovery>& row, const Stream& stream) {
    return row && row->closedThrough && row->settledThrough && *row->settledThrough >=
        std::max({row->durable.through, *row->closedThrough, stream.admitted});
  }

  // Durable §§6.1, 6.3: every finish page reads the mark of each facet it
  // names, and a finish or departure checks every closed facet first. A
  // marked facet answers only once its settlement covers the last admitted
  // record, even if the bucket already holds its records. Missing or
  // incomplete evidence fails the answer.
  kj::Promise<void> checkFacet(StreamId key) {
    auto marked = co_await facetMark(key.database);
    auto& [id, stream] = lookup(std::move(key));
    ++stream.users;
    KJ_DEFER(--stream.users; release(id, stream));
    if (!marked) {
      KJ_REQUIRE(!stream.facetMarked, "settled facet without its mark");
      co_return;
    }
    // The answer and the recovery scan list only facets with a row. A
    // settlement must never recreate lost evidence from memory.
    auto row = io.lookup(id.position(0));
    KJ_REQUIRE(row.has_value(), "missing facet evidence");
    if (settledFacet(row, stream) && !stream.needsDiscard && stream.writing.empty() &&
        stream.workerCharges.empty()) co_return;
    co_await settleFacet(id, stream);
    KJ_REQUIRE(settledFacet(io.lookup(id.position(0)), stream), "incomplete facet settlement");
  }

  // A reply flushed before its facet's mark was found must not reach the owner.
  bool closedFacet(const PartnerPosition& pos) const {
    if (!pos.database.number) return false;
    auto it = streams.find({pos.database, pos.shard, pos.term});
    if (it != streams.end()) return it->second.deleted;
    auto row = io.lookup({pos.database, pos.shard, pos.term, 0});
    return row && (row->closedThrough || row->settledThrough);
  }

  kj::Promise<void> discardDeleted(const PartnerPosition& pos) {
    auto& [id, stream] = load({pos.database, pos.shard, pos.term}, nullptr);
    if (stream.discarding) return stream.discarding->addBranch();
    return run(stream.discarding.emplace(nullptr), [&] { return retire(id, stream); });
  }

  // Retry barriers left by a failed namespace read or disk operation.
  // A registration alone proves nothing about a worker-owned copy.
  kj::Promise<void> settleWorkers(const StreamId& id, Stream& stream) {
    if (stream.settling) return stream.settling->addBranch();
    return run(stream.settling.emplace(nullptr), [&] { return retryWorkers(id, stream); });
  }

  kj::Promise<void> settleWorker(const StreamId& id, Stream& stream, uint64_t n) {
    std::exception_ptr failure;
    try {
      co_await stream.pendingWrites.wrap(io.settleFailedAppend(id.position(n)));
    } catch (...) {
      failure = std::current_exception();
    }
    // Even a lost reply can follow a durable write after the last
    // pressure scan. Check before propagating either outcome.
    if (!stream.deleted && io.diskFull()) relievePressure();
    if (failure) std::rethrow_exception(failure);
  }

  kj::Promise<void> retryWorkers(const StreamId& id, Stream& stream) {
    KJ_DEFER(stream.settling.reset(); release(id, stream));
    while (!stream.workerCharges.empty()) {
      if (stream.deleted || !live(id.database.object.namespaceId)) {
        co_await discardDeleted(id.position(0));
        co_return;
      }
      auto n = stream.workerCharges.begin()->first;
      co_await settleWorker(id, stream, n);
      stream.workerCharges.erase(n);
    }
  }

  void expire(uint64_t now, kj::Vector<kj::Promise<void>>& jobs) {
    if (!retained.count && !pendingDiscards && streams.empty()) return;
    for (auto it = streams.begin(); it != streams.end();) {
      auto& [id, stream] = *it++;
      if (stream.needsDiscard) {
        jobs.add(discardDeleted(id.position(0)));
        continue;
      }
      if (stream.parts.empty() && stream.writing.empty() && stream.workerCharges.empty()) {
        if (!stream.deleted && stream.admitted > stream.through) release(id, stream);
        continue;
      }
      // A deleted tenant may have only an unfinished append and no
      // journal row for the recovery scan. Return its budget on this tick.
      bool deleted = false, registered = false;
      try {
        auto status = io.namespaceState(id.database.object.namespaceId).status;
        registered = status == PartnerNamespace::REGISTERED;
        deleted = status == PartnerNamespace::MARKED_DELETED || status == PartnerNamespace::REMOVED;
      } catch (...) {
        // Keep an unverified partial until its ordinary timeout. A failed
        // namespace read here must not starve other streams or fence retries.
      }
      if (deleted) {
        jobs.add(discardDeleted(id.position(0)));
        continue;
      } else {
        for (auto p = stream.parts.begin(); p != stream.parts.end();) {
          auto& [attempt, part] = *p++;
          if (now >= part.lastPiece && now - part.lastPiece >= limits.assemblyIdleMs)
            discard(stream, attempt);
        }
      }
      if (registered && !stream.workerCharges.empty()) jobs.add(settleWorkers(id, stream));
      else release(id, stream);
    }
  }

  void release(const StreamId& id, Stream& stream) {
    if (!stream.parts.empty() || !stream.writing.empty() || stream.uploading ||
        stream.trimming || stream.discarding || stream.settling || stream.needsDiscard ||
        !stream.workerCharges.empty() || stream.users)
      return;
    // Durable §6.1: a barrier can fence an admitted record unsaved, and a
    // failed flush leaves its outcome unknown. Keep the admission bound
    // until a write or the closure covers it, or the row is gone. The
    // tick retries the check.
    if (!stream.deleted && stream.admitted > stream.through && !boundEnded(id, stream)) return;
    streams.erase(id);
  }

  // Nothing settles a stream without a row, so the bound ends with it.
  bool boundEnded(const StreamId& id, Stream& stream) {
    try {
      auto row = io.lookup(id.position(0));
      if (!row) return true;
      stream.observe(*row);
    } catch (...) {
      return false;  // Keep the bound until a lookup succeeds.
    }
    return stream.deleted || stream.admitted <= stream.through;
  }

  // A lost RPC reply must not cancel disk I/O. The task owns the operation
  // and callers share its result, even when the last caller goes away.
  template <typename T, typename Start>
  kj::Promise<T> run(kj::ForkedPromise<T>& shared, Start start) {
    auto pair = kj::newPromiseAndFulfiller<T>();
    auto out = pair.fulfiller.get();
    shared = pair.promise.fork();
    auto result = shared.addBranch();
    tasks.add(start().then([out](auto&&... result) { out->fulfill(kj::mv(result)...); },
        [out](kj::Exception&& error) { out->reject(kj::mv(error)); }).attach(kj::mv(pair.fulfiller)));
    return result;
  }

  kj::Promise<PartnerReply> append(Append part, uint64_t now, PartnerAttempt* attempt) {
    bool keep = false;
    KJ_DEFER(if (attempt && !keep) attempt->abandon());
    if (stopping || io.admissionClosed()) return PartnerReply{PartnerReply::ADMISSION_CLOSED, {}};
    auto p = part.getPosition();
    auto n = p.getCommit();
    auto size = part.getPageSize();
    auto total = part.getTotalBytes();
    auto offset = part.getOffset();
    auto chunk = bytes(part);
    const PartnerReply invalid{PartnerReply::INVALID, {}};
    if (!n || !std::has_single_bit(size) ||
        size < 512 || size > 65536 || total % (size + 24) ||
        chunk.empty() || chunk.size() > (4u << 20) || total > std::string().max_size() ||
        offset > total || chunk.size() > total - offset || !io.acceptsRecord(part)) return invalid;
    auto key = identify(p);
    if (!validTerm(key.term) || !placed(key.database, key.shard)) return invalid;
    auto shard = key.scope();
    if (closing.contains(fence(shard, key.term)) || io.fenced(shard, key.term)) {
      ++termOver;
      return PartnerReply{PartnerReply::TERM_OVER, {}};
    }

    if (attempt) {
      if (offset == 0 && attempt->started) return invalid;
      if (offset != 0 && !attempt->release) return invalid;
      attempt->started = true;
    } else if (chunk.size() != total) {
      return invalid;
    }
    auto& [id, stream] = lookup(std::move(key));
    ++stream.users;
    KJ_DEFER(--stream.users; release(id, stream));
    // A marked facet stays closed, also after a lost settlement reply or a
    // restart. Neither a repeat nor a later record gets an answer (§6.1).
    if (stream.deleted) return invalid;
    if (heldUnverified(id)) return PartnerReply{PartnerReply::FULL, {}};
    // A held record must still match the whole logical retry. Only
    // covered positions may be answered without retaining the payload.
    if (n <= stream.bucket) {
      if (offset != 0) return invalid;  // Covered while an older send was incomplete.
      return stream.reply(id, n);
    }
    auto meta = metadata(part);
    // An outstanding write is not a durable position. A later piece of
    // an admitted transaction must still match the original proof bit.
    if (offset == 0 && n - 1 > stream.through && !meta.prefixInBucket)
      return PartnerReply{PartnerReply::OUT_OF_ORDER, {}, id.position(stream.through)};
    // Never reuse a position while the previous worker can still write. Do not
    // leave it to the next tick to find out, the owner sends this again soon.
    if (!stream.workerCharges.empty()) {
      if (!stream.settling) tasks.add(settleWorkers(id, stream));
      return PartnerReply{PartnerReply::FULL, {}};
    }
    std::optional<Charge> charge;
    std::string assembled;
    if (offset == 0) {
      if (chunk.size() != total) {
        if (full(total)) return PartnerReply{PartnerReply::FULL, {}};
        auto& db = id.database;
        auto slot = slots.try_emplace({db.object.namespaceId, db.object.objectId, db.number}, 0).first;
        if (slot->second >= 2) return PartnerReply{PartnerReply::FULL, {}};
        ++slot->second;
        KJ_DEFER(if (!keep) releaseSlot(slot));
        charge.emplace(retained, total);
        attempt->release = [this, owner = std::weak_ptr(epoch), key = id, attempt] {
          if (owner.expired()) return;
          auto it = streams.find(key);
          if (it == streams.end()) return;
          discard(it->second, attempt);
          release(it->first, it->second);
        };
        stream.parts.emplace(attempt, Partial{meta, n, total, now, slot,
            std::move(*charge), std::string(chunk)});
        keep = true;
        return PartnerReply{PartnerReply::PENDING, {}};
      }
    } else {
      auto it = stream.parts.find(attempt);
      if (it == stream.parts.end() || it->second.number != n || it->second.meta != meta ||
          it->second.total != total || it->second.frames.size() != offset) return invalid;
      it->second.frames.append(chunk);
      it->second.lastPiece = now;
      if (it->second.frames.size() < total) {
        keep = true;
        return PartnerReply{PartnerReply::PENDING, {}};
      }
      charge.emplace(std::move(it->second.charge));
      assembled = std::move(it->second.frames);
      discard(stream, attempt);
      chunk = assembled;
    }

    auto changes = decode(size, chunk);
    if (!changes) return invalid;
    // A range starting at commit one must stand alone, even if stored
    // under a small-log name. decode() already excluded the lock page.
    constexpr uint64_t checksumBit = uint64_t{1} << 63;
    if (!(meta.post & checksumBit)) return invalid;
    if (n == 1) {
      if (meta.pre != 0 || !completeImage(*changes, size)) return invalid;
    } else if (!(meta.pre & checksumBit)) {
      return invalid;
    }
    auto matches = [&](const Commit& old) {
      return old.payload.unixMs == meta.time && old.preChecksum == meta.pre &&
          old.postChecksum == meta.post && old.payload.pageSize == size &&
          decode(size, old.payload.frames) == changes;
    };
    if (auto it = stream.writing.find(n); it != stream.writing.end()) {
      if (!matches(it->second.commit)) return invalid;
      auto& write = it->second;
      if (!write.waiters) write.waiters = std::make_shared<uint32_t>(0);
      if (*write.waiters >= limits.duplicateWaiters) return PartnerReply{PartnerReply::FULL, {}};
      ++*write.waiters;
      return write.reply.addBranch().attach(kj::defer([count = write.waiters] { --*count; }));
    }
    if (n <= stream.through) {
      if (n > stream.bucket && !matches(read(id, n))) return invalid;
      return stream.reply(id, n);
    }
    // An owner notice can advance the position while its predecessor
    // is still being flushed. Its checksum is already known locally.
    auto prior = stream.writing.find(n - 1);
    if (prior != stream.writing.end() && prior->second.commit.postChecksum != meta.pre) return invalid;
    std::optional<uint32_t> previousSize;
    if (prior != stream.writing.end()) previousSize = prior->second.commit.payload.pageSize;
    if (n - 1 == stream.through) {
      auto previous = stream.uploadedChecksum;
      if (stream.through > stream.bucket) {
        auto record = read(id, stream.through);
        previous = record.postChecksum;
        previousSize = record.payload.pageSize;
      } else if (!previousSize) {
        previousSize = stream.uploadedPageSize;
      }
      if (previous && *previous != meta.pre) return invalid;
    }
    if (previousSize && *previousSize != size && !completeImage(*changes, size)) return invalid;
    if (!charge) {
      if (full(total)) return PartnerReply{PartnerReply::FULL, {}};
      charge.emplace(retained, total);
      assembled = chunk;
    }
    Commit commit{id.database, id.shard, id.term, n, meta.pre, meta.post, {meta.time, size, std::move(assembled)}};
    // WAL bytes and encoded bytes are independent. Measure without
    // retaining a second copy of the encoded file while awaiting disk.
    if (!encode({&commit, 1}, false)) return invalid;
    stream.admitted = std::max(stream.admitted, n);
    auto& entry = stream.writing.emplace(n, Writing{std::move(*charge),
        std::move(commit), nullptr, nullptr}).first->second;
    return run(entry.reply, [&] { return admitted(id, stream, n, now, meta.prefixInBucket); });
  }

  kj::Promise<PartnerReply> admitted(const StreamId& id, Stream& stream, uint64_t n, uint64_t now,
      bool prefixInBucket) {
    // Track disk ownership separately from the retry of a discard.
    // A durable append has no outstanding worker even when trim fails.
    bool workerPending = true;
    KJ_DEFER(
      if (workerPending && (!stream.deleted || stream.needsDiscard))
        stream.workerCharges.emplace(n, std::move(stream.writing.at(n).charge));
      stream.writing.erase(n);
      release(id, stream));
    PartnerReply reply{PartnerReply::INVALID, {}};
    std::exception_ptr failure;
    try {
      reply = co_await stream.pendingWrites.wrap(flush(id, stream, n, now, prefixInBucket, workerPending));
    } catch (...) {
      failure = std::current_exception();
    }
    // A failed lookup or a stalled disk barrier must not lose a full
    // disk observation. Defer the scan before any cleanup can suspend.
    if (reply.status == PartnerReply::DISK_FULL || (!workerPending && io.diskFull())) relievePressure();
    if (!stream.deleted && workerPending) {
      if (!live(id.database.object.namespaceId)) {
        co_await discardDeleted(id.position(0));
      } else {
        try {
          co_await settleWorker(id, stream, n);
          workerPending = false;
        } catch (...) {
          // Successful deletion also fences this worker and cancels
          // its wait. Any other barrier failure retains the reservation.
          if (!stream.deleted) throw;
        }
      }
    }
    if (stream.discarding) co_await stream.discarding->addBranch();
    KJ_REQUIRE(!stream.needsDiscard, "unsettled deleted write");
    if (failure && !stream.deleted) std::rethrow_exception(failure);
    co_return reply;
  }

  kj::Promise<PartnerReply> flush(const StreamId& id, Stream& stream, uint64_t n, uint64_t now,
      bool prefixInBucket, bool& workerPending) {
    auto& commit = stream.writing.at(n).commit;
    try {
      co_await io.appendAndFlush(commit, prefixInBucket, now);
    } catch (...) {
      if (!io.diskFull()) throw;
      co_return PartnerReply{PartnerReply::DISK_FULL, {}};
    }
    workerPending = false;
    stream.through = std::max(stream.through, n);
    if (n <= stream.bucket) {
      stream.covered(n, commit.postChecksum, commit.payload.pageSize);
      co_await cover(id, stream, stream.bucket, false, true);
    } else if (prefixInBucket && n - 1 >= stream.bucket) {
      bool advanced = n - 1 > stream.bucket;
      stream.covered(n - 1, commit.preChecksum);
      if (advanced) co_await cover(id, stream, stream.bucket, false, true);
    }
    co_return stream.reply(id, n);
  }

  // Serialize durable watermarks for this stream. A slow create or trim
  // cannot undo a newer owner notice, including its alarm evidence.
  kj::Promise<void> cover(const StreamId& id, Stream& stream, uint64_t n, bool owner,
      bool lateWrite = false, uint64_t now = 0) {
    ++stream.users;
    KJ_DEFER(--stream.users; release(id, stream));
    if (owner && n <= stream.notified) co_return;
    // A queued owner notice already proves publication. Keep the durable
    // boundary, notification and frame reclamation behind the prior trim.
    if (owner && stream.trimming) {
      stream.published.covered(n, {});
      if (!stream.queuedNotice || stream.queuedNotice->first < n)
        stream.queuedNotice.emplace(n, now);
    }
    while (stream.trimming) co_await stream.trimming->addBranch();
    if (!lateWrite && n <= (owner ? stream.notified : stream.bucket)) co_return;
    if (lateWrite) n = stream.bucket;
    co_await run(stream.trimming.emplace(nullptr), [&] { return trim(id, stream, n, owner, now); });
  }

  kj::Promise<void> trim(const StreamId& id, Stream& stream, uint64_t n, bool owner, uint64_t now) {
    KJ_DEFER(stream.queuedNotice.reset(); stream.trimming.reset(); release(id, stream));
    // Before the list exists, every facet row was held at startup. A trim
    // can drop an unclosed one from recovery, so the list takes it from
    // here and its mark read stays owed (§6.1).
    if (id.database.number && !unverified && !stream.deleted)
      trimmedHeld[markKey(id.database)].insert(id);
    for (;;) {
      auto row = co_await io.trim(id.position(n), owner, now);
      if (stream.deleted) co_return;
      auto& pos = row.durable;
      KJ_REQUIRE(pos.database == id.database && pos.shard == id.shard && pos.term == id.term);
      KJ_REQUIRE(row.uploadedThrough >= n && (!owner || row.notifiedThrough >= n));
      // Only independent proof can cut a publisher wait short. Its own
      // trim must let the publisher return the slot before the scan resumes.
      if (stream.original && n >= stream.original->first) {
        auto& [first, last] = *stream.original;
        if (!owner) io.reportSettlement(id.position(std::min(last, n)), first, "original", false);
        if (last <= n) stream.original.reset();
        else first = n + 1;
      }
      stream.observe(row, owner);
      discardThrough(stream, stream.bucket);
      // Persist the greatest queued notice before a local trim waiting
      // on this one can claim its publication as our own.
      if (!stream.queuedNotice || stream.queuedNotice->first <= stream.notified) break;
      std::tie(n, now) = *stream.queuedNotice;
      stream.queuedNotice.reset();
      owner = true;
    }
  }

  kj::Promise<void> uploaded(PartnerPosition pos, uint64_t now) {
    KJ_REQUIRE(placed(pos.database, pos.shard), "misplaced notice");
    auto& [id, stream] = lookup(StreamId{pos.database, pos.shard, pos.term});
    co_await cover(id, stream, pos.through, true, false, now);
  }

  void removeWaiter(Stream& stream) {
    if (!stream.waiting) return;
    auto it = *stream.waiting;
    stream.waiting.reset();
    it->wake->fulfill(nullptr);
    queue.erase(it);
  }

  // Transfer the reservation before waking the publisher. No other
  // waiter, including one from a different pool, has to race for it.
  void handoff(UploadSlots& pool) {
    if (!pool.available) return;
    auto next = queue.end();
    for (auto it = queue.begin(); it != queue.end(); ++it) {
      // The finish reserve is scoped. Recovery serves every closed
      // upload, even before a background cursor has reached its row.
      if (&pool == &finishUploads && !it->finish) continue;
      if (next == queue.end()) next = it;
      if (it->closed) {
        next = it;
        break;
      }
    }
    if (next == queue.end()) return pool.wakeScan();
    --pool.available;
    ++slotHandoffs;
    streams.at(next->id).waiting.reset();
    next->wake->fulfill(&pool);
    queue.erase(next);
  }

  kj::Promise<void> sendFiles(const StreamId& id, Stream& stream, bool scoped, bool closed,
      std::optional<kj::Promise<void>>& firstTrim) {
    // A resumed scan can run immediately. Let it see the completed
    // send and any newly due suffix before it consumes the saved tick.
    KJ_DEFER(removeWaiter(stream); stream.uploading.reset(); resumeChecks());
    auto pool = scoped ? &finishUploads : &recoveryUploads;
    if (pool->available) {
      --pool->available;
    } else {
      auto pair = kj::newPromiseAndFulfiller<UploadSlots*>();
      stream.waiting = queue.emplace(queue.end(), Waiter{id, scoped, closed, kj::mv(pair.fulfiller)});
      ++queuedUploads;
      pool = co_await pair.promise;
      if (!pool) co_return;
    }
    KJ_DEFER(++pool->available; handoff(*pool));
    // A joining tick can extend the target even between publish()
    // returning and this continuation taking back the slot.
    while (!stream.deleted && !stream.superseded && std::max(stream.bucket, stream.published.bucket) < stream.target)
      co_await publish(id, stream, stream.published, firstTrim);
  }

  kj::Promise<void> publisher(const StreamId& id, Stream& stream, bool scoped, bool closed) {
    ++stream.users;
    KJ_DEFER(--stream.users; release(id, stream));
    // Release the slot and the send operation before waiting for local
    // persistence. A newer target can build on the same publication proof.
    std::optional<kj::Promise<void>> firstTrim;
    std::exception_ptr failure;
    try {
      co_await sendFiles(id, stream, scoped, closed, firstTrim);
    } catch (...) {
      failure = std::current_exception();
    }
    auto last = stream.published.bucket;
    if (firstTrim) co_await *firstTrim;
    if (!stream.deleted && !stream.superseded && last > stream.bucket) {
      if (!live(id.database.object.namespaceId)) co_await discardDeleted(id.position(0));
      else co_await cover(id, stream, last, false);
    }
    if (failure) std::rethrow_exception(failure);
  }

  kj::Promise<void> upload(const StreamId& id, Stream& stream, bool scoped, bool closed) {
    auto target = stream.through;
    if (stream.superseded || stream.bucket >= target) co_return;
    if (!stream.uploading && stream.published.bucket >= target) {
      co_await cover(id, stream, target, false);
      co_return;
    }
    stream.target = std::max(stream.target, target);
    if (!stream.proof.get()) {
      auto pair = kj::newPromiseAndFulfiller<void>();
      stream.proof = kj::mv(pair.fulfiller);
      stream.proven = pair.promise.fork();
    }
    auto proof = stream.proven.addBranch();
    if (!queue.empty()) {
      // A second scan can visit this closed scope in reverse order.
      // Offer its pool to every waiter in the scope before handing off
      // a slot, including when this row has no queue entry of its own.
      if (closed) {
        for (auto& queued : queue) {
          if (queued.id.scope() != id.scope() || queued.id.term != id.term) continue;
          queued.closed = true;
          if (scoped) queued.finish = true;
        }
      }
      auto& pool = scoped ? finishUploads : recoveryUploads;
      while (pool.available) {
        auto before = pool.available;
        handoff(pool);
        if (pool.available == before) break;
      }
    }
    auto work = stream.uploading ? stream.uploading->addBranch() :
        run(stream.uploading.emplace(nullptr), [&] { return publisher(id, stream, scoped, closed); });
    // Owner proof can answer a successor while a bucket call is pending.
    // Departure must still join that call and its namespace reclamation.
    if (stopping && !scoped) co_await work;
    else co_await work.exclusiveJoin(kj::mv(proof));
    if (stream.bucket >= stream.target) removeWaiter(stream);
    KJ_REQUIRE(stream.deleted || stream.superseded || stream.bucket >= target, "incomplete partner publication");
  }

  std::optional<std::string> encode(std::span<const Commit> records, bool collect) {
    auto& start = records.front();
    auto& end = records.back();
    auto format = codec.outputFormat();
    ltx::Header header{format.version, format.flags, start.payload.pageSize, 0,
        start.number, end.number, start.preChecksum, end.payload.unixMs};
    uint64_t post = header.preChecksum;
    std::map<uint32_t, std::string_view> pages;
    for (auto& c : records) {
      KJ_REQUIRE(c.payload.pageSize == header.pageSize && c.preChecksum == post, "broken partner chain");
      auto changes = decode(header.pageSize, c.payload.frames);
      KJ_REQUIRE(changes.has_value(), "bad partner WAL");
      post = c.postChecksum;
      header.pageCount = changes->count;
      pages.erase(pages.upper_bound(header.pageCount), pages.end());
      for (auto [page, image] : changes->pages) pages[page] = image;
    }
    std::optional<std::string> result{std::in_place};
    uint64_t length = 0;
    codec.write(header, post, [&](const ltx::Page& page) {
      for (auto [number, image] : pages) page(number, image);
    }, [&](std::string_view chunk) {
      if (!result) return;
      if (chunk.size() > limit - length) result.reset();
      else {
        length += chunk.size();
        if (collect) result->append(chunk);
      }
    });
    KJ_REQUIRE(!result || length, "empty partner log");
    return result;
  }

  void remember(const StreamId& id, std::string stamp) {
    if (inconclusive.size() >= 1024) inconclusive.erase(inconclusive.begin());
    inconclusive.insert_or_assign(id, std::move(stamp));
  }

  // Durable §3: a reader holding no term of the database reads only names
  // that two successive complete listings agree on. Page breaks may differ.
  kj::Promise<std::optional<PartnerImage>> readPredecessor(StreamId id, Stream& stream,
      uint64_t n, uint64_t held) {
    std::optional<std::vector<std::string>> previous;
    for (;;) {
      std::vector<PartnerListedFile> files;
      std::string cursor;
      std::set<std::string> cursors;
      do {
        auto page = co_await io.listDatabase(id.database, cursor);
        KJ_REQUIRE(page.next.empty() || cursors.insert(page.next).second, "stalled database listing");
        files.insert(files.end(), std::make_move_iterator(page.files.begin()),
            std::make_move_iterator(page.files.end()));
        cursor = std::move(page.next);
      } while (!cursor.empty());
      auto agrees = previous && std::ranges::equal(files, *previous, {}, &PartnerListedFile::name);
      if (agrees || inconclusive.contains(id)) {
        std::string description = std::to_string(n) + "/" + std::to_string(held) + "/";
        for (auto& file: files) {
          description += std::to_string(file.name.size()) + ":" + file.name;
          description += std::to_string(file.etag.size()) + ":" + file.etag;
          description += std::to_string(file.size) + "/";
        }
        auto stamp = sha256Hex(description);
        if (auto it = inconclusive.find(id); it != inconclusive.end()) {
          if (it->second == stamp) co_return std::nullopt;
          inconclusive.erase(it);
        }
        if (agrees) {
          auto result = co_await io.verifyRetained(id.position(n), held, std::move(files));
          if (!result) remember(id, std::move(stamp));
          else stream.capture = std::move(stamp);
          co_return result;
        }
      }
      auto& names = previous.emplace();
      names.reserve(files.size());
      for (auto& file: files) names.push_back(std::move(file.name));
    }
  }

  // Durable §6.3. Coverage of the record ends the read and frees the slot.
  // The late result can then neither publish nor shorten the answer list.
  kj::Promise<std::optional<PartnerImage>> verifyPredecessor(const StreamId& id, Stream& stream,
      uint64_t first, uint64_t held) {
    auto wake = kj::newPromiseAndFulfiller<void>();
    stream.verifying = first;
    stream.bypass = kj::mv(wake.fulfiller);
    KJ_DEFER(stream.bypass = nullptr);
    std::optional<PartnerImage> image;
    co_await readPredecessor(id, stream, first - 1, held).then([&image](std::optional<PartnerImage> result) {
      image = std::move(result);
    }).exclusiveJoin(kj::mv(wake.promise));
    co_return image;
  }

  // An outstanding read can still return a permanent mark. An owner
  // notice cannot let finish bypass that read or the ensuing settlement.
  kj::Promise<bool> publicationMark(const StreamId& id, Stream& stream) {
    stream.readingMark = true;
    KJ_DEFER(stream.readingMark = false);
    if (!co_await facetMark(id.database)) co_return false;
    co_await settleFacet(id, stream);
    co_return true;
  }

  // Supersession is not a publication. Fence the whole term and let
  // close() start its other uploads before retiring this exact suffix.
  kj::Promise<void> supersede(const StreamId& id, Stream& stream, uint64_t from,
      const char* proof, uint64_t checkedThrough) {
    co_await requestClose(id.scope(), id.term);
    while (stream.trimming) co_await stream.trimming->addBranch();
    if (stream.deleted) co_return;
    if (live(id.database.object.namespaceId) && id.database.number && co_await publicationMark(id, stream))
      co_return;
    if (!live(id.database.object.namespaceId)) {
      co_await discardDeleted(id.position(0));
      co_return;
    }
    auto row = io.lookup(id.position(0));
    KJ_REQUIRE(row.has_value() && io.fenced(id.scope(), id.term), "unfenced partner settlement");
    stream.observe(*row);
    if (stream.bucket >= stream.through) co_return;
    // An admitted append may have settled during the fence. Recheck
    // its own original before applying the exclusion to a longer suffix.
    if (row->durable.through != checkedThrough) co_return;
    KJ_REQUIRE(row->firstRetained >= from && row->lastRetained == stream.through,
        "unproven partner suffix");
    auto directory = co_await io.supersede(row->durable);
    stream.superseded = true;
    io.reportSettlement(row->durable, row->firstRetained, proof, false, directory);
  }

  kj::Promise<void> publish(const StreamId& id, Stream& stream, Prefix& published,
      std::optional<kj::Promise<void>>& firstTrim) {
    if (!live(id.database.object.namespaceId)) {
      co_await discardDeleted(id.position(0));
      co_return;
    }
    auto successor = co_await io.hasSuccessor(id.scope(), id.term);
    if (!live(id.database.object.namespaceId)) {
      co_await discardDeleted(id.position(0));
      co_return;
    }
    while (published.bucket < stream.target) {
      // A trim can reach disk while waiting for a slot or for the
      // preceding batch's PUT. Never replay a reclaimed boundary.
      auto durable = io.lookup(id.position(0));
      KJ_REQUIRE(durable.has_value(), "missing partner position");
      stream.observe(*durable);
      discardThrough(stream, stream.bucket);
      if (stream.deleted) {
        co_await discardDeleted(id.position(0));
        co_return;
      }
      published.covered(stream.bucket, stream.uploadedChecksum, stream.uploadedPageSize);
      if (published.bucket >= stream.target) break;
      std::vector<Commit> batch;
      uint64_t raw = 0;
      auto post = published.uploadedChecksum;
      for (auto n = published.bucket; n < stream.target && batch.size() < PAGE;) {
        auto c = read(id, ++n);
        auto size = c.payload.frames.size();
        if (!batch.empty() && (c.payload.pageSize != batch.front().payload.pageSize ||
            raw >= limits.stagingBytes || size > limits.stagingBytes - raw)) break;
        KJ_REQUIRE(!post || *post == c.preChecksum, "broken partner chain");
        post = c.postChecksum;
        raw += size;
        batch.push_back(std::move(c));
      }
      // Read the batch once. Splitting it never replays the remaining
      // journal. A notice can supersede part or all of a suspended batch.
      std::span<const Commit> rest(batch);
      while (!rest.empty()) {
        if (rest.front().number <= published.bucket) {
          rest = rest.subspan(1);
          continue;
        }
        auto range = rest;
        auto encoded = encode(range, true);
        while (!encoded) {
          KJ_REQUIRE(range.size() > 1, "single partner commit exceeds conditional create limit");
          range = range.first(range.size() / 2);
          encoded = encode(range, true);
        }
        auto first = range.front().number;
        auto last = range.back().number;
        FileKey key{id.database, {File::SMALL_LOG, first, last, id.term}};
        auto& ns = id.database.object.namespaceId;
        if (!live(ns)) {
          co_await discardDeleted(id.position(0));
          co_return;
        }
        // A covered predecessor can reach disk during a bucket request,
        // even without a successful flush reply. Check after each one,
        // after the namespace: proven deletion reclaims even covered rows.
        auto pending = [&] {
          auto row = io.lookup(id.position(0));
          KJ_REQUIRE(row.has_value(), "missing partner position");
          stream.observe(*row);
          published.covered(stream.bucket, stream.uploadedChecksum, stream.uploadedPageSize);
          return first > published.bucket;
        };
        if (!pending()) continue;
        auto& front = range.front();
        // A notice or a prefix proof gives no page size. Neither a matching
        // checksum nor a complete image proves the size before the range.
        if (successor || (first > 1 && !published.uploadedPageSize)) {
          // Cleanup may already have removed a deleted facet's files. The
          // read can span deletion of the namespace or proof of the range.
          if (id.database.number) {
            if (co_await publicationMark(id, stream)) co_return;
            if (!live(ns)) {
              co_await discardDeleted(id.position(0));
              co_return;
            }
            if (!pending()) continue;
          }
          std::optional<PartnerImage> image;
          std::exception_ptr failure;
          auto checkedThrough = successor ? stream.through : 0;
          try {
            image = co_await verifyPredecessor(id, stream, first, checkedThrough);
          } catch (...) {
            failure = std::current_exception();
          }
          if (!live(ns)) {
            co_await discardDeleted(id.position(0));
            co_return;
          }
          if (!pending()) continue;
          if (failure) std::rethrow_exception(failure);
          KJ_REQUIRE(image.has_value(), "unverified partner layout");
          if (successor) {
            auto through = first - 1;
            bool gap = false;
            for (auto& original: image->originals) {
              auto& file = original.file;
              KJ_REQUIRE(file.term == id.term && file.end >= first && file.start <= checkedThrough &&
                  (image->snapshot || !image->supersededFrom || file.end < image->supersededFrom),
                  "invalid partner proof");
              // §4.3 fixes the content of each position in this term. An
              // original can extend past our last record. Compare only
              // like boundaries and never credit an append after capture.
              auto last = std::min(file.end, checkedThrough);
              bool matches = original.agreesWithReplay;
              if (file.start >= first && read(id, file.start).preChecksum != original.preChecksum)
                matches = false;
              if (file.end <= checkedThrough) {
                auto local = read(id, file.end);
                auto changes = decode(local.payload.pageSize, local.payload.frames);
                if (!changes || changes->count != original.pageCount || local.postChecksum != original.checksum ||
                    local.payload.pageSize != original.pageSize) matches = false;
              }
              if (!matches) {
                remember(id, std::move(stream.capture));
                io.reportSettlement(id.position(last), std::max(first, file.start), "original", true);
                KJ_FAIL_REQUIRE("different original partner image");
              }
              if (file.end > checkedThrough && file.start < first && !original.replayEnd) {
                remember(id, std::move(stream.capture));
                KJ_FAIL_REQUIRE("unverified overlapping partner original");
              }
              // Originals arrive in start order. Compare even beyond
              // a hole, but never credit a noncontiguous publication
              // or classify a known original as an excluded record.
              if (file.start - 1 > through) gap = true;
              if (!gap) through = std::max(through, last);
            }
            if (gap && image->snapshot) {
              remember(id, std::move(stream.capture));
              KJ_FAIL_REQUIRE("noncontiguous partner originals under snapshot");
            }
            if (through >= first) {
              auto lastHeld = read(id, through);
              published.covered(through, lastHeld.postChecksum, lastHeld.payload.pageSize);
              stream.original.emplace(first, through);
              if (!firstTrim) firstTrim.emplace(cover(id, stream, through, false));
            }
            auto from = image->supersededFrom;
            if (from && from - 1 <= through && through < stream.through) {
              if (firstTrim) {
                co_await *firstTrim;
                firstTrim.reset();
              }
              if (through > stream.bucket) co_await cover(id, stream, through, false);
              co_await supersede(id, stream, from,
                  image->snapshot ? "snapshot" : image->merged ? "merge" : "cut", checkedThrough);
              co_return;
            }
            if (through >= first) continue;
          }
          KJ_REQUIRE(image->through >= first - 1, "unverified partner layout");
          if (image->through >= first) {
            // The bucket already holds this term's records past the
            // predecessor. Settle the held ones without another PUT. Record
            // coverage only through the last held record, so the answer
            // list follows this partner's own records (§§4.1, 6.3).
            auto held = std::min(image->through, stream.through);
            auto record = read(id, held);
            KJ_REQUIRE(image->through > held || record.postChecksum == image->checksum,
                "broken partner chain");
            stream.original.emplace(first, held);
            if (!firstTrim) firstTrim.emplace(cover(id, stream, held, false));
            published.covered(held, record.postChecksum, record.payload.pageSize);
            continue;
          }
          KJ_REQUIRE(first - 1 == published.bucket && image->checksum == front.preChecksum,
              "broken partner chain");
          if (first > 1) published.covered(first - 1, image->checksum, image->pageSize);
        }
        if (id.database.number == 0) {
          if (!live(ns)) {
            co_await discardDeleted(id.position(0));
            co_return;
          }
          co_await io.ensureHint({id.scope(), id.database.object.objectId, id.term, last, 0});
          if (!pending()) continue;
        } else {
          // Read the mark after every other bucket request. A deletion made
          // meanwhile, even one found under a later term, wins (§2.1).
          if (co_await publicationMark(id, stream)) co_return;
          if (!live(ns)) {
            co_await discardDeleted(id.position(0));
            co_return;
          }
          if (!pending()) continue;
        }
        // No await between this check and the conditional create. An
        // earlier hint, read, trim or create may have spanned deletion.
        if (!live(ns)) {
          co_await discardDeleted(id.position(0));
          co_return;
        }
        KJ_REQUIRE(first - 1 == published.bucket &&
            (!published.uploadedChecksum || *published.uploadedChecksum == front.preChecksum),
            "broken partner chain");
        // A delayed boundary record can reveal a size change after admission.
        auto& payload = front.payload;
        KJ_REQUIRE(first == 1 || published.uploadedPageSize, "unverified partner layout");
        if (first > 1 && *published.uploadedPageSize != payload.pageSize) {
          auto image = decode(payload.pageSize, payload.frames);
          KJ_REQUIRE(image.has_value() && completeImage(*image, payload.pageSize), "incomplete partner layout");
        }
        co_await io.createSmallLog(key, std::move(*encoded));
        if (!live(ns)) {
          co_await discardDeleted(id.position(0));
          co_return;
        }
        if (!firstTrim) firstTrim.emplace(cover(id, stream, last, false));
        published.covered(last, range.back().postChecksum, range.back().payload.pageSize);
        // A partial retry no longer owes a payload. The journal still
        // owns its frames until the serialized trim is durable.
        discardThrough(stream, published.bucket);
        rest = rest.subspan(range.size());
      }
    }
    // A trim, hint or read may have spanned namespace deletion even if
    // its range was then covered (§10).
    if (!live(id.database.object.namespaceId)) co_await discardDeleted(id.position(0));
  }

  void relievePressure() {
    if (stopping) return;  // The final drain waits for every admitted write.
    if (pressureActive) {
      pressureAgain = true;
      return;
    }
    tasks.add(pressure());
  }

  kj::Promise<void> pressure() {
    pressureActive = true;
    KJ_DEFER(pressureActive = false);
    // A scan can synchronously discover deletion and cancel a write.
    // Let the flush that noticed pressure unwind first.
    co_await kj::evalLater([] {});
    std::exception_ptr failure;
    do {
      pressureAgain = false;
      try {
        co_await drain({}, 0, true);
      } catch (...) {
        // A newer full-disk observation may concern writes beyond the
        // failed scan's last page. Run its scan before reporting failure.
        failure = std::current_exception();
      }
    } while (pressureAgain);
    if (failure) std::rethrow_exception(failure);
  }

  kj::Promise<void> clean(PartnerPosition pos) {
    --backgroundDiscards.available;
    KJ_DEFER(++backgroundDiscards.available; backgroundDiscards.wakeScan());
    co_await discardDeleted(pos);
  }

  struct Cleanup {
    uint32_t active = 0;
    bool overflow = false;
  };

  kj::Promise<void> visit(PartnerRecovery entry, uint64_t now, bool force, bool scoped, bool spare,
      Cleanup& cleanup) {
    auto& pos = entry.durable;
    auto& ns = pos.database.object.namespaceId;
    KJ_REQUIRE(validId(ns), "invalid namespace");
    // Nothing is left to upload here, so nobody asked about the namespace this time.
    if (!entry.firstRetained && !scoped && !stopping && !force &&
        io.namespaceState(ns).status == PartnerNamespace::UNVERIFIED) co_return;
    auto state = checkedNamespace(ns);
    if (state.status != PartnerNamespace::REGISTERED) {
      // A page of deleted rows must not consume the upload window.
      // Only the primary walk owns the overflow. Supplemental checks
      // must remain available for new deadlines during slow cleanup.
      if (scoped || stopping) {
        co_await discardDeleted(pos);
      } else if (!backgroundDiscards.available) {
        if (!spare) cleanup.overflow = true;
      } else if (spare) {
        tasks.add(clean(pos));
      } else {
        ++cleanup.active;
        KJ_DEFER(--cleanup.active);
        co_await clean(pos);
      }
      co_return;
    }
    KJ_REQUIRE(placed(pos.database, pos.shard, state.shardCount), "misplaced record");
    auto& [id, stream] = load({pos.database, pos.shard, pos.term}, &entry);
    ++stream.users;
    KJ_DEFER(--stream.users; release(id, stream));
    // Durable §6.1: a closed facet never publishes. A finish or departure
    // verifies its mark and settlement first. A periodic scan only
    // completes an unfinished settlement, without reading the bucket.
    if (stream.facetMarked) {
      if (scoped || stopping) co_await checkFacet(id);
      else if (!settledFacet(entry, stream) || stream.needsDiscard) co_await discardDeleted(pos);
      // The mark read or the settlement can span namespace deletion,
      // which still reclaims the row before departure ends (§§6.4, 10).
      if (!live(ns)) co_await discardDeleted(pos);
      co_return;
    }
    KJ_REQUIRE(entry.lastRetained <= pos.through, "cannot upload across a missing partner commit");
    if (entry.firstRetained && entry.firstRetained <= stream.bucket)
      co_await cover(id, stream, stream.bucket, false, true);
    auto since = entry.firstReceiptMs;
    if (since && entry.lastNoticeMs) since = std::max(*since, *entry.lastNoticeMs);
    // A durable fence resumes an interrupted finish even for a fresh
    // record. An ordinary tick need not wait for an active scoped upload.
    bool closed = scoped || io.fenced(id.scope(), id.term);
    if (force || !since || (now >= *since && (now - *since) / 3 >= interval) ||
        (closed && (!stream.uploading || stream.waiting))) {
      co_await upload(id, stream, scoped, closed);
      // The slot can change hands before the final trim reply. The visit
      // still owns reclamation if the namespace disappeared meanwhile.
      if (!stream.deleted && !live(ns)) co_await discardDeleted(pos);
    }
  }

  // Join the visits and retain errors through the last trim reply.
  // A completed send gives its slot back before the visit completes.
  // Background namespace cleanup has its own shared page allowance.
  struct Window final: kj::TaskSet::ErrorHandler {
    uint32_t active = 0;
    State* parked = nullptr;
    std::optional<kj::Exception> failure;
    kj::Own<kj::PromiseFulfiller<void>> wake;
    kj::TaskSet jobs{*this};

    void taskFailed(kj::Exception&& error) override {
      if (!failure) failure.emplace(kj::mv(error));
    }

    void add(kj::Promise<void> job) {
      ++active;
      jobs.add(job.attach(kj::defer([this] {
        --active;
        if (parked && active) parked->resumeChecks();
        if (wake.get()) {
          wake->fulfill();
          wake = nullptr;
        }
      })));
    }

    kj::Promise<void> progress() {
      auto pair = kj::newPromiseAndFulfiller<void>();
      wake = kj::mv(pair.fulfiller);
      return kj::mv(pair.promise);
    }
  };

  kj::Promise<void> revisitDeletion(PartnerPosition pos) {
    auto& ns = pos.database.object.namespaceId;
    KJ_REQUIRE(validId(ns), "invalid namespace");
    if (checkedNamespace(ns).status == PartnerNamespace::REGISTERED) co_return;
    auto it = streams.find({pos.database, pos.shard, pos.term});
    if (it != streams.end() && it->second.discarding) co_return;
    co_await clean(std::move(pos));
  }

  // Either pass can run out of cleanup slots, even on an earlier page
  // in the timer pass. Once uploads have had their turn, revisit confirmed
  // deletions from the start without retaining rows or needing another tick.
  kj::Promise<void> finishCleanup(Window& window) {
    std::string cursor;
    do {
      while (!backgroundDiscards.available) co_await backgroundDiscards.waitForSlot();
      auto limit = backgroundDiscards.available;
      auto page = io.recover({}, cursor, limit);
      KJ_REQUIRE(page.positions.size() <= limit && (page.next.empty() || page.next != cursor));
      for (auto& row : page.positions) window.add(revisitDeletion(std::move(row.durable)));
      cursor = std::move(page.next);
      if (!cursor.empty()) co_await kj::evalLater([] {});
    } while (!cursor.empty());
  }

  kj::Promise<void> drain(std::optional<PartnerScope> scope, uint64_t now, bool force,
      bool spareOnly = false) {
    std::string cursor;
    Cleanup cleanup;
    Window window;
    auto& pool = scope ? finishUploads : recoveryUploads;
    // A timer-only page says nothing about durable refusals on later
    // pages. Queue closed work first, then resume at the first deferred
    // page. Keep only its cursor, never a list of skipped rows.
    std::optional<std::string> deferred;
    bool prioritize = !scope && !stopping;
    bool timers = false;
    do {
      while (window.active && !pool.available)
        co_await window.progress().exclusiveJoin(pool.waitForSlot());
      // Keep the usual page of lookahead. With a full page of slow trim
      // replies, advance one row at a time while a send slot is free.
      auto visits = window.active - cleanup.active;
      auto limit = visits < PAGE ? PAGE - visits : 1u;
      auto page = io.recover(scope, cursor, limit);
      KJ_REQUIRE(page.positions.size() <= limit && (page.next.empty() || page.next != cursor));
      auto fenced = [&](const PartnerRecovery& entry) {
        auto& pos = entry.durable;
        return io.fenced({pos.database.object.namespaceId, pos.shard}, pos.term);
      };
      if (prioritize && cursor.empty() && page.next.empty() && !timers)
        prioritize = std::any_of(page.positions.begin(), page.positions.end(), fenced);
      for (auto& entry : page.positions) {
        auto& pos = entry.durable;
        if (prioritize && fenced(entry) == timers) {
          if (!timers && !deferred) deferred = cursor;
          continue;
        }
        if (spareOnly) {
          auto it = streams.find({pos.database, pos.shard, pos.term});
          if (it != streams.end()) {
            auto& stream = it->second;
            // A later tick can make a new suffix due while the first
            // PUT is still running. Join that publisher and extend its
            // target without starting a second send.
            if ((stream.uploading && !stream.waiting && pos.through <= stream.target) || stream.discarding ||
                (stream.trimming && pos.through <= stream.published.bucket)) continue;
          }
        }
        if (scope) {
          KJ_REQUIRE(scope->first.namespaceId == pos.database.object.namespaceId &&
              scope->first.number == pos.shard && scope->second == pos.term);
        }
        window.add(visit(std::move(entry), now, force, scope.has_value(), spareOnly, cleanup));
      }
      cursor = std::move(page.next);
      // A priority walk may defer every row. Give ready callbacks and
      // completed discards a turn even when no upload used a slot.
      if ((prioritize || visits >= PAGE) && !cursor.empty()) co_await kj::evalLater([] {});
      if (!cursor.empty()) continue;
      if (!deferred) break;
      timers = true;
      cursor = std::move(*deferred);
      deferred.reset();
    } while (true);
    // Pass on unused capacity if this cursor found no eligible work.
    pool.wakeScan();
    // Count the remaining visits, not the initial size of a completed
    // walk. Each reply can make room for a walk that could not park yet.
    auto completed = completedScans.end();
    if (spareOnly && window.active) {
      completed = completedScans.insert(completed, &window);
      window.parked = this;
      resumeChecks();
    }
    KJ_DEFER(if (window.parked) {
      window.parked = nullptr;
      completedScans.erase(completed);
    });
    if (cleanup.overflow) co_await finishCleanup(window);
    if (!window.jobs.isEmpty()) co_await window.jobs.onEmpty();
    if (window.failure) kj::throwRecoverableException(kj::mv(*window.failure));
  }

  // A continuation can bypass visit() after the drain. If the namespace
  // disappears during either mark read, still reclaim the row before
  // rejecting the page (§10).
  kj::Promise<void> checkAnswerFacet(StreamId id) {
    co_await checkFacet(id);
    if (!live(id.database.object.namespaceId)) {
      co_await discardDeleted(id.position(0));
      KJ_FAIL_REQUIRE("inactive namespace");
    }
  }

  // A durable fence prevents new records between pages. Recovery still
  // lists closed facets after their frames are gone. Verify those rows
  // one page at a time without reserving another drain for settled work.
  kj::Promise<bool> drainedScope(const Shard& shard, Term term) {
    if (!io.fenced(shard, term)) co_return false;
    std::string cursor;
    do {
      auto page = io.recover(PartnerScope{shard, term}, cursor, PAGE);
      KJ_REQUIRE(page.positions.size() <= PAGE && (page.next.empty() || page.next != cursor));
      for (auto& row : page.positions) {
        auto& pos = row.durable;
        KJ_REQUIRE(pos.database.object.namespaceId == shard.namespaceId &&
            pos.shard == shard.number && pos.term == term);
        if (row.firstRetained || row.lastRetained || !row.closedThrough) co_return false;
        KJ_REQUIRE(pos.database.number && placed(pos.database, pos.shard), "misplaced facet");
        auto& [id, stream] = load({pos.database, pos.shard, pos.term}, &row);
        ++stream.users;
        KJ_DEFER(--stream.users; release(id, stream));
        if (!settledFacet(row, stream) || stream.needsDiscard || !stream.writing.empty() ||
            !stream.workerCharges.empty()) co_return false;
        co_await checkAnswerFacet(id);
      }
      cursor = std::move(page.next);
    } while (!cursor.empty());
    co_return true;
  }

  kj::Promise<PartnerPage> finish(Shard shard, Term term, Term successor,
      std::string cursor, uint32_t pageLimit) {
    KJ_REQUIRE(term < successor && validTerm(term) && validTerm(successor) && pageLimit);
    KJ_REQUIRE(validId(shard.namespaceId) && live(shard.namespaceId), "inactive namespace");
    auto prefix = shard.namespaceId + "/" + std::to_string(shard.number) + "/" +
        std::to_string(term) + "/" +
        std::to_string(successor) + "/";
    if (!cursor.empty()) {
      KJ_REQUIRE(cursor.starts_with(prefix) && cursor.size() > prefix.size(), "wrong finish cursor");
      cursor.erase(0, prefix.size());
    }
    bool drained = !cursor.empty() && co_await drainedScope(shard, term);
    if (!drained) co_await requestFinish(shard, term);
    auto answer = co_await io.uploadedFor(shard, term, cursor, pageLimit);
    KJ_REQUIRE(live(shard.namespaceId), "inactive namespace");
    KJ_REQUIRE(answer.next.empty() || answer.next != cursor, "stalled finish cursor");
    KJ_REQUIRE(answer.shard == shard && answer.term == term && answer.databases.size() <= pageLimit);
    for (auto& db : answer.databases)
      KJ_REQUIRE(db.object.namespaceId == shard.namespaceId && placed(db, shard.number), "misplaced database");
    kj::Vector<kj::Promise<void>> facets;
    for (auto& db : answer.databases)
      if (db.number) facets.add(checkAnswerFacet({db, shard.number, term}));
    co_await kj::joinPromises(facets.releaseAsArray());
    KJ_REQUIRE(live(shard.namespaceId), "inactive namespace");
    answer.nodeId = nodeId;
    if (!answer.next.empty()) answer.next = prefix + answer.next;
    co_return answer;
  }

  // The log owns both stages from acceptance. Cancelling a successor's
  // page request drops only its branch, including during the fence wait.
  kj::Promise<void> requestFinish(const Shard& shard, Term term) {
    auto [it, inserted] = completing.try_emplace(fence(shard, term), nullptr);
    if (inserted) return run(it->second, [&] { return finishWork(shard, term); });
    return it->second.addBranch();
  }

  kj::Promise<void> finishWork(Shard shard, Term term) {
    KJ_DEFER(completing.erase(fence(shard, term)));
    co_await requestClose(shard, term);
    co_await drain(PartnerScope{shard, term}, 0, true);
    unfinished.erase(fence(shard, term));
  }

  kj::Promise<void> requestClose(const Shard& shard, Term term) {
    auto key = fence(shard, term);
    // Never evict a refusal, even if settling a write or persisting
    // the fence failed. Apply backpressure before taking a new request.
    if (!closing.contains(key) && closing.size() >= limits.pendingFences && !io.fenced(shard, term))
      KJ_FAIL_REQUIRE("too many pending term refusals");
    // A durable refusal frees only the fence slot. Reserve enough space
    // for its page and retry key before accepting the first request.
    if (!unfinished.contains(key) && unfinished.size() >= limits.pendingScopes)
      KJ_FAIL_REQUIRE("too many outstanding partner finishes", term, closing.size(), unfinished.size());
    auto [it, inserted] = finishing.try_emplace(key, nullptr);
    if (inserted) {
      unfinished.insert(key);
      closing.insert(key);
      return run(it->second, [&] { return close(shard, term); });
    }
    return it->second.addBranch();
  }

  kj::Promise<void> scan(uint64_t now) {
    KJ_DEFER(scanning.reset());
    co_await drain({}, now, io.diskFull());
  }

  kj::Promise<void> checkReady(Checks::iterator it) {
    KJ_DEFER(checking.erase(it); resumeChecks());
    auto now = *pendingTime;
    pendingTime.reset();
    co_await drain({}, now, std::exchange(pendingPressure, false), true);
  }

  // One supplemental walk per recovery slot. A burst of ticks while
  // different pages wait for slots can fill all these walks. Completed
  // walks waiting on trims can cede their place within the shared page
  // allowance. Beyond it, coalesce deadlines and pressure until a walk
  // ends or another slot returns.
  bool canCheck() const {
    if (!recoveryUploads.available) return false;
    auto walks = checking.size();
    uint32_t remaining = PAGE;
    for (auto* window : completedScans) {
      if (window->active <= remaining) {
        remaining -= window->active;
        --walks;
      }
    }
    return walks < limits.recoveryUploads;
  }

  kj::Promise<void> startCheck() {
    auto it = checking.emplace(checking.end(), nullptr);
    return run(*it, [&] { return checkReady(it); });
  }

  void resumeChecks() {
    if (!stopping && pendingTime && canCheck()) tasks.add(startCheck());
  }

  bool draining(const Shard& shard, Term term) const {
    auto it = streams.lower_bound(StreamId{{{shard.namespaceId, ""}, 0}, shard.number, term});
    while (it != streams.end()) {
      auto& [id, stream] = *it++;
      if (id.term != term || id.scope() != shard) break;
      if (stream.uploading || stream.trimming || stream.discarding) {
        // A durable trim may have removed this row from the scoped
        // journal even though its reply is still in flight.
        auto row = io.lookup(id.position(0));
        // Deleted scopes also enumerate metadata-only rows so that a
        // scoped scan would join the same discard.
        if (row && (row->firstRetained || stream.deleted || !live(shard.namespaceId))) return true;
      }
    }
    return false;
  }

  void discoverFenced() {
    // A restarted departure has no in-memory retry keys. A fence and
    // retained frames are the durable work list. Look past a stalled
    // departure page without reading WAL or staging another global drain.
    std::exception_ptr failure;
    size_t remaining = 16;
    while (remaining && unfinished.size() < limits.pendingScopes) {
      auto limit = uint32_t(std::min(remaining, limits.pendingScopes - unfinished.size()));
      auto page = io.recover({}, departureCursor, limit);
      KJ_REQUIRE(page.positions.size() <= limit && (page.next.empty() || page.next != departureCursor));
      for (auto& entry : page.positions) {
        auto& pos = entry.durable;
        Shard shard{pos.database.object.namespaceId, pos.shard};
        auto key = fence(shard, pos.term);
        // A scoped drain starts at its first row. Even a later database
        // of A must not reserve the last slot to join A's stalled create.
        try {
          if (!unfinished.contains(key) && io.fenced(shard, pos.term) && !draining(shard, pos.term))
            tasks.add(requestFinish(shard, pos.term));
        } catch (...) {
          // Preserve the failed scope for a later pass. An independent
          // refusal further along this cursor can still make progress.
          if (!failure) failure = std::current_exception();
        }
      }
      // Save the exact continuation even if this batch had no fences.
      // Limit the metadata work per tick as well as the active drains.
      departureCursor = std::move(page.next);
      remaining -= page.positions.size();
      if (departureCursor.empty() || page.positions.empty()) break;
    }
    if (failure) std::rethrow_exception(failure);
  }

  void retryUploads() {
    if (unfinished.empty()) return;
    auto it = lastUploadRetry ? unfinished.upper_bound(*lastUploadRetry) : unfinished.begin();
    std::vector<Fence> batch;
    for (size_t i = 0; i < unfinished.size() && batch.size() < 16; ++i) {
      if (it == unfinished.end()) it = unfinished.begin();
      auto& key = *it++;
      if (!closing.contains(key) && !completing.contains(key)) batch.push_back(key);
    }
    if (!batch.empty()) lastUploadRetry = batch.back();
    for (auto& [ns, number, term] : batch)
      tasks.add(requestFinish({ns, number}, term));
  }

  kj::Promise<void> tick(uint64_t now) {
    // The successor can finish with other partners and never ask again.
    // Rotate through stalled decisions so one failing term cannot consume
    // every tick. Snapshot the keys before starting work that may erase them.
    kj::Vector<kj::Promise<void>> jobs;
    expire(now, jobs);
    retryUploads();
    if (!closing.empty()) {
      auto it = lastRetry ? closing.upper_bound(*lastRetry) : closing.begin();
      std::vector<Fence> batch;
      auto count = std::min<size_t>(16, closing.size());
      for (size_t i = 0; i < count; ++i) {
        if (it == closing.end()) it = closing.begin();
        batch.push_back(*it++);
      }
      lastRetry = batch.back();
      for (auto& key : batch) {
        if (finishing.contains(key)) continue;
        auto& [ns, number, term] = key;
        jobs.add(requestClose({ns, number}, term));
      }
    }
    // Never tie the next batch of fence retries to a departure upload.
    if (!stopping) {
      if (!scanning && checking.empty()) {
        jobs.add(run(scanning.emplace(nullptr), [&] { return scan(now); }));
      } else {
        pendingTime = std::max(now, pendingTime.value_or(0));
        pendingPressure |= io.diskFull();
        if (canCheck()) jobs.add(startCheck());
        else jobs.add(checking.empty() ? scanning->addBranch() : checking.back().addBranch());
      }
    } else {
      if (drainRequested && !leaving) tasks.add(leavePermanently());
      discoverFenced();
    }
    co_await kj::joinPromises(jobs.releaseAsArray());
  }

  kj::Promise<void> settle(std::optional<Fence> scope) {
    kj::Vector<kj::Promise<PartnerReply>> writes;
    kj::Vector<kj::Promise<void>> discards;
    auto it = streams.begin();
    if (scope) {
      auto& [ns, shard, term] = *scope;
      it = streams.lower_bound(StreamId{{{ns, ""}, 0}, shard, term});
    }
    while (it != streams.end()) {
      auto& [id, stream] = *it++;
      ++settlementVisits;
      if (scope && fence(id.scope(), id.term) != *scope) break;
      discardThrough(stream, UINT64_MAX);
      if (stream.discarding) {
        discards.add(stream.discarding->addBranch());
      } else if (stream.needsDiscard || (!stream.writing.empty() && !live(id.database.object.namespaceId))) {
        discards.add(discardDeleted(id.position(0)));
        continue;
      }
      for (auto& [n, write] : stream.writing) writes.add(write.reply.addBranch());
      if (!stream.discarding && !stream.workerCharges.empty()) discards.add(settleWorkers(id, stream));
      else release(id, stream);
    }
    if (discards.size()) co_await kj::joinPromises(discards.releaseAsArray());
    co_await kj::joinPromises(writes.releaseAsArray());
  }

  kj::Promise<void> close(Shard shard, Term term) {
    KJ_DEFER(finishing.erase(fence(shard, term)));
    if (!io.fenced(shard, term)) {
      co_await settle(fence(shard, term));
      co_await io.fenceAndFlush(shard, term);
    }
    closing.erase(fence(shard, term));
    // Keep the handoff in the owned fence task. Even the tick that
    // retried it can disappear before persistence completes. A departure
    // scan may be stuck on an unrelated page. Only an active finish for
    // this exact scope already owns the required upload.
    if (!completing.contains(fence(shard, term)))
      tasks.add(requestFinish(shard, term));
  }

  void stopAppends() {
    stopping = true;
    if (!slots.empty()) {
      for (auto it = streams.begin(); it != streams.end();) {
        auto& [id, stream] = *it++;
        discardThrough(stream, UINT64_MAX);
        release(id, stream);
      }
    }
  }

  kj::Promise<void> leavePermanently() {
    stopAppends();
    drainRequested = true;
    if (leaving) return leaving->addBranch();
    return run(leaving.emplace(nullptr), [this] { return stopAndDrain(); });
  }

  kj::Promise<void> stopAndDrain() {
    KJ_DEFER(leaving.reset());
    if (!io.admissionClosed()) co_await io.closeAdmissionAndFlush();
    co_await settle(std::nullopt);
    co_await drain({}, 0, true);
  }
};

PartnerAttempt::~PartnerAttempt() { abandon(); }

void PartnerAttempt::abandon() {
  started = true;
  if (auto remove = std::exchange(release, {})) remove();
}

PartnerLog::PartnerLog(std::string nodeId, PartnerIO& io, uint64_t interval, uint64_t limit,
    const ltx::Codec& codec, PartnerLimits limits)
    : state(std::make_unique<State>(std::move(nodeId), io, interval, limit, codec, limits)) {}
PartnerLog::~PartnerLog() = default;

PartnerActivity PartnerLog::activity() const {
  return {state->streams.size(), state->closing.size(), state->settlementVisits,
      state->retained.count, state->retained.bytes, state->unfinished.size(),
      state->queuedUploads, state->slotHandoffs, state->termOver};
}

kj::Promise<PartnerReply> PartnerLog::append(Append part, uint64_t nowMs, PartnerAttempt* attempt) {
  if (!state->io.membershipValid()) {
    if (attempt) attempt->abandon();
    return PartnerReply{PartnerReply::LEASE_EXPIRED, {}};
  }
  // Check at the consumer end of each branch, never on the shared flush.
  return kj::evalNow([&] { return state->append(part, nowMs, attempt); }).then(
      [epoch = std::weak_ptr(state->epoch)](PartnerReply reply) {
    auto current = epoch.lock();
    if (!reply.cumulative) return reply;
    if (!current) return PartnerReply{PartnerReply::LEASE_EXPIRED, {}};
    if (current->io.namespaceState(reply.cumulative->database.object.namespaceId).status
        != PartnerNamespace::REGISTERED) return PartnerReply{PartnerReply::INVALID, {}};
    if (current->state.closedFacet(*reply.cumulative)) return PartnerReply{PartnerReply::INVALID, {}};
    // Even a synchronous namespace lookup can cross the lease boundary.
    if (!current->io.membershipValid()) return PartnerReply{PartnerReply::LEASE_EXPIRED, {}};
    return reply;
  });
}

kj::Promise<void> PartnerLog::uploaded(PartnerPosition pos, uint64_t nowMs) {
  return state->canceler.wrap(state->uploaded(std::move(pos), nowMs));
}

kj::Promise<void> PartnerLog::tick(uint64_t nowMs) {
  return state->canceler.wrap(state->tick(nowMs));
}

kj::Promise<PartnerPage> PartnerLog::finish(Shard shard, Term previous, Term successor,
    std::string cursor, uint32_t limit) {
  return state->canceler.wrap(state->finish(std::move(shard), previous, successor, std::move(cursor), limit));
}

kj::Promise<void> PartnerLog::closeForDeparture() {
  state->stopAppends();
  if (!state->io.admissionClosed()) co_await state->io.closeAdmissionAndFlush();
  KJ_REQUIRE(state->io.admissionClosed(), "unconfirmed partner closure");
}

kj::Promise<void> PartnerLog::settleForDeparture() {
  KJ_REQUIRE(state->stopping && state->io.admissionClosed(), "partner admission still open");
  return state->settle(std::nullopt);
}

kj::Promise<void> PartnerLog::leavePermanently() {
  return state->leavePermanently();
}
}  // namespace coworkerd::data
