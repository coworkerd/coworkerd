#include "commit-guard.h"

#include <kj/debug.h>

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <limits>
#include <memory>
#include <new>
#include <optional>
#include <string>
#include <thread>
#include <utility>
#include <variant>
#include <vector>

// Deterministic allocation-failure fault injector for testAllocationFailureSafety().
// Inactive (0) everywhere else in the test binary.
namespace {
thread_local uint64_t gFailAllocCountdown = 0;
thread_local bool gFailAllAllocs = false;
thread_local bool gLatchFailAllOnTrigger = false;

void* checkedAlloc(std::size_t size, std::size_t alignment = 0) {
  if (gFailAllAllocs) {
    throw std::bad_alloc();
  }
  if (gFailAllocCountdown > 0) {
    if (--gFailAllocCountdown == 0) {
      if (gLatchFailAllOnTrigger) gFailAllAllocs = true;
      throw std::bad_alloc();
    }
  }
  const std::size_t allocSize = size == 0 ? 1 : size;
  void* ptr = nullptr;
  if (alignment > alignof(std::max_align_t)) {
    const std::size_t rounded = ((allocSize + alignment - 1) / alignment) * alignment;
    ptr = std::aligned_alloc(alignment, rounded);
  } else {
    ptr = std::malloc(allocSize);
  }
  if (!ptr) throw std::bad_alloc();
  return ptr;
}

struct ScopedAllocFaultReset {
  ~ScopedAllocFaultReset() {
    gFailAllocCountdown = 0;
    gFailAllAllocs = false;
    gLatchFailAllOnTrigger = false;
  }
};
}  // namespace

#if !defined(__SANITIZE_ADDRESS__) && !defined(__SANITIZE_THREAD__)
void* operator new(std::size_t size) { return checkedAlloc(size); }
void* operator new[](std::size_t size) { return checkedAlloc(size); }
void* operator new(std::size_t size, std::align_val_t align) {
  return checkedAlloc(size, static_cast<std::size_t>(align));
}
void* operator new[](std::size_t size, std::align_val_t align) {
  return checkedAlloc(size, static_cast<std::size_t>(align));
}
void operator delete(void* ptr) noexcept { std::free(ptr); }
void operator delete[](void* ptr) noexcept { std::free(ptr); }
void operator delete(void* ptr, std::size_t) noexcept { std::free(ptr); }
void operator delete[](void* ptr, std::size_t) noexcept { std::free(ptr); }
void operator delete(void* ptr, std::align_val_t) noexcept { std::free(ptr); }
void operator delete[](void* ptr, std::align_val_t) noexcept { std::free(ptr); }
void operator delete(void* ptr, std::size_t, std::align_val_t) noexcept { std::free(ptr); }
void operator delete[](void* ptr, std::size_t, std::align_val_t) noexcept { std::free(ptr); }
#endif

namespace coworkerd::data {
namespace {

enum class TxnOutcome { CONFIRMED, NOT_CONFIRMED, ROLLED_BACK };

struct FakeNodeUpload {
  struct HandedOffRecord {
    Database database;
    uint64_t term = 0;
    uint64_t commitNumber = 0;
    uint64_t bytes = 0;
    bool settled = false;
  };

  explicit FakeNodeUpload(uint64_t limitBytes): limitBytes(limitBytes) {}

  bool reserve(uint64_t bytes) {
    if (bytes > limitBytes || usedBytes > limitBytes - bytes) return false;
    usedBytes += bytes;
    return true;
  }

  void release(uint64_t bytes) {
    KJ_REQUIRE(usedBytes >= bytes, usedBytes, bytes);
    usedBytes -= bytes;
  }

  void handOffConsumed(const Database& database, uint64_t term, uint64_t commitNumber,
      uint64_t bytes) {
    handedOff.push_back(HandedOffRecord{database, term, commitNumber, bytes, false});
  }

  // Settles handed-off consumed records of `(database, term)` covered through
  // `uploadedCommit` exactly once (idempotent on repeated coverage notifications).
  void settleUploadedThrough(const Database& database, uint64_t term, uint64_t uploadedCommit) {
    for (auto& rec : handedOff) {
      if (!rec.settled && rec.database == database && rec.term == term &&
          rec.commitNumber <= uploadedCommit) {
        rec.settled = true;
        release(rec.bytes);
      }
    }
  }

  uint64_t limitBytes;
  uint64_t usedBytes = 0;
  std::vector<HandedOffRecord> handedOff;
};

class FakePendingAdmission final: public PendingAdmission {
public:
  struct State {
    State(PendingLimits limits, FakeNodeUpload& nodeUpload, uint64_t term,
        Database database, uint64_t startingCommitNumber)
        : limits(limits), nodeUpload(nodeUpload), term(term),
          database(std::move(database)), nextCommitNumber(startingCommitNumber) {
      KJ_REQUIRE(nextCommitNumber >= 1, "commit numbers start at 1 (durable-data §§2, 9.1)");
    }

    ~State() {
      // Tear down: release ONLY still-outstanding UNCONSUMED reservations from
      // the shared node upload budget. Consumed records are handed off keyed by
      // (database, term, commitNumber) and survive teardown until exact upload
      // coverage settles them (owner-log.h:115-117).
      if (unconsumedBytes > 0) {
        nodeUpload.release(unconsumedBytes);
        pendingBytes -= unconsumedBytes;
        pendingCount -= unconsumedCount;
        unconsumedBytes = 0;
        unconsumedCount = 0;
      }
      for (size_t i = 0; i < committedBytes.size(); ++i) {
        nodeUpload.handOffConsumed(database, term, committedNumbers[i], committedBytes[i]);
      }
    }

    PendingLimits limits;
    FakeNodeUpload& nodeUpload;
    uint64_t term;
    Database database;
    bool active = true;
    uint64_t nowMs = 0;
    uint64_t nextCommitNumber = 1;
    uint64_t reserveCalls = 0;
    uint64_t pendingBytes = 0;
    uint64_t pendingCount = 0;
    uint64_t unconsumedBytes = 0;
    uint64_t unconsumedCount = 0;
    std::vector<uint64_t> committedStartMs;
    std::vector<uint64_t> committedBytes;
    std::vector<uint64_t> committedNumbers;
    bool issueUncoveredTicket = false;
    uint64_t ticketAllowanceOverride = 0;
    const PendingAdmission* ticketIssuerOverride = nullptr;
    std::optional<uint64_t> ticketTermOverride;

    uint64_t oldestAgeMs() const {
      if (committedStartMs.empty() || nowMs < committedStartMs.front()) return 0;
      return nowMs - committedStartMs.front();
    }
  };

  class FakeTicket final: public PendingReservation {
  public:
    FakeTicket(std::weak_ptr<State> state, const PendingAdmission* issuer,
        uint64_t term, uint64_t reservedBytes, uint64_t coveredBytes)
        : state(std::move(state)), issuer(issuer), term(term),
          reservedBytes(reservedBytes), coveredBytes(coveredBytes) {}

    void activate() noexcept { active = true; }

    ~FakeTicket() override {
      if (!active || consumed) return;
      auto locked = state.lock();
      if (!locked) return;
      KJ_REQUIRE(locked->pendingBytes >= reservedBytes);
      KJ_REQUIRE(locked->pendingCount >= 1);
      KJ_REQUIRE(locked->unconsumedBytes >= reservedBytes);
      KJ_REQUIRE(locked->unconsumedCount >= 1);
      locked->pendingBytes -= reservedBytes;
      locked->pendingCount -= 1;
      locked->unconsumedBytes -= reservedBytes;
      locked->unconsumedCount -= 1;
      locked->nodeUpload.release(reservedBytes);
    }

    bool covers(const PendingAdmission& candidate, uint64_t recordBytes) const override {
      if (!active || consumed || &candidate != issuer || recordBytes > coveredBytes) return false;
      auto locked = state.lock();
      return locked && locked->active && locked->term == term;
    }

    uint64_t consume(const PendingAdmission& candidate, uint64_t recordBytes) {
      KJ_REQUIRE(covers(candidate, recordBytes), "ticket does not cover commit");
      consumed = true;
      return reservedBytes;
    }

  private:
    std::weak_ptr<State> state;
    const PendingAdmission* issuer;
    uint64_t term;
    uint64_t reservedBytes;
    uint64_t coveredBytes;
    bool active = false;
    bool consumed = false;
  };

  FakePendingAdmission(PendingLimits limits, FakeNodeUpload& nodeUpload, uint64_t term = 1,
      Database database = {}, uint64_t startingCommitNumber = 1)
      : state(std::make_shared<State>(limits, nodeUpload, term, std::move(database),
            startingCommitNumber)) {}

  Admission reserve(uint64_t recordBytes) override {
    ++state->reserveCalls;
    if (!state->active) return Refusal::TERM_INACTIVE;
    if (state->oldestAgeMs() >= state->limits.ageMs && state->limits.ageMs > 0 && !state->committedStartMs.empty()) {
      return Refusal::PENDING_AGE;
    }
    if (state->pendingCount >= state->limits.count) return Refusal::PENDING_COUNT;
    if (recordBytes > state->limits.bytes || state->pendingBytes > state->limits.bytes - recordBytes) {
      return Refusal::PENDING_BYTES;
    }
    const uint64_t covered = state->issueUncoveredTicket
        ? state->ticketAllowanceOverride
        : recordBytes;
    const PendingAdmission* issuerPtr = state->ticketIssuerOverride
        ? state->ticketIssuerOverride
        : this;
    const uint64_t ticketTerm = state->ticketTermOverride.value_or(state->term);

    // Allocate ticket BEFORE debiting nodeUpload/pendingBytes so bad_alloc never leaks.
    auto ticket = std::make_unique<FakeTicket>(state, issuerPtr, ticketTerm, recordBytes, covered);
    if (!state->nodeUpload.reserve(recordBytes)) return Refusal::NODE_UNUPLOADED_BYTES;
    state->pendingBytes += recordBytes;
    state->pendingCount += 1;
    state->unconsumedBytes += recordBytes;
    state->unconsumedCount += 1;
    ticket->activate();
    return Ticket(std::move(ticket));
  }

  uint64_t commitTicket(Ticket ticket, uint64_t recordBytes) {
    auto* raw = dynamic_cast<FakeTicket*>(ticket.get());
    KJ_REQUIRE(raw != nullptr, "unexpected ticket implementation");
    const uint64_t charged = raw->consume(*this, recordBytes);
    KJ_REQUIRE(state->unconsumedBytes >= charged && state->unconsumedCount >= 1);
    state->unconsumedBytes -= charged;
    state->unconsumedCount -= 1;
    const uint64_t commitNo = state->nextCommitNumber++;
    state->committedStartMs.push_back(state->nowMs);
    state->committedBytes.push_back(charged);
    state->committedNumbers.push_back(commitNo);
    return commitNo;
  }

  void confirmAndUploadAll() {
    for (uint64_t bytes : state->committedBytes) {
      KJ_REQUIRE(state->pendingBytes >= bytes);
      KJ_REQUIRE(state->pendingCount >= 1);
      state->pendingBytes -= bytes;
      state->pendingCount -= 1;
      state->nodeUpload.release(bytes);
    }
    state->committedStartMs.clear();
    state->committedBytes.clear();
    state->committedNumbers.clear();
  }

  Pending pending() const {
    return Pending{state->pendingBytes, state->pendingCount, state->oldestAgeMs()};
  }

  std::shared_ptr<State> state;
};

// Separate persisted durable image vs. live in-memory counters so reopen()
// actually reloads from persisted storage and exposes any leaked durable frame.
struct DurableDiskImage {
  uint32_t pageSize = 4096;
  uint32_t pageCount = 0;
  uint64_t commitNumber = 0;
  uint64_t checksum = 0x123456789abcdef0ull;
  uint64_t partnerMessages = 0;
  uint64_t committedFrames = 0;
  bool operator==(const DurableDiskImage&) const = default;
};

struct FakeDurableDb {
  Database id;
  DurableDiskImage live;
  std::shared_ptr<DurableDiskImage> persisted = std::make_shared<DurableDiskImage>();

  static FakeDurableDb create(Database id, uint32_t pageSize, uint32_t pageCount) {
    FakeDurableDb db;
    db.id = std::move(id);
    db.live.pageSize = pageSize;
    db.live.pageCount = pageCount;
    *db.persisted = db.live;
    return db;
  }

  uint64_t bytes() const { return uint64_t{live.pageSize} * uint64_t{live.pageCount}; }
  DurableDiskImage snapshot() const { return live; }

  // Reopen discards live in-memory counters and reloads strictly from persisted disk image.
  FakeDurableDb reopen() const {
    FakeDurableDb reopened;
    reopened.id = id;
    reopened.persisted = persisted;
    reopened.live = *persisted;
    return reopened;
  }
};

struct TransactionResult {
  std::variant<TxnOutcome, Refusal> status;
};

TransactionResult executeTransaction(FakeDurableDb& db, uint32_t nextPageCount,
    uint64_t frameBytes, uint64_t metadataBytes, GrowthAccount& account,
    FakePendingAdmission& admission, bool sqliteRollsBack = false,
    bool partnerTimesOut = false, bool cancelAfterCommit = false,
    uint64_t encodedSmallLogBytes = 0, uint32_t distinctPages = 0) {
  const ProposedCommit proposed{
    .previousBytes = db.bytes(),
    .recordBytes = frameBytes + metadataBytes,
    .pageSize = db.live.pageSize,
    .finalPageCount = nextPageCount,
    .encodedSmallLogBytes = encodedSmallLogBytes,
    .distinctPages = distinctPages,
  };
  const uint64_t pendingCountBefore = admission.pending().count;
  const uint64_t expectedGrowth = uint64_t{db.live.pageSize} * uint64_t{nextPageCount} > db.bytes()
      ? uint64_t{db.live.pageSize} * uint64_t{nextPageCount} - db.bytes()
      : 0;
  const uint64_t reservedObjBefore = account.reservedObjectBytes(db.id.object);

  auto decision = reserveCommit(db.id, proposed, account, admission);
  if (auto* refusal = std::get_if<Refusal>(&decision)) {
    return {*refusal};
  }
  auto reserved = std::move(std::get<ReservedCommit>(decision));

  // Verify BOTH growth and pending reservations are actively held prior to commit/rollback.
  KJ_REQUIRE(reserved.pending->covers(admission, proposed.recordBytes));
  KJ_REQUIRE(admission.pending().count == pendingCountBefore + 1);
  KJ_REQUIRE(account.reservedObjectBytes(db.id.object) == reservedObjBefore + expectedGrowth);

  if (sqliteRollsBack) {
    // Drop reserved commit without committing growth or passing ticket.
    reserved.growth.reset();
    reserved.pending.reset();
    return {TxnOutcome::ROLLED_BACK};
  }

  // SQLite commits durably to persisted image + live counters, then consumes holds once.
  // Deliberately does NOT repair GrowthAccount with setDatabaseBytes(): growth->commit()
  // must publish both growth and shrinks/resets on its own.
  db.live.pageCount = nextPageCount;
  db.live.commitNumber += 1;
  db.live.checksum = (db.live.checksum * 1315423911ull) ^ (db.live.commitNumber + nextPageCount + frameBytes);
  db.live.committedFrames += frameBytes / db.live.pageSize + 1;
  db.live.partnerMessages += 1;
  *db.persisted = db.live;

  reserved.growth->commit();
  admission.commitTicket(std::move(reserved.pending), proposed.recordBytes);
  if (cancelAfterCommit || partnerTimesOut) {
    return {TxnOutcome::NOT_CONFIRMED};
  }
  admission.confirmAndUploadAll();
  return {TxnOutcome::CONFIRMED};
}

Database makeDb(std::string ns, std::string obj, uint32_t num) {
  return Database{Object{std::move(ns), std::move(obj)}, num};
}

void testDefaultPendingLimits() {
  const auto standard = defaultPendingLimits(5000);
  KJ_REQUIRE(standard.bytes == (128ull << 20));
  KJ_REQUIRE(standard.count == 1024);
  KJ_REQUIRE(standard.ageMs == 5000);

  const auto custom = defaultPendingLimits(725);
  KJ_REQUIRE(custom.bytes == (128ull << 20));
  KJ_REQUIRE(custom.count == 1024);
  KJ_REQUIRE(custom.ageMs == 725);
}

void testBeforeCommitAndEncodedSmallLogBounds() {
  constexpr uint32_t PAGE = 4096;
  constexpr uint64_t RECORD_LIMIT = 64 * 1024;

  // Exact fit on object limit, tenant quota, and record limit.
  {
    const CommitBudget budget{.tenantBytesFree = 2 * PAGE, .objectBytesFree = 2 * PAGE, .recordLimit = RECORD_LIMIT};
    const ProposedCommit exact{
      .previousBytes = 4 * PAGE,
      .recordBytes = RECORD_LIMIT,
      .pageSize = PAGE,
      .finalPageCount = 6,
    };
    KJ_REQUIRE(!beforeCommit(budget, exact).has_value(), "exact fit must be admitted");
  }

  // One page over object limit (even when tenant quota has room).
  {
    const CommitBudget budget{.tenantBytesFree = 100 * PAGE, .objectBytesFree = 2 * PAGE, .recordLimit = RECORD_LIMIT};
    const ProposedCommit onePageOver{
      .previousBytes = 4 * PAGE,
      .recordBytes = PAGE + 128,
      .pageSize = PAGE,
      .finalPageCount = 7,
    };
    KJ_REQUIRE(beforeCommit(budget, onePageOver) == Refusal::OBJECT_SIZE);
  }

  // One byte over object limit.
  {
    const CommitBudget budget{.tenantBytesFree = 100 * PAGE, .objectBytesFree = PAGE - 1, .recordLimit = RECORD_LIMIT};
    const ProposedCommit oneByteOver{
      .previousBytes = 0,
      .recordBytes = PAGE + 64,
      .pageSize = PAGE,
      .finalPageCount = 1,
    };
    KJ_REQUIRE(beforeCommit(budget, oneByteOver) == Refusal::OBJECT_SIZE);
  }

  // One page over tenant quota (even when object limit has room).
  {
    const CommitBudget budget{.tenantBytesFree = 2 * PAGE, .objectBytesFree = 100 * PAGE, .recordLimit = RECORD_LIMIT};
    const ProposedCommit onePageOver{
      .previousBytes = 4 * PAGE,
      .recordBytes = PAGE + 128,
      .pageSize = PAGE,
      .finalPageCount = 7,
    };
    KJ_REQUIRE(beforeCommit(budget, onePageOver) == Refusal::QUOTA);
  }

  // Non-growing writes (reuse, shrink, reset/delete) remain allowed when already over object & tenant limits.
  {
    const CommitBudget overBoth{.tenantBytesFree = 0, .objectBytesFree = 0, .recordLimit = RECORD_LIMIT};
    const ProposedCommit reuse{.previousBytes = 8 * PAGE, .recordBytes = 2 * PAGE + 128, .pageSize = PAGE, .finalPageCount = 8};
    const ProposedCommit shrink{.previousBytes = 8 * PAGE, .recordBytes = PAGE + 128, .pageSize = PAGE, .finalPageCount = 3};
    const ProposedCommit resetOrDelete{.previousBytes = 8 * PAGE, .recordBytes = 256, .pageSize = PAGE, .finalPageCount = 0};
    const ProposedCommit tinyGrowth{.previousBytes = 8 * PAGE, .recordBytes = PAGE + 128, .pageSize = PAGE, .finalPageCount = 9};
    KJ_REQUIRE(!beforeCommit(overBoth, reuse).has_value(), "reuse must be allowed over quota");
    KJ_REQUIRE(!beforeCommit(overBoth, shrink).has_value(), "shrink must be allowed over quota");
    KJ_REQUIRE(!beforeCommit(overBoth, resetOrDelete).has_value(), "reset/delete must be allowed over quota");
    KJ_REQUIRE(beforeCommit(overBoth, tinyGrowth) == Refusal::OBJECT_SIZE);
  }

  // Whole-record check: raw frame chunk fits, framing + metadata alone pushes record over limit.
  {
    const CommitBudget plenty{.tenantBytesFree = 100 * PAGE, .objectBytesFree = 100 * PAGE, .recordLimit = RECORD_LIMIT};
    constexpr uint64_t CHUNK_BYTES = RECORD_LIMIT - 64;
    constexpr uint64_t METADATA_BYTES = 65;
    static_assert(CHUNK_BYTES < RECORD_LIMIT);
    static_assert(CHUNK_BYTES + METADATA_BYTES == RECORD_LIMIT + 1);

    const ProposedCommit reuseRecordOver{
      .previousBytes = 16 * PAGE,
      .recordBytes = CHUNK_BYTES + METADATA_BYTES,
      .pageSize = PAGE,
      .finalPageCount = 16,
    };
    const ProposedCommit shrinkRecordOver{
      .previousBytes = 16 * PAGE,
      .recordBytes = CHUNK_BYTES + METADATA_BYTES,
      .pageSize = PAGE,
      .finalPageCount = 1,
    };
    const ProposedCommit exactWholeRecord{
      .previousBytes = 16 * PAGE,
      .recordBytes = CHUNK_BYTES + 64,
      .pageSize = PAGE,
      .finalPageCount = 16,
    };
    KJ_REQUIRE(beforeCommit(plenty, reuseRecordOver) == Refusal::RECORD_SIZE);
    KJ_REQUIRE(beforeCommit(plenty, shrinkRecordOver) == Refusal::RECORD_SIZE);
    KJ_REQUIRE(!beforeCommit(plenty, exactWholeRecord).has_value());
  }

  // Encoded small-log single-request bound (§§8, 12):
  // Raise peer recordLimit to 80 MiB and submit 18,432 distinct incompressible 4 KiB pages.
  // WAL fits in 80 MiB, yet the encoded single-commit LTX small log exceeds 68 MiB -> RECORD_SIZE.
  {
    constexpr uint64_t PEER_80_MIB = 80ull << 20;
    constexpr uint32_t DISTINCT_PAGES = 18432;
    const uint64_t walBytes = uint64_t{DISTINCT_PAGES} * (24ull + PAGE) + 256;
    KJ_REQUIRE(walBytes < PEER_80_MIB);
    const uint64_t encodedUpper = maxEncodedSmallLogBytes(PAGE, DISTINCT_PAGES, DISTINCT_PAGES);
    KJ_REQUIRE(encodedUpper > DEFAULT_ENCODED_SMALL_LOG_LIMIT);

    const CommitBudget raisedPeer{
      .tenantBytesFree = 1ull << 30,
      .objectBytesFree = 1ull << 30,
      .recordLimit = PEER_80_MIB,
      .encodedSmallLogLimit = DEFAULT_ENCODED_SMALL_LOG_LIMIT,
    };
    const ProposedCommit largeCommitByPages{
      .previousBytes = uint64_t{DISTINCT_PAGES} * PAGE,
      .recordBytes = walBytes,
      .pageSize = PAGE,
      .finalPageCount = DISTINCT_PAGES,
      .encodedSmallLogBytes = 0,
      .distinctPages = DISTINCT_PAGES,
    };
    KJ_REQUIRE(beforeCommit(raisedPeer, largeCommitByPages) == Refusal::RECORD_SIZE,
        "commit exceeding 68 MiB encoded small log must be refused even when peer limit is 80 MiB");

    // Exact encoded fit and one encoded byte over (including page index and trailer).
    const uint64_t smallEncoded = maxEncodedSmallLogBytes(PAGE, 4, 4);
    const uint64_t headerAndPagesOnly = 100 + 4 * (10 + PAGE + PAGE / 255 + 16) + 6;
    KJ_REQUIRE(smallEncoded > headerAndPagesOnly, "index + trailer must contribute to encoded bound");

    const CommitBudget exactEncodedBudget{
      .tenantBytesFree = 1ull << 30,
      .objectBytesFree = 1ull << 30,
      .recordLimit = PEER_80_MIB,
      .encodedSmallLogLimit = smallEncoded,
    };
    const CommitBudget oneByteShortEncodedBudget{
      .tenantBytesFree = 1ull << 30,
      .objectBytesFree = 1ull << 30,
      .recordLimit = PEER_80_MIB,
      .encodedSmallLogLimit = smallEncoded - 1,
    };
    const ProposedCommit fourPagesAuto{
      .previousBytes = 4 * PAGE,
      .recordBytes = 4 * (24 + PAGE),
      .pageSize = PAGE,
      .finalPageCount = 4,
      .encodedSmallLogBytes = 0,
      .distinctPages = 4,
    };
    KJ_REQUIRE(!beforeCommit(exactEncodedBudget, fourPagesAuto).has_value(),
        "exact encoded small-log fit must be admitted");
    KJ_REQUIRE(beforeCommit(oneByteShortEncodedBudget, fourPagesAuto) == Refusal::RECORD_SIZE,
        "one encoded byte over (index/trailer included) must be refused");

    // Explicit encodedSmallLogBytes exact fit vs 1 byte over.
    const ProposedCommit explicitExact{
      .previousBytes = 4 * PAGE,
      .recordBytes = 4 * PAGE,
      .pageSize = PAGE,
      .finalPageCount = 4,
      .encodedSmallLogBytes = DEFAULT_ENCODED_SMALL_LOG_LIMIT,
    };
    const ProposedCommit explicitOneOver{
      .previousBytes = 4 * PAGE,
      .recordBytes = 4 * PAGE,
      .pageSize = PAGE,
      .finalPageCount = 4,
      .encodedSmallLogBytes = DEFAULT_ENCODED_SMALL_LOG_LIMIT + 1,
    };
    KJ_REQUIRE(!beforeCommit(raisedPeer, explicitExact).has_value());
    KJ_REQUIRE(beforeCommit(raisedPeer, explicitOneOver) == Refusal::RECORD_SIZE);

    // Omitted encodedSmallLogBytes & distinctPages (both zero):
    // Set both limits to 4,160 bytes and submit a 4,160-byte record with one
    // incompressible 4,096-byte page. Header + trailer alone exceed 4,160 -> MUST refuse!
    const CommitBudget tight4160{
      .tenantBytesFree = 1ull << 30,
      .objectBytesFree = 1ull << 30,
      .recordLimit = 4160,
      .encodedSmallLogLimit = 4160,
    };
    const ProposedCommit missingEncodedInfo{
      .previousBytes = 0,
      .recordBytes = 4160,
      .pageSize = PAGE,
      .finalPageCount = 1,
      .encodedSmallLogBytes = 0,
      .distinctPages = 0,
    };
    KJ_REQUIRE(beforeCommit(tight4160, missingEncodedInfo) == Refusal::RECORD_SIZE,
        "4,160-byte record with omitted encoded size must be refused when encoded LTX exceeds 4,160");

    // Missing pageSize (0) with both new fields zero leaves encoded bound indeterminate -> refuse.
    const ProposedCommit missingPageSize{
      .previousBytes = 0,
      .recordBytes = 4160,
      .pageSize = 0,
      .finalPageCount = 0,
      .encodedSmallLogBytes = 0,
      .distinctPages = 0,
    };
    KJ_REQUIRE(beforeCommit(raisedPeer, missingPageSize) == Refusal::RECORD_SIZE,
        "missing pageSize with nonzero recordBytes must be refused");

    // Explicit encodedSmallLogBytes == 4160 (caller verified compressed size) fits tight4160.
    const ProposedCommit explicitFit4160{
      .previousBytes = 0,
      .recordBytes = 4160,
      .pageSize = PAGE,
      .finalPageCount = 1,
      .encodedSmallLogBytes = 4160,
      .distinctPages = 1,
    };
    KJ_REQUIRE(!beforeCommit(tight4160, explicitFit4160).has_value());
  }

  // 64-bit multiplication check: pageSize * finalPageCount exceeding 4 GiB must not wrap to 32 bits.
  {
    constexpr uint32_t LARGE_PAGE = 65536;
    constexpr uint32_t PAGES_OVER_4G = 70000;  // 4,587,520,000 bytes (> 2^32)
    const uint64_t expectedBytes = uint64_t{LARGE_PAGE} * uint64_t{PAGES_OVER_4G};
    const CommitBudget budget{.tenantBytesFree = expectedBytes - LARGE_PAGE,
        .objectBytesFree = expectedBytes - LARGE_PAGE, .recordLimit = RECORD_LIMIT};
    const ProposedCommit largeGrow{
      .previousBytes = 0,
      .recordBytes = RECORD_LIMIT,
      .pageSize = LARGE_PAGE,
      .finalPageCount = PAGES_OVER_4G,
    };
    KJ_REQUIRE(beforeCommit(budget, largeGrow) == Refusal::OBJECT_SIZE);
    const CommitBudget exactLarge{.tenantBytesFree = expectedBytes,
        .objectBytesFree = expectedBytes, .recordLimit = RECORD_LIMIT};
    KJ_REQUIRE(!beforeCommit(exactLarge, largeGrow).has_value());
  }

  // Non-default page sizes (e.g. 16 KiB) must be measured with actual pageSize, not hardcoded 4096.
  {
    constexpr uint32_t PAGE_16K = 16384;
    const CommitBudget budget{.tenantBytesFree = PAGE_16K, .objectBytesFree = PAGE_16K, .recordLimit = RECORD_LIMIT};
    const ProposedCommit fit16k{.previousBytes = PAGE_16K, .recordBytes = 512, .pageSize = PAGE_16K, .finalPageCount = 2};
    const ProposedCommit over16k{.previousBytes = PAGE_16K, .recordBytes = 512, .pageSize = PAGE_16K, .finalPageCount = 3};
    KJ_REQUIRE(!beforeCommit(budget, fit16k).has_value());
    KJ_REQUIRE(beforeCommit(budget, over16k) == Refusal::OBJECT_SIZE);
  }

  // Default GrowthLimits bounds (10 GiB objectBytes, 67,104,768 recordLimit, 68 MiB encodedSmallLogLimit).
  {
    GrowthAccount defaults;
    defaults.bindNamespace("ns-def", "tenant-def");
    const auto budget = defaults.available(makeDb("ns-def", "obj-def", 0));
    KJ_REQUIRE(budget.objectBytesFree == (10ull << 30));
    KJ_REQUIRE(budget.recordLimit == 67104768);
    KJ_REQUIRE(budget.encodedSmallLogLimit == (68ull << 20));
    const ProposedCommit exactDefault{.previousBytes = 0, .recordBytes = 67104768, .pageSize = 4096, .finalPageCount = 1};
    const ProposedCommit oneByteOverDefault{.previousBytes = 0, .recordBytes = 67104769, .pageSize = 4096, .finalPageCount = 1};
    KJ_REQUIRE(!beforeCommit(budget, exactDefault).has_value());
    KJ_REQUIRE(beforeCommit(budget, oneByteOverDefault) == Refusal::RECORD_SIZE);
  }
}

void testShrinkPublishesReductionAndRollbackRetainsCharge() {
  constexpr uint32_t PAGE = 4096;
  const Database root = makeDb("ns-shrink", "obj-s", 0);
  const Database facet = makeDb("ns-shrink", "obj-s", 1);

  GrowthAccount account({.objectBytes = 2 * PAGE, .recordLimit = 64 * 1024});
  account.bindNamespace("ns-shrink", "tenant-s");
  account.setTenantQuota("tenant-s", 2 * PAGE);
  account.setDatabaseBytes(root, 2 * PAGE);

  FakeNodeUpload nodeUpload(64 * 1024);
  FakePendingAdmission admRoot(defaultPendingLimits(5000), nodeUpload);
  FakePendingAdmission admFacet(defaultPendingLimits(5000), nodeUpload);

  const ProposedCommit shrinkRoot{
    .previousBytes = 2 * PAGE, .recordBytes = PAGE + 64, .pageSize = PAGE, .finalPageCount = 1};
  const ProposedCommit growFacet{
    .previousBytes = 0, .recordBytes = PAGE + 64, .pageSize = PAGE, .finalPageCount = 1};

  // 1. Reserve shrink, verify facet is STILL refused before commit, then roll back shrink:
  //    old charge (2 pages) must remain intact after rollback!
  {
    auto decision = reserveCommit(root, shrinkRoot, account, admRoot);
    KJ_REQUIRE(std::holds_alternative<ReservedCommit>(decision));
    KJ_REQUIRE(std::get<Refusal>(reserveCommit(facet, growFacet, account, admFacet)) == Refusal::OBJECT_SIZE,
        "uncommitted shrink must not release bytes prematurely");
    // Drop shrink hold (rollback).
  }
  KJ_REQUIRE(account.databaseBytes(root) == 2 * PAGE, "rolled-back shrink must retain old charge");
  KJ_REQUIRE(account.objectBytes(root.object) == 2 * PAGE);
  KJ_REQUIRE(account.localTenantBytes("tenant-s") == 2 * PAGE);
  KJ_REQUIRE(std::get<Refusal>(reserveCommit(facet, growFacet, account, admFacet)) == Refusal::OBJECT_SIZE);

  // 2. Reserve shrink again, commit hold (WITHOUT calling setDatabaseBytes separately),
  //    and verify facet +1 page immediately succeeds!
  {
    auto decision = reserveCommit(root, shrinkRoot, account, admRoot);
    KJ_REQUIRE(std::holds_alternative<ReservedCommit>(decision));
    auto reserved = std::move(std::get<ReservedCommit>(decision));
    reserved.growth->commit();
    reserved.growth->commit();  // idempotent
    admRoot.commitTicket(std::move(reserved.pending), shrinkRoot.recordBytes);
    admRoot.confirmAndUploadAll();
  }
  KJ_REQUIRE(account.databaseBytes(root) == PAGE, "committed shrink must publish reduced size");
  KJ_REQUIRE(account.objectBytes(root.object) == PAGE);
  KJ_REQUIRE(account.localTenantBytes("tenant-s") == PAGE);

  auto facetDecision = reserveCommit(facet, growFacet, account, admFacet);
  KJ_REQUIRE(std::holds_alternative<ReservedCommit>(facetDecision),
      "facet reservation must succeed immediately after committed shrink without manual repair");
  auto facetReserved = std::move(std::get<ReservedCommit>(facetDecision));
  facetReserved.growth->commit();
  admFacet.commitTicket(std::move(facetReserved.pending), growFacet.recordBytes);
  admFacet.confirmAndUploadAll();
  KJ_REQUIRE(account.objectBytes(root.object) == 2 * PAGE);
  KJ_REQUIRE(account.localTenantBytes("tenant-s") == 2 * PAGE);
}

void testLateNamespaceBindingAndO1BindIsolation() {
  constexpr uint32_t PAGE = 4096;

  // 1. Prevent growth admission on unbound namespace before bindNamespace installs tenant binding;
  //    and verify rebinding transfers both committed AND reserved bytes cleanly!
  {
    GrowthAccount account({.objectBytes = 10 * PAGE, .recordLimit = 64 * 1024});
    account.setTenantQuota("tenant-t", PAGE);
    FakeNodeUpload nodeUpload(64 * 1024);
    FakePendingAdmission adm1(defaultPendingLimits(5000), nodeUpload);
    FakePendingAdmission adm2(defaultPendingLimits(5000), nodeUpload);

    const Database db1 = makeDb("ns-unbound", "obj-1", 0);
    const Database db2 = makeDb("ns-bound", "obj-2", 0);
    const ProposedCommit grow1{.previousBytes = 0, .recordBytes = PAGE + 64, .pageSize = PAGE, .finalPageCount = 1};

    // Before installing namespace binding: admission MUST be refused (QUOTA)!
    KJ_REQUIRE(account.available(db1).tenantBytesFree == 0);
    KJ_REQUIRE(std::get<Refusal>(reserveCommit(db1, grow1, account, adm1)) == Refusal::QUOTA);

    // Install bindings for both namespaces to tenant-t (1 page total quota).
    account.bindNamespace("ns-unbound", "tenant-t");
    account.bindNamespace("ns-unbound", "tenant-t");  // Idempotent same-tenant bind.
    account.bindNamespace("ns-bound", "tenant-t");
    auto held1 = reserveCommit(db1, grow1, account, adm1);
    KJ_REQUIRE(std::holds_alternative<ReservedCommit>(held1));
    KJ_REQUIRE(std::get<Refusal>(reserveCommit(db2, grow1, account, adm2)) == Refusal::QUOTA,
        "second object of same tenant must see outstanding hold");

    // Cross-tenant rebinding is forbidden (bucket-format §9 makes registration immutable),
    // leaving tenant-t's binding and active hold completely intact!
    bool rejectedCrossTenant = false;
    try {
      account.bindNamespace("ns-unbound", "tenant-u");
    } catch (const std::logic_error&) {
      rejectedCrossTenant = true;
    }
    KJ_REQUIRE(rejectedCrossTenant, "cross-tenant rebinding must be rejected");
    bool rejectedEmpty = false;
    try {
      account.bindNamespace("ns-empty", "");
    } catch (const std::invalid_argument&) {
      rejectedEmpty = true;
    }
    KJ_REQUIRE(rejectedEmpty, "empty tenant binding must be rejected");

    KJ_REQUIRE(account.reservedTenantBytes("tenant-t") == PAGE);
    held1 = Refusal::QUOTA;
    KJ_REQUIRE(account.reservedTenantBytes("tenant-t") == 0);

    // Committed bytes set before binding are accounted immediately once bound.
    const Database preExisting = makeDb("ns-pre", "obj-pre", 0);
    account.setDatabaseBytes(preExisting, PAGE);
    account.bindNamespace("ns-pre", "tenant-t");
    KJ_REQUIRE(account.localTenantBytes("tenant-t") == PAGE);
    KJ_REQUIRE(account.available(db2).tenantBytesFree == 0);
  }

  // 2. Items 4 & 22: O(1) bindNamespace isolation across BOTH resident AND evicted tables,
  //    plus per-tenant absorbIdleColdObjects isolation: populate tenant A with 10,000 resident
  //    AND 10,000 evicted databases, bind 500 empty namespaces for tenant B (asserting ZERO
  //    touches on BOTH resident and evicted tables), then absorb tenant B's 1 evicted database
  //    without scanning tenant A's 10,000 evicted databases!
  {
    GrowthAccount account({.objectBytes = 100 * PAGE, .recordLimit = 64 * 1024});
    account.bindNamespace("ns-a", "tenant-a");
    for (uint32_t i = 0; i < 10000; ++i) {
      account.setDatabaseBytes(makeDb("ns-a", "res-" + std::to_string(i), 0), PAGE);
    }
    for (uint32_t i = 0; i < 10000; ++i) {
      const Database evDb = makeDb("ns-a", "ev-" + std::to_string(i), 0);
      account.setDatabaseBytes(evDb, PAGE);
      account.evictDatabase(evDb);
    }
    KJ_REQUIRE(account.localTenantBytes("tenant-a") == 20000ull * PAGE);
    KJ_REQUIRE(account.stats().residentDatabases == 10000);
    KJ_REQUIRE(account.stats().evictedDatabases == 10000);
    const uint64_t residentTouchesBeforeBind = account.stats().databaseTableTouches;
    const uint64_t evictedTouchesBeforeBind = account.stats().evictedDatabaseTableTouches;
    const uint64_t objectTouchesBeforeBind = account.stats().objectTableTouches;
    const uint64_t nsIndexTouchesBeforeBind = account.stats().namespaceIndexTouches;
    KJ_REQUIRE(residentTouchesBeforeBind >= 20000);
    KJ_REQUIRE(evictedTouchesBeforeBind >= 10000);
    KJ_REQUIRE(objectTouchesBeforeBind >= 20000);
    KJ_REQUIRE(nsIndexTouchesBeforeBind >= 20000);

    // Binding 500 empty namespaces must perform ZERO touches on ALL instrumented tables and indexes.
    for (uint32_t j = 0; j < 500; ++j) {
      account.bindNamespace("ns-b-empty-" + std::to_string(j), "tenant-b");
    }
    KJ_REQUIRE(account.stats().databaseTableTouches == residentTouchesBeforeBind,
        "binding empty namespaces must visit zero resident databases");
    KJ_REQUIRE(account.stats().evictedDatabaseTableTouches == evictedTouchesBeforeBind,
        "binding empty namespaces must visit zero evicted databases");
    KJ_REQUIRE(account.stats().objectTableTouches == objectTouchesBeforeBind,
        "binding empty namespaces must visit zero object entries");
    KJ_REQUIRE(account.stats().namespaceIndexTouches == nsIndexTouchesBeforeBind,
        "binding empty namespaces must visit zero per-namespace index entries");

    account.bindNamespace("ns-b-live", "tenant-b");
    account.setTenantQuota("tenant-b", 1000 * PAGE);
    // Items 22 & 28: absorbing tenant-b's 1 evicted DB must NOT scan tenant-a's 10,000
    // evicted DBs or per-namespace index keys!
    const Database dbBEv = makeDb("ns-b-live", "obj-b-ev", 0);
    account.loadVerifiedObject(dbBEv.object, {{0, PAGE}});
    const auto beforeAbsorbB = account.stats();
    account.absorbIdleColdObjects("tenant-b");
    const auto afterAbsorbB = account.stats();
    const uint64_t absorbResTouches = afterAbsorbB.databaseTableTouches - beforeAbsorbB.databaseTableTouches;
    const uint64_t absorbEvTouches = afterAbsorbB.evictedDatabaseTableTouches - beforeAbsorbB.evictedDatabaseTableTouches;
    const uint64_t absorbObjTouches = afterAbsorbB.objectTableTouches - beforeAbsorbB.objectTableTouches;
    const uint64_t absorbIdxTouches = afterAbsorbB.namespaceIndexTouches - beforeAbsorbB.namespaceIndexTouches;
    KJ_REQUIRE(absorbResTouches == 0, absorbResTouches);
    KJ_REQUIRE(absorbEvTouches <= 4,
        "absorbing tenant B must visit only tenant B's evicted entries, not tenant A's 10,000",
        absorbEvTouches);
    KJ_REQUIRE(absorbObjTouches <= 6,
        "absorbing tenant B must visit only tenant B's objects, not tenant A's 20,000",
        absorbObjTouches);
    KJ_REQUIRE(absorbIdxTouches <= 12,
        "absorbing tenant B must visit only tenant B's namespace indexes, not tenant A's 10,000",
        absorbIdxTouches);
    KJ_REQUIRE(account.absorbedColdTenantBytes("tenant-b") == PAGE);
    KJ_REQUIRE(account.absorbedColdNamespaceBytes("ns-b-live") == PAGE);
    KJ_REQUIRE(account.stats().evictedDatabases == 10000, "tenant A's 10,000 evicted DBs remain intact");

    // Removing an absorbed namespace of tenant B also stays O(namespace) and touches zero tenant A data!
    const auto beforeRemoveNsB = account.stats();
    account.removeNamespace("ns-b-live");
    const auto afterRemoveNsB = account.stats();
    KJ_REQUIRE(afterRemoveNsB.databaseTableTouches == beforeRemoveNsB.databaseTableTouches);
    KJ_REQUIRE(afterRemoveNsB.evictedDatabaseTableTouches == beforeRemoveNsB.evictedDatabaseTableTouches);
    KJ_REQUIRE(afterRemoveNsB.objectTableTouches == beforeRemoveNsB.objectTableTouches);
    KJ_REQUIRE(afterRemoveNsB.namespaceIndexTouches == beforeRemoveNsB.namespaceIndexTouches);
    KJ_REQUIRE(account.absorbedColdTenantBytes("tenant-b") == 0);
    KJ_REQUIRE(account.absorbedColdNamespaceBytes("ns-b-live") == 0);
    KJ_REQUIRE(account.localTenantBytes("tenant-a") == 20000ull * PAGE);

    account.bindNamespace("ns-b-live-2", "tenant-b");
    FakeNodeUpload nodeUpload(64 * 1024);
    FakePendingAdmission admB(defaultPendingLimits(5000), nodeUpload);
    const Database dbB = makeDb("ns-b-live-2", "obj-b", 0);
    account.loadVerifiedObject(dbB.object, {});

    std::thread binder([&]() {
      for (uint32_t j = 0; j < 500; ++j) {
        account.bindNamespace("ns-b-conc-" + std::to_string(j), "tenant-b");
      }
    });
    for (uint32_t k = 0; k < 200; ++k) {
      const ProposedCommit growB{
        .previousBytes = account.databaseBytes(dbB),
        .recordBytes = PAGE + 64,
        .pageSize = PAGE,
        .finalPageCount = 1,
      };
      auto res = reserveCommit(dbB, growB, account, admB);
      KJ_REQUIRE(std::holds_alternative<ReservedCommit>(res));
    }
    binder.join();
    KJ_REQUIRE(account.stats().residentDatabases == 10000);
    KJ_REQUIRE(account.reservedTenantBytes("tenant-b") == 0);
  }
}

void testAllocationFailureSafety() {
#if !defined(__SANITIZE_ADDRESS__) && !defined(__SANITIZE_THREAD__)
  constexpr uint32_t PAGE = 4096;
  // Valid 63-character tenant ID (exceeds SSO on all standard libraries) so any
  // unintended std::string copy during noexcept unwinding would allocate and fail!
  const std::string LONG_TENANT = "tenant-0123456789abcdef0123456789abcdef0123456789abcdef01234567";
  KJ_REQUIRE(LONG_TENANT.size() == 63);
  const std::string LONG_NS(64, 'n');
  const Database db = makeDb(LONG_NS, std::string(64, '1'), 0);

  // 1. Fail EVERY allocation step inside reserveCommit with persistent OOM latching
  //    during unwinding (so noexcept Hold::~Hold() also runs with zero heap memory!).
  uint64_t injectedFailures = 0;
  for (uint64_t failAt = 1; failAt <= 64; ++failAt) {
    GrowthAccount account({.objectBytes = PAGE, .recordLimit = 64 * 1024});
    account.bindNamespace(LONG_NS, LONG_TENANT);
    account.setTenantQuota(LONG_TENANT, PAGE);
    FakeNodeUpload nodeUpload(PAGE + 64);
    FakePendingAdmission admission(PendingLimits{PAGE + 64, 1, 5000}, nodeUpload);
    const ProposedCommit grow{.previousBytes = 0, .recordBytes = PAGE + 64, .pageSize = PAGE, .finalPageCount = 1};

    bool threwBadAlloc = false;
    {
      ScopedAllocFaultReset resetGuard;
      gFailAllocCountdown = failAt;
      gLatchFailAllOnTrigger = true;  // Keep ALL allocations failing through stack unwind!
      try {
        auto res = reserveCommit(db, grow, account, admission);
        gFailAllocCountdown = 0;
        gLatchFailAllOnTrigger = false;
        gFailAllAllocs = false;
        KJ_REQUIRE(std::holds_alternative<ReservedCommit>(res));
      } catch (const std::bad_alloc&) {
        gFailAllAllocs = false;
        gFailAllocCountdown = 0;
        gLatchFailAllOnTrigger = false;
        threwBadAlloc = true;
        ++injectedFailures;
      }
    }

    // Whether thrown or dropped after success, ZERO quota or pending headroom may leak!
    KJ_REQUIRE(account.reservedObjectBytes(db.object) == 0, failAt);
    KJ_REQUIRE(account.reservedTenantBytes(LONG_TENANT) == 0, failAt);
    KJ_REQUIRE(admission.pending().bytes == 0 && admission.pending().count == 0, failAt);
    KJ_REQUIRE(nodeUpload.usedBytes == 0, failAt);

    // Retry immediately without fault injection: MUST succeed with the exact 1 page left!
    auto retry = reserveCommit(db, grow, account, admission);
    KJ_REQUIRE(std::holds_alternative<ReservedCommit>(retry),
        "retry after allocation failure must succeed with zero leaked quota", failAt);
    if (!threwBadAlloc) break;
  }
  KJ_REQUIRE(injectedFailures >= 4, "must exercise Hold, map node, and ticket allocations", injectedFailures);

  // 2. Post-SQLite-commit zero-allocation guarantee (Item 15):
  //    Commit a BRAND-NEW database (never previously in `databases`) under persistent
  //    OOM (`gFailAllAllocs = true`). Hold::commit() MUST NOT throw, MUST retain the
  //    durable charge, and MUST block a second writer from spending the same quota!
  {
    GrowthAccount account({.objectBytes = PAGE, .recordLimit = 64 * 1024});
    account.bindNamespace(LONG_NS, LONG_TENANT);
    account.setTenantQuota(LONG_TENANT, PAGE);
    FakeNodeUpload nodeUpload(64 * 1024);
    FakePendingAdmission admission(defaultPendingLimits(5000), nodeUpload);
    const Database brandNewDb = makeDb(LONG_NS, std::string(64, '2'), 0);
    const Database rivalDb = makeDb(LONG_NS, std::string(64, '3'), 0);
    const ProposedCommit grow{.previousBytes = 0, .recordBytes = PAGE + 64, .pageSize = PAGE, .finalPageCount = 1};

    auto res = reserveCommit(brandNewDb, grow, account, admission);
    KJ_REQUIRE(std::holds_alternative<ReservedCommit>(res));
    auto reserved = std::move(std::get<ReservedCommit>(res));

    // SQLite has durably committed! Exhaust all heap memory BEFORE calling growth->commit().
    {
      ScopedAllocFaultReset resetGuard;
      gFailAllAllocs = true;
      reserved.growth->commit();  // Must NOT allocate or throw!
      reserved.growth.reset();    // Must NOT allocate or throw!
    }
    admission.commitTicket(std::move(reserved.pending), grow.recordBytes);
    admission.confirmAndUploadAll();

    KJ_REQUIRE(account.databaseBytes(brandNewDb) == PAGE,
        "durable commit charge must persist when memory is exhausted after SQLite commit");
    KJ_REQUIRE(account.localTenantBytes(LONG_TENANT) == PAGE);
    KJ_REQUIRE(account.reservedTenantBytes(LONG_TENANT) == 0);
    KJ_REQUIRE(std::get<Refusal>(reserveCommit(rivalDb, grow, account, admission)) == Refusal::QUOTA,
        "another writer must not be able to spend the same quota");
  }

  // 3. ShrinkHold zero-allocation commit under persistent OOM (even when shrinking an evicted DB!).
  {
    GrowthAccount account({.objectBytes = 4 * PAGE, .recordLimit = 64 * 1024});
    account.bindNamespace(LONG_NS, LONG_TENANT);
    account.setTenantQuota(LONG_TENANT, 4 * PAGE);
    account.setDatabaseBytes(db, 2 * PAGE);
    account.evictDatabase(db);
    auto shrinkHold = std::move(std::get<std::unique_ptr<GrowthHold>>(account.holdFinalBytes(db, PAGE)));
    {
      ScopedAllocFaultReset resetGuard;
      gFailAllAllocs = true;
      shrinkHold->commit();  // Must NOT allocate or throw!
      shrinkHold.reset();
    }
    KJ_REQUIRE(account.databaseBytes(db) == PAGE);
    KJ_REQUIRE(account.localTenantBytes(LONG_TENANT) == PAGE);
    KJ_REQUIRE(account.stats().evictedDatabases == 0);
  }

  // 4. Fail every allocation step inside reserveCommit for shrink (holdFinalBytes) and reuse.
  for (const bool isShrink : {true, false}) {
    uint64_t shrinkFailures = 0;
    for (uint64_t failAt = 1; failAt <= 32; ++failAt) {
      GrowthAccount account({.objectBytes = 2 * PAGE, .recordLimit = 64 * 1024});
      account.bindNamespace(LONG_NS, LONG_TENANT);
      account.setTenantQuota(LONG_TENANT, 2 * PAGE);
      account.setDatabaseBytes(db, 2 * PAGE);
      FakeNodeUpload nodeUpload(PAGE + 64);
      FakePendingAdmission admission(PendingLimits{PAGE + 64, 1, 5000}, nodeUpload);
      const ProposedCommit prop{
        .previousBytes = 2 * PAGE,
        .recordBytes = PAGE + 64,
        .pageSize = PAGE,
        .finalPageCount = isShrink ? 1u : 2u,
      };
      bool threw = false;
      {
        ScopedAllocFaultReset resetGuard;
        gFailAllocCountdown = failAt;
        gLatchFailAllOnTrigger = true;
        try {
          auto res = reserveCommit(db, prop, account, admission);
          gFailAllocCountdown = 0;
          gLatchFailAllOnTrigger = false;
          gFailAllAllocs = false;
          KJ_REQUIRE(std::holds_alternative<ReservedCommit>(res));
        } catch (const std::bad_alloc&) {
          gFailAllAllocs = false;
          gFailAllocCountdown = 0;
          gLatchFailAllOnTrigger = false;
          threw = true;
          ++shrinkFailures;
        }
      }
      KJ_REQUIRE(account.databaseBytes(db) == 2 * PAGE);
      KJ_REQUIRE(admission.pending().count == 0 && nodeUpload.usedBytes == 0);
      if (!threw) break;
    }
    KJ_REQUIRE(shrinkFailures >= 2);
  }

  // 5. Item 27: Allocation failure (including rehash) inside bindNamespace() must erase
  //    the reverse entry by saved iterator rather than a potentially moved-from namespace ID.
  //    Calling absorbIdleColdObjects(tenant) BEFORE retrying bindNamespace must NOT absorb
  //    the unbound namespace or undercount the tenant's existing evicted balance!
  {
    const std::string LONG_NS2(64, 'm');
    const Database dbBound = makeDb(LONG_NS, std::string(64, 'a'), 0);
    const Database dbUnbound = makeDb(LONG_NS2, std::string(64, 'b'), 0);
    uint64_t bindOomCount = 0;
    for (uint64_t failAt = 1; failAt <= 32; ++failAt) {
      GrowthAccount account({.objectBytes = 10 * PAGE, .recordLimit = 64 * 1024});
      account.bindNamespace(LONG_NS, LONG_TENANT);
      // Pre-bind enough namespaces to exercise hash-table growth/rehash on bindNamespace.
      for (uint32_t k = 0; k < 16; ++k) {
        account.bindNamespace(std::string(56, 'p') + std::to_string(k), LONG_TENANT);
      }
      account.setTenantQuota(LONG_TENANT, 10 * PAGE);
      account.loadVerifiedObject(dbBound.object, {{0, PAGE}});
      account.setDatabaseBytes(dbUnbound, PAGE);
      account.evictDatabase(dbUnbound);

      bool threw = false;
      {
        ScopedAllocFaultReset resetGuard;
        gFailAllocCountdown = failAt;
        try {
          account.bindNamespace(LONG_NS2, LONG_TENANT);
          gFailAllocCountdown = 0;
        } catch (const std::bad_alloc&) {
          gFailAllocCountdown = 0;
          threw = true;
          ++bindOomCount;
        }
      }

      if (threw) {
        // Cleanup runs BEFORE binding retries: must absorb ONLY bound LONG_NS (1 page),
        // leaving unbound LONG_NS2 evicted and untouched!
        account.absorbIdleColdObjects(LONG_TENANT);
        KJ_REQUIRE(account.absorbedColdTenantBytes(LONG_TENANT) == PAGE,
            "failed bindNamespace must not leave unbound ns in tenantNamespaces", failAt);
        KJ_REQUIRE(account.localTenantBytes(LONG_TENANT) == PAGE, failAt);
        KJ_REQUIRE(account.stats().evictedDatabases == 1,
            "unbound namespace's evicted DB must survive failed-bind cleanup", failAt);
        // Bind LONG_NS2 to a DIFFERENT tenant on even failAt, or retry LONG_TENANT on odd failAt:
        // if the reverse entry leaked in tenantNamespaces[LONG_TENANT], absorbing LONG_TENANT
        // would wrongly absorb LONG_TENANT_2's verified evicted DB!
        if (failAt % 2 == 0) {
          const std::string OTHER_TENANT =
              "other--0123456789abcdef0123456789abcdef0123456789abcdef01234567";
          account.bindNamespace(LONG_NS2, OTHER_TENANT);
          account.loadVerifiedObject(dbUnbound.object, {{0, PAGE}});
          account.absorbIdleColdObjects(LONG_TENANT);
          KJ_REQUIRE(account.absorbedColdTenantBytes(LONG_TENANT) == PAGE,
              "leaked reverse entry must not absorb another tenant's namespace", failAt);
          KJ_REQUIRE(account.stats().evictedDatabases == 1, failAt);
          KJ_REQUIRE(account.localTenantBytes(OTHER_TENANT) == PAGE, failAt);
        } else {
          account.bindNamespace(LONG_NS2, LONG_TENANT);
          KJ_REQUIRE(account.localTenantBytes(LONG_TENANT) == 2 * PAGE, failAt);
          KJ_REQUIRE(account.absorbedColdTenantBytes(LONG_TENANT) == PAGE, failAt);
        }
      } else {
        KJ_REQUIRE(account.localTenantBytes(LONG_TENANT) == 2 * PAGE, failAt);
        break;
      }
    }
    KJ_REQUIRE(bindOomCount >= 2, "must exercise multiple bindNamespace allocation failures", bindOomCount);
  }

  // 6. Item 24: Multi-facet restoreAbsorbedObject() under mid-loop OOM (with 32 facets
  //    forcing hash-table rehashes) must roll back cleanly without iterator invalidation UB!
  {
    constexpr uint32_t FACETS = 32;
    const Object multiObj{LONG_NS, std::string(64, 'f')};
    std::vector<std::pair<uint32_t, uint64_t>> facets;
    facets.reserve(FACETS);
    for (uint32_t i = 0; i < FACETS; ++i) facets.emplace_back(i, PAGE);

    uint64_t restoreOomCount = 0;
    for (uint64_t failAt = 1; failAt <= 96; ++failAt) {
      GrowthAccount account({.objectBytes = 64 * PAGE, .recordLimit = 64 * 1024});
      account.bindNamespace(LONG_NS, LONG_TENANT);
      account.setTenantQuota(LONG_TENANT, 64 * PAGE);
      account.loadVerifiedObject(multiObj, facets);
      account.absorbIdleColdObjects(LONG_TENANT);
      const uint64_t verBefore = account.coldVersion(LONG_NS);
      KJ_REQUIRE(account.absorbedColdTenantBytes(LONG_TENANT) == FACETS * PAGE);
      KJ_REQUIRE(account.stats().evictedDatabases == 0);

      bool threw = false;
      {
        ScopedAllocFaultReset resetGuard;
        gFailAllocCountdown = failAt;
        try {
          const bool ok = account.restoreAbsorbedObject(multiObj, facets, verBefore);
          gFailAllocCountdown = 0;
          KJ_REQUIRE(ok);
        } catch (const std::bad_alloc&) {
          gFailAllocCountdown = 0;
          threw = true;
          ++restoreOomCount;
        }
      }

      if (threw) {
        KJ_REQUIRE(account.stats().evictedDatabases == 0, failAt);
        KJ_REQUIRE(account.stats().trackedObjects == 0, failAt);
        KJ_REQUIRE(account.absorbedColdTenantBytes(LONG_TENANT) == FACETS * PAGE, failAt);
        KJ_REQUIRE(account.coldVersion(LONG_NS) == verBefore, failAt);
        KJ_REQUIRE(account.restoreAbsorbedObject(multiObj, facets, verBefore));
        KJ_REQUIRE(account.stats().evictedDatabases == FACETS, failAt);
        KJ_REQUIRE(account.objectBytes(multiObj) == FACETS * PAGE, failAt);
      } else {
        KJ_REQUIRE(account.stats().evictedDatabases == FACETS, failAt);
        KJ_REQUIRE(account.objectBytes(multiObj) == FACETS * PAGE, failAt);
        break;
      }
    }
    KJ_REQUIRE(restoreOomCount >= 4, "must exercise multi-facet restore OOM rollbacks", restoreOomCount);
  }
#endif
}

void testGrowthAccountLocalVsEstimatedEvictionAndLimits() {
  constexpr uint32_t PAGE = 4096;
  const Database objAFacet0 = makeDb("ns-1", "obj-a", 0);
  const Database objAFacet1 = makeDb("ns-1", "obj-a", 1);
  const Database objB = makeDb("ns-1", "obj-b", 0);

  // 1. Remote tenant estimate vs exact local object size + double-commit idempotency.
  {
    GrowthAccount account({.objectBytes = 6 * PAGE, .recordLimit = 64 * 1024});
    account.bindNamespace("ns-1", "tenant-1");
    account.setTenantQuota("tenant-1", 10 * PAGE);
    account.setDatabaseBytes(objAFacet0, 3 * PAGE);
    account.setDatabaseBytes(objAFacet1, 2 * PAGE);
    account.setRemoteTenantBytes("tenant-1", 5 * PAGE);

    const auto availA = account.available(objAFacet0);
    KJ_REQUIRE(availA.objectBytesFree == PAGE);
    KJ_REQUIRE(availA.tenantBytesFree == 0);
    KJ_REQUIRE(std::get<Refusal>(account.hold(objAFacet0, PAGE)) == Refusal::QUOTA);

    account.setRemoteTenantBytes("tenant-1", 0);
    const auto availA2 = account.available(objAFacet1);
    KJ_REQUIRE(availA2.objectBytesFree == PAGE);
    KJ_REQUIRE(availA2.tenantBytesFree == 5 * PAGE);
    KJ_REQUIRE(std::get<Refusal>(account.hold(objAFacet1, 2 * PAGE)) == Refusal::OBJECT_SIZE);

    const auto availB = account.available(objB);
    KJ_REQUIRE(availB.objectBytesFree == 6 * PAGE);
    KJ_REQUIRE(availB.tenantBytesFree == 5 * PAGE);

    auto held = std::move(std::get<std::unique_ptr<GrowthHold>>(account.hold(objAFacet1, PAGE)));
    held->commit();
    held->commit();
    KJ_REQUIRE(account.reservedObjectBytes(objAFacet0.object) == 0);
    KJ_REQUIRE(account.reservedTenantBytes("tenant-1") == 0);
    KJ_REQUIRE(account.databaseBytes(objAFacet1) == 3 * PAGE);
    KJ_REQUIRE(account.objectBytes(objAFacet0.object) == 6 * PAGE);
    KJ_REQUIRE(account.localTenantBytes("tenant-1") == 6 * PAGE);

    account.removeDatabase(objAFacet1);
    KJ_REQUIRE(account.objectBytes(objAFacet0.object) == 3 * PAGE);
    KJ_REQUIRE(account.localTenantBytes("tenant-1") == 3 * PAGE);
  }

  // 2. Late destructor and late commit after GrowthAccount teardown must remain safe.
  {
    std::unique_ptr<GrowthHold> staleRollback;
    std::unique_ptr<GrowthHold> staleCommit;
    std::unique_ptr<GrowthHold> staleShrink;
    {
      GrowthAccount account({.objectBytes = 10 * PAGE, .recordLimit = 64 * 1024});
      account.bindNamespace("ns-1", "tenant-1");
      account.setTenantQuota("tenant-1", 10 * PAGE);
      staleRollback = std::move(std::get<std::unique_ptr<GrowthHold>>(account.hold(objAFacet0, PAGE)));
      staleCommit = std::move(std::get<std::unique_ptr<GrowthHold>>(account.hold(objAFacet1, PAGE)));
      staleShrink = std::move(std::get<std::unique_ptr<GrowthHold>>(account.holdFinalBytes(objAFacet0, 0)));
    }
    staleCommit->commit();
    staleShrink->commit();
    staleRollback.reset();
    staleCommit.reset();
    staleShrink.reset();
  }

  // 3. Evicted root must NOT be forgotten when checking object limit (Item 10):
  //    Object has 2-page limit and 1 uploaded root page. Writer A reserves 1 facet page,
  //    background job evicts root, Writer B attempts another facet page -> REFUSED OBJECT_SIZE!
  {
    GrowthAccount account({.objectBytes = 2 * PAGE, .recordLimit = 64 * 1024});
    account.bindNamespace("ns-ev-obj", "tenant-ev-obj");
    account.setTenantQuota("tenant-ev-obj", 10 * PAGE);
    const Database root = makeDb("ns-ev-obj", "obj-ev", 0);
    const Database facetA = makeDb("ns-ev-obj", "obj-ev", 1);
    const Database facetB = makeDb("ns-ev-obj", "obj-ev", 2);

    account.setDatabaseBytes(root, PAGE);
    auto holdA = account.hold(facetA, PAGE);
    KJ_REQUIRE(std::holds_alternative<std::unique_ptr<GrowthHold>>(holdA));

    // Background job evicts root while Writer A's facet hold is active!
    account.evictDatabase(root);
    KJ_REQUIRE(account.databaseBytes(root) == 0);
    KJ_REQUIRE(account.objectBytes(root.object) == PAGE, "object total must retain evicted root bytes");
    KJ_REQUIRE(account.available(facetB).objectBytesFree == 0);

    // Calling absorbIdleColdObjects must NOT drop active object's evicted root!
    account.absorbIdleColdObjects("tenant-ev-obj");
    KJ_REQUIRE(std::get<Refusal>(account.hold(facetB, PAGE)) == Refusal::OBJECT_SIZE,
        "Writer B must be refused OBJECT_SIZE rather than leaving 3 pages on a 2-page object");

    std::get<std::unique_ptr<GrowthHold>>(holdA)->commit();
    KJ_REQUIRE(account.objectBytes(root.object) == 2 * PAGE);
    KJ_REQUIRE(std::get<Refusal>(account.hold(facetB, PAGE)) == Refusal::OBJECT_SIZE);
  }

  // 4. Evicted database identity & exact once-only settlement (Item 14):
  //    (a) Evicting a 1-page facet at 1-page tenant quota, marking it deleted, and calling
  //        removeDatabase() must free that exact 1 page once (not leave tenant full forever).
  //    (b) Reopening an evicted DB must settle ONLY that DB's exact prior charge without
  //        touching sibling evicted databases in the same namespace!
  {
    GrowthAccount account({.objectBytes = 10 * PAGE, .recordLimit = 64 * 1024});
    account.bindNamespace("ns-ev-del", "tenant-ev-del");
    account.setTenantQuota("tenant-ev-del", PAGE);
    const Database facet = makeDb("ns-ev-del", "obj-f", 1);
    const Database other = makeDb("ns-ev-del", "obj-other", 0);

    account.setDatabaseBytes(facet, PAGE);
    account.evictDatabase(facet);
    KJ_REQUIRE(account.available(other).tenantBytesFree == 0);
    KJ_REQUIRE(std::get<Refusal>(account.hold(other, PAGE)) == Refusal::QUOTA);

    // Deleted evicted facet settles its exact 1-page charge once!
    account.removeDatabase(facet);
    account.removeDatabase(facet);  // Idempotent second call!
    KJ_REQUIRE(account.localTenantBytes("tenant-ev-del") == 0);
    KJ_REQUIRE(account.objectBytes(facet.object) == 0);
    KJ_REQUIRE(account.stats().evictedDatabases == 0);
    KJ_REQUIRE(account.available(other).tenantBytesFree == PAGE);
    KJ_REQUIRE(std::holds_alternative<std::unique_ptr<GrowthHold>>(account.hold(other, PAGE)));

    // Two evicted DBs in the same namespace: reopening db1 with a LARGER size (4 pages)
    // settles ONLY db1's exact prior 1 page, keeping db2's 2 evicted pages intact!
    account.setTenantQuota("tenant-ev-del", 10 * PAGE);
    const Database db1 = makeDb("ns-ev-del", "obj-1", 0);
    const Database db2 = makeDb("ns-ev-del", "obj-2", 0);
    account.setDatabaseBytes(db1, PAGE);
    account.setDatabaseBytes(db2, 2 * PAGE);
    account.evictDatabase(db1);
    account.evictDatabase(db2);
    KJ_REQUIRE(account.localTenantBytes("tenant-ev-del") == 3 * PAGE);

    account.reopenEvictedDatabase(db1, 4 * PAGE);
    account.reopenEvictedDatabase(db1, 4 * PAGE);  // Idempotent!
    KJ_REQUIRE(account.databaseBytes(db1) == 4 * PAGE);
    KJ_REQUIRE(account.localTenantBytes("tenant-ev-del") == 6 * PAGE,
        "reopen must settle only db1's exact prior 1 page, leaving db2's 2 evicted pages intact");
    KJ_REQUIRE(account.objectBytes(db2.object) == 2 * PAGE);

    account.removeDatabase(db2);
    KJ_REQUIRE(account.localTenantBytes("tenant-ev-del") == 4 * PAGE);
    KJ_REQUIRE(account.stats().evictedDatabases == 0);
  }

  // 5. Items 10, 14, 19, 20, 21 — Absorbed idle cold objects:
  //    (a) Object limit CANNOT be exceeded after idle object is absorbed (Item 10):
  //        Evict 1-page root of 2-page object, absorb idle object -> unverified facet growth
  //        refused OBJECT_SIZE (and direct unverified mutations throw); after restoreAbsorbedObject,
  //        1 page fits and 2 pages are refused OBJECT_SIZE. Active holdFinalBytes(db, 0) also
  //        prevents absorption.
  {
    GrowthAccount account({.objectBytes = 2 * PAGE, .recordLimit = 64 * 1024});
    account.bindNamespace("ns-abs-obj", "tenant-abs-obj");
    account.setTenantQuota("tenant-abs-obj", 10 * PAGE);
    const Database root = makeDb("ns-abs-obj", "obj-abs", 0);
    const Database facetA = makeDb("ns-abs-obj", "obj-abs", 1);
    const Database facetB = makeDb("ns-abs-obj", "obj-abs", 2);

    account.loadVerifiedObject(root.object, {{0, PAGE}});

    // Active shrink-to-0 / reset hold must pin the object so absorption skips it!
    // (a) Rollback leaves root evicted at 1 page; (b) Item 20 exact scenario at
    // 1-page tenant quota: A reserves reset of evicted 1-page DB, absorption runs,
    // A commits reset -> B immediately sees exact 1 page free and can commit!
    {
      auto resetHold = std::move(std::get<std::unique_ptr<GrowthHold>>(account.holdFinalBytes(root, 0)));
      account.absorbIdleColdObjects("tenant-abs-obj");
      KJ_REQUIRE(account.absorbedColdTenantBytes("tenant-abs-obj") == 0,
          "active reset hold (finalBytes == 0) must prevent absorbing cold object");
      KJ_REQUIRE(account.stats().evictedDatabases == 1);
      resetHold.reset();  // Roll back reset -> root remains 1 evicted page.
    }
    {
      GrowthAccount resetAcc({.objectBytes = 4 * PAGE, .recordLimit = 64 * 1024});
      resetAcc.bindNamespace("ns-rst", "tenant-rst");
      resetAcc.setTenantQuota("tenant-rst", PAGE);
      const Database dbA = makeDb("ns-rst", "obj-a", 0);
      const Database dbB = makeDb("ns-rst", "obj-b", 0);
      resetAcc.loadVerifiedObject(dbA.object, {{0, PAGE}});

      auto resetHold = std::move(std::get<std::unique_ptr<GrowthHold>>(resetAcc.holdFinalBytes(dbA, 0)));
      resetAcc.absorbIdleColdObjects("tenant-rst");
      KJ_REQUIRE(resetAcc.absorbedColdTenantBytes("tenant-rst") == 0);
      resetHold->commit();
      KJ_REQUIRE(resetAcc.localTenantBytes("tenant-rst") == 0);
      KJ_REQUIRE(resetAcc.available(dbB).tenantBytesFree == PAGE,
          "after committing pinned reset, B must immediately see freed tenant quota");
      auto holdB = resetAcc.hold(dbB, PAGE);
      KJ_REQUIRE(std::holds_alternative<std::unique_ptr<GrowthHold>>(holdB));
      std::get<std::unique_ptr<GrowthHold>>(holdB)->commit();
      KJ_REQUIRE(resetAcc.localTenantBytes("tenant-rst") == PAGE);
    }

    // Now root is truly idle -> absorb clears per-DB and per-object tables!
    account.absorbIdleColdObjects("tenant-abs-obj");
    account.absorbIdleColdObjects("tenant-abs-obj");  // Idempotent second call!
    KJ_REQUIRE(account.stats().evictedDatabases == 0 && account.stats().evictedObjects == 0 &&
        account.stats().trackedObjects == 0);
    KJ_REQUIRE(account.absorbedColdTenantBytes("tenant-abs-obj") == PAGE);
    KJ_REQUIRE(account.localTenantBytes("tenant-abs-obj") == PAGE);

    // Unverified growth on facetA or root MUST be refused OBJECT_SIZE (never assume 0 bytes!).
    KJ_REQUIRE(account.available(facetA).objectBytesFree == 0);
    KJ_REQUIRE(std::get<Refusal>(account.hold(facetA, 2 * PAGE)) == Refusal::OBJECT_SIZE);
    KJ_REQUIRE(std::get<Refusal>(account.hold(facetA, PAGE)) == Refusal::OBJECT_SIZE);
    KJ_REQUIRE(std::get<Refusal>(account.hold(root, PAGE)) == Refusal::OBJECT_SIZE);

    // Direct unverified set/reopen/remove after absorption must throw, and holdFinalBytes
    // returns Refusal::OBJECT_SIZE (Item 26) instead of throwing out of reserveCommit().
    auto throwsLogicError = [](auto&& fn) {
      try { fn(); return false; } catch (const std::logic_error&) { return true; }
    };
    KJ_REQUIRE(throwsLogicError([&] { account.setDatabaseBytes(root, PAGE); }));
    KJ_REQUIRE(throwsLogicError([&] { account.reopenEvictedDatabase(root, PAGE); }));
    KJ_REQUIRE(throwsLogicError([&] { account.removeDatabase(root); }));
    KJ_REQUIRE(std::get<Refusal>(account.holdFinalBytes(root, 0)) == Refusal::OBJECT_SIZE);
    KJ_REQUIRE(account.pinVerifiedObject(root.object) == nullptr);

    // Restoring verified object from bucket moves its exact 1 page out of absorbedCold once!
    const uint64_t ver0 = account.coldVersion("ns-abs-obj");
    KJ_REQUIRE(account.restoreAbsorbedObject(root.object, {{0, PAGE}}, ver0));
    KJ_REQUIRE(!account.restoreAbsorbedObject(root.object, {{0, PAGE}}, ver0),
        "duplicate restore with consumed version must return false without double-debit");
    KJ_REQUIRE(!account.restoreAbsorbedObject(root.object, {{0, PAGE}}, account.coldVersion("ns-abs-obj")),
        "duplicate restore while already verified must return false without double-debit");
    KJ_REQUIRE(account.absorbedColdTenantBytes("tenant-abs-obj") == 0);
    KJ_REQUIRE(account.objectBytes(root.object) == PAGE);
    KJ_REQUIRE(account.localTenantBytes("tenant-abs-obj") == PAGE, "must never double-charge on restore");
    KJ_REQUIRE(account.available(facetA).objectBytesFree == PAGE);

    // Now 1 facet page fits, and a second facet page is refused OBJECT_SIZE (2-page cap held!).
    auto holdA = account.hold(facetA, PAGE);
    KJ_REQUIRE(std::holds_alternative<std::unique_ptr<GrowthHold>>(holdA));
    KJ_REQUIRE(std::get<Refusal>(account.hold(facetB, PAGE)) == Refusal::OBJECT_SIZE);
    std::get<std::unique_ptr<GrowthHold>>(holdA)->commit();
    KJ_REQUIRE(account.objectBytes(root.object) == 2 * PAGE);
    KJ_REQUIRE(std::get<Refusal>(account.hold(facetB, PAGE)) == Refusal::OBJECT_SIZE);
  }

  //    (b) Exact once-only settlement on delete & reopen AFTER absorption, and remote refresh
  //        isolation (Items 14, 19, 20):
  //        - Delete absorbed 1-page facet at 1-page tenant quota -> frees exact 1 page once.
  //        - Reopen absorbed obj-1 (1 -> 4 pages) while separate absorbed obj-2 (2 pages) stays
  //          absorbed -> exact 6 pages total (no double-charge, no theft from obj-2).
  //        - setRemoteTenantBytes(T, 0) NEVER wipes out absorbedCold (tenant cannot exceed quota).
  //        - Over-claiming restoreAbsorbedObject throws without corrupting absorbedCold.
  //        - External shard takeover via loadVerifiedObject does NOT subtract from absorbedCold.
  {
    GrowthAccount account({.objectBytes = 10 * PAGE, .recordLimit = 64 * 1024});
    account.bindNamespace("ns-abs-t", "tenant-abs-t");
    account.setTenantQuota("tenant-abs-t", PAGE);
    const Database facet = makeDb("ns-abs-t", "obj-f", 1);
    const Database other = makeDb("ns-abs-t", "obj-other", 0);

    account.loadVerifiedObject(facet.object, {{1, PAGE}});
    account.absorbIdleColdObjects("tenant-abs-t");
    KJ_REQUIRE(account.stats().evictedDatabases == 0 && account.stats().trackedObjects == 0);
    KJ_REQUIRE(account.absorbedColdTenantBytes("tenant-abs-t") == PAGE);

    // Item 20: Refreshing remote estimate to 0 MUST NOT wipe out absorbed local cold bytes!
    account.setRemoteTenantBytes("tenant-abs-t", 0);
    account.loadVerifiedObject(other.object, {});
    KJ_REQUIRE(account.available(other).objectBytesFree == 10 * PAGE);
    KJ_REQUIRE(account.available(other).tenantBytesFree == 0,
        "setRemoteTenantBytes(0) must never erase absorbed cold baseline");
    KJ_REQUIRE(std::get<Refusal>(account.hold(other, PAGE)) == Refusal::QUOTA);

    // Over-claiming restore must throw without modifying absorbedCold!
    bool threwOverClaim = false;
    try {
      (void)account.restoreAbsorbedObject(facet.object, {{1, 2 * PAGE}}, account.coldVersion("ns-abs-t"));
    } catch (const std::logic_error&) {
      threwOverClaim = true;
    }
    KJ_REQUIRE(threwOverClaim && account.absorbedColdTenantBytes("tenant-abs-t") == PAGE);

    // Restore + delete absorbed facet frees its exact 1 page once (idempotent on repeat)!
    KJ_REQUIRE(account.restoreAbsorbedObject(facet.object, {{1, PAGE}}, account.coldVersion("ns-abs-t")));
    account.removeDatabase(facet);
    account.removeDatabase(facet);
    KJ_REQUIRE(account.localTenantBytes("tenant-abs-t") == 0);
    KJ_REQUIRE(account.absorbedColdTenantBytes("tenant-abs-t") == 0);
    KJ_REQUIRE(account.available(other).tenantBytesFree == PAGE);
    KJ_REQUIRE(std::holds_alternative<std::unique_ptr<GrowthHold>>(account.hold(other, PAGE)));

    // Two separate absorbed objects (obj-1 = 1 page, obj-2 = 2 pages): reopen obj-1 at 4 pages,
    // verify 6 pages total, verify idempotent delete of obj-1 while obj-2 stays absorbed, and
    // external loadVerifiedObject does NOT steal from obj-2's absorbedCold!
    account.setTenantQuota("tenant-abs-t", 10 * PAGE);
    const Database db1 = makeDb("ns-abs-t", "obj-1", 0);
    const Database db2 = makeDb("ns-abs-t", "obj-2", 0);
    const Database dbExternal = makeDb("ns-abs-t", "obj-ext", 0);
    account.loadVerifiedObject(db1.object, {{0, PAGE}});
    account.loadVerifiedObject(db2.object, {{0, 2 * PAGE}});
    account.absorbIdleColdObjects("tenant-abs-t");
    KJ_REQUIRE(account.absorbedColdTenantBytes("tenant-abs-t") == 3 * PAGE);
    KJ_REQUIRE(account.stats().evictedDatabases == 0 && account.stats().trackedObjects == 0);

    const uint64_t verObj1 = account.coldVersion("ns-abs-t");
    KJ_REQUIRE(account.restoreAbsorbedObject(db1.object, {{0, PAGE}}, verObj1));
    KJ_REQUIRE(!account.restoreAbsorbedObject(db1.object, {{0, PAGE}}, verObj1));
    KJ_REQUIRE(account.absorbedColdTenantBytes("tenant-abs-t") == 2 * PAGE);
    KJ_REQUIRE(account.localTenantBytes("tenant-abs-t") == 3 * PAGE, "no double charge on restore");

    account.reopenEvictedDatabase(db1, 4 * PAGE);
    account.reopenEvictedDatabase(db1, 4 * PAGE);  // Idempotent!
    KJ_REQUIRE(account.databaseBytes(db1) == 4 * PAGE);
    KJ_REQUIRE(account.absorbedColdTenantBytes("tenant-abs-t") == 2 * PAGE);
    KJ_REQUIRE(account.localTenantBytes("tenant-abs-t") == 6 * PAGE,
        "reopening absorbed obj-1 at 4 pages must settle only its prior 1 page and preserve obj-2's 2 pages");

    // External shard takeover via loadVerifiedObject must NOT debit absorbedCold!
    account.loadVerifiedObject(dbExternal.object, {{0, PAGE}});
    KJ_REQUIRE(account.absorbedColdTenantBytes("tenant-abs-t") == 2 * PAGE);
    KJ_REQUIRE(account.localTenantBytes("tenant-abs-t") == 7 * PAGE);
    account.removeDatabase(dbExternal);
    KJ_REQUIRE(account.localTenantBytes("tenant-abs-t") == 6 * PAGE);

    // Deleting obj-1 twice while obj-2 is still absorbed is idempotent and leaves obj-2's 2 pages intact!
    account.removeDatabase(db1);
    account.removeDatabase(db1);
    KJ_REQUIRE(account.localTenantBytes("tenant-abs-t") == 2 * PAGE);
    KJ_REQUIRE(account.absorbedColdTenantBytes("tenant-abs-t") == 2 * PAGE);

    // Remote usage + absorbedCold combine cleanly without clobbering or exceeding quota!
    account.setTenantQuota("tenant-abs-t", 4 * PAGE);
    account.setRemoteTenantBytes("tenant-abs-t", 2 * PAGE);
    KJ_REQUIRE(account.available(db1).tenantBytesFree == 0);
    KJ_REQUIRE(std::get<Refusal>(account.hold(db1, PAGE)) == Refusal::QUOTA);
    account.setRemoteTenantBytes("tenant-abs-t", PAGE);
    KJ_REQUIRE(account.available(db1).tenantBytesFree == PAGE);
    auto h = account.hold(db1, PAGE);
    KJ_REQUIRE(std::holds_alternative<std::unique_ptr<GrowthHold>>(h));
    KJ_REQUIRE(std::get<Refusal>(account.hold(db1, PAGE)) == Refusal::QUOTA);
    h = Refusal::QUOTA;  // Drop hold.

    // Finally restore and delete obj-2 -> everything back to 0 and tables empty!
    KJ_REQUIRE(account.restoreAbsorbedObject(db2.object, {{0, 2 * PAGE}}, account.coldVersion("ns-abs-t")));
    account.removeDatabase(db2);
    KJ_REQUIRE(account.localTenantBytes("tenant-abs-t") == 0);
    KJ_REQUIRE(account.absorbedColdTenantBytes("tenant-abs-t") == 0);
    KJ_REQUIRE(account.stats().evictedDatabases == 0 && account.stats().trackedObjects == 0);
  }

  //    (c) Bounded tables WITH intermediate bounds, exact headroom, and reopening
  //        after absorption across 2,000 cold objects (Item 21):
  {
    constexpr uint32_t BATCH = 16;
    GrowthAccount account({.objectBytes = 10 * PAGE, .recordLimit = 64 * 1024});
    account.bindNamespace("ns-cold", "tenant-cold");
    account.setTenantQuota("tenant-cold", 2000ull * PAGE);
    const Database probe = makeDb("ns-cold", "probe-empty", 0);

    for (uint32_t i = 0; i < 2000; ++i) {
      const Database cold = makeDb("ns-cold", "cold-obj-" + std::to_string(i), 0);
      account.loadVerifiedObject(cold.object, {});
      account.setDatabaseBytes(cold, PAGE);
      account.evictDatabase(cold);

      if ((i + 1) % BATCH == 0) {
        account.absorbIdleColdObjects("tenant-cold");
      }

      const auto mid = account.stats();
      const uint64_t expectedUsed = uint64_t{i + 1} * PAGE;
      const uint64_t expectedFree = uint64_t{2000 - (i + 1)} * PAGE;
      KJ_REQUIRE(mid.residentDatabases == 0 && mid.residentObjects == 0);
      KJ_REQUIRE(mid.evictedDatabases <= BATCH && mid.evictedObjects <= BATCH &&
          mid.trackedObjects <= BATCH,
          "intermediate maps must stay bounded throughout 2,000 evictions", mid.trackedObjects);
      KJ_REQUIRE(account.localTenantBytes("tenant-cold") == expectedUsed,
          "exact tenant total at every step without overcharge");
      KJ_REQUIRE(account.available(probe).tenantBytesFree == expectedFree,
          "exact remaining tenant headroom at every step");
    }

    // 2000 is divisible by 16 -> final absorption already ran; verify all tables are empty!
    auto st = account.stats();
    KJ_REQUIRE(st.residentDatabases == 0 && st.residentObjects == 0 &&
        st.evictedDatabases == 0 && st.evictedObjects == 0 && st.trackedObjects == 0,
        "idle cold rollup must leave zero per-database or per-object entries");
    KJ_REQUIRE(account.localTenantBytes("tenant-cold") == 2000ull * PAGE);
    KJ_REQUIRE(account.absorbedColdTenantBytes("tenant-cold") == 2000ull * PAGE);

    // Remote refresh to 0 must still keep the 2,000-page tenant full!
    account.setRemoteTenantBytes("tenant-cold", 0);
    const Database cold42 = makeDb("ns-cold", "cold-obj-42", 0);
    const Database cold42Facet = makeDb("ns-cold", "cold-obj-42", 1);
    const Database another = makeDb("ns-cold", "cold-obj-next", 0);
    // Unverified absorbed object refuses OBJECT_SIZE before verification.
    KJ_REQUIRE(std::get<Refusal>(account.hold(cold42Facet, PAGE)) == Refusal::OBJECT_SIZE);
    // Verified brand-new object sees full object headroom but 0 tenant headroom -> QUOTA!
    account.loadVerifiedObject(another.object, {});
    KJ_REQUIRE(account.available(another).objectBytesFree == 10 * PAGE);
    KJ_REQUIRE(account.available(another).tenantBytesFree == 0);
    KJ_REQUIRE(std::get<Refusal>(account.hold(another, PAGE)) == Refusal::QUOTA);

    // Restore cold-obj-42, reopen at PAGE (NO double charge -> stays 2,000 pages), delete it
    // (frees 1 exact page -> 1,999 pages), and re-absorb -> tables return to 0!
    KJ_REQUIRE(account.restoreAbsorbedObject(cold42.object, {{0, PAGE}}, account.coldVersion("ns-cold")));
    account.reopenEvictedDatabase(cold42, PAGE);
    KJ_REQUIRE(account.localTenantBytes("tenant-cold") == 2000ull * PAGE);
    account.removeDatabase(cold42);
    KJ_REQUIRE(account.localTenantBytes("tenant-cold") == 1999ull * PAGE);
    account.absorbIdleColdObjects("tenant-cold");
    st = account.stats();
    KJ_REQUIRE(st.residentDatabases == 0 && st.residentObjects == 0 &&
        st.evictedDatabases == 0 && st.evictedObjects == 0 && st.trackedObjects == 0);
    KJ_REQUIRE(account.absorbedColdTenantBytes("tenant-cold") == 1999ull * PAGE);

    // Now the 1 freed page admits `another` once and refuses a second page with QUOTA!
    account.loadVerifiedObject(another.object, {});
    KJ_REQUIRE(account.available(another).tenantBytesFree == PAGE);
    auto h = account.hold(another, PAGE);
    KJ_REQUIRE(std::holds_alternative<std::unique_ptr<GrowthHold>>(h));
    std::get<std::unique_ptr<GrowthHold>>(h)->commit();
    KJ_REQUIRE(account.localTenantBytes("tenant-cold") == 2000ull * PAGE);
    KJ_REQUIRE(std::get<Refusal>(account.hold(another, PAGE)) == Refusal::QUOTA);
  }

  //    (d) Item 10 exact race: stale restore after growth + re-absorption must be rejected
  //        against a cold version that survives cleanup so X can NEVER exceed its 2-page limit!
  {
    GrowthAccount account({.objectBytes = 2 * PAGE, .recordLimit = 64 * 1024});
    account.bindNamespace("ns-item10", "tenant-item10");
    account.setTenantQuota("tenant-item10", 10 * PAGE);
    const Database root = makeDb("ns-item10", "obj-x", 0);
    const Database facet1 = makeDb("ns-item10", "obj-x", 1);
    const Database facet2 = makeDb("ns-item10", "obj-x", 2);

    account.loadVerifiedObject(root.object, {{0, PAGE}});
    account.absorbIdleColdObjects("tenant-item10");
    KJ_REQUIRE(account.absorbedColdNamespaceBytes("ns-item10") == PAGE);

    // Reader A captures coldVersion and reads X's 1-page root image, then pauses.
    const uint64_t verA = account.coldVersion("ns-item10");
    KJ_REQUIRE(verA > 0);

    // Writer B restores X, adds a 1-page facet, uploads, evicts and absorbs BOTH pages!
    const uint64_t verB = account.coldVersion("ns-item10");
    KJ_REQUIRE(account.restoreAbsorbedObject(root.object, {{0, PAGE}}, verB));
    // Cleanup with absorbedCold == 0 must NOT reset coldVersion back to an earlier value!
    const uint64_t verAfterRestore = account.coldVersion("ns-item10");
    KJ_REQUIRE(verAfterRestore > verA);
    auto holdB = account.hold(facet1, PAGE);
    KJ_REQUIRE(std::holds_alternative<std::unique_ptr<GrowthHold>>(holdB));
    std::get<std::unique_ptr<GrowthHold>>(holdB)->commit();
    KJ_REQUIRE(account.objectBytes(root.object) == 2 * PAGE);
    account.evictDatabase(facet1);
    account.absorbIdleColdObjects("tenant-item10");
    KJ_REQUIRE(account.absorbedColdNamespaceBytes("ns-item10") == 2 * PAGE);
    const uint64_t verAfterReabsorb = account.coldVersion("ns-item10");
    KJ_REQUIRE(verAfterReabsorb > verAfterRestore);

    // A wakes up and attempts to restore its stale 1-page image (fits tenant's 2-page pool!):
    // MUST be rejected both with stale verA AND even if passed the current version (byte mismatch)!
    KJ_REQUIRE(!account.restoreAbsorbedObject(root.object, {{0, PAGE}}, verA),
        "stale coldVersion must reject A's old 1-page image");
    KJ_REQUIRE(!account.restoreAbsorbedObject(root.object, {{0, PAGE}}, verAfterReabsorb),
        "even current version must reject 1-page image against singly-absorbed 2-page bucket");
    KJ_REQUIRE(account.absorbedColdNamespaceBytes("ns-item10") == 2 * PAGE);
    KJ_REQUIRE(std::get<Refusal>(account.hold(facet2, PAGE)) == Refusal::OBJECT_SIZE,
        "X must stay unverified and refuse facet2 rather than holding 3 pages");

    // Once A refreshes and restores the accurate 2-page image, facet2 is STILL refused OBJECT_SIZE!
    KJ_REQUIRE(account.restoreAbsorbedObject(root.object, {{0, PAGE}, {1, PAGE}}, verAfterReabsorb));
    KJ_REQUIRE(account.objectBytes(root.object) == 2 * PAGE);
    KJ_REQUIRE(std::get<Refusal>(account.hold(facet2, PAGE)) == Refusal::OBJECT_SIZE);

    // Even when X is re-absorbed at the SAME 1-page total (so bucket byte total matches),
    // a stale version captured before restore/re-absorb MUST STILL be rejected!
    account.removeDatabase(facet1);
    account.absorbIdleColdObjects("tenant-item10");
    const uint64_t verSameSize1 = account.coldVersion("ns-item10");
    KJ_REQUIRE(account.restoreAbsorbedObject(root.object, {{0, PAGE}}, verSameSize1));
    account.absorbIdleColdObjects("tenant-item10");
    KJ_REQUIRE(account.coldVersion("ns-item10") > verSameSize1);
    KJ_REQUIRE(!account.restoreAbsorbedObject(root.object, {{0, PAGE}}, verSameSize1),
        "stale coldVersion must be rejected even when re-absorbed byte size is unchanged");
    KJ_REQUIRE(account.restoreAbsorbedObject(root.object, {{0, PAGE}}, account.coldVersion("ns-item10")));
  }

  //    (e) Item 14 exact race: delayed restore of deleted/cleaned-up object X must NEVER debit
  //        still-absorbed object Y's page (tested for BOTH distinct buckets AND colliding buckets)!
  {
    auto runItem14ReplayScenario = [&](const std::string& objXId, const std::string& objYId) {
      GrowthAccount account({.objectBytes = 10 * PAGE, .recordLimit = 64 * 1024});
      account.bindNamespace("ns-item14", "tenant-item14");
      account.setTenantQuota("tenant-item14", 10 * PAGE);
      const Database xFacet = makeDb("ns-item14", objXId, 1);
      const Database yRoot = makeDb("ns-item14", objYId, 0);

      account.loadVerifiedObject(xFacet.object, {{1, PAGE}});
      account.loadVerifiedObject(yRoot.object, {{0, PAGE}});
      account.absorbIdleColdObjects("tenant-item14");
      KJ_REQUIRE(account.absorbedColdNamespaceBytes("ns-item14") == 2 * PAGE);

      // A reads X's facet at verA and waits.
      const uint64_t verA = account.coldVersion("ns-item14");

      // B restores X, marks X's facet deleted and removes it, then cleanup drops X's empty entry!
      KJ_REQUIRE(account.restoreAbsorbedObject(xFacet.object, {{1, PAGE}}, account.coldVersion("ns-item14")));
      account.removeDatabase(xFacet);
      account.absorbIdleColdObjects("tenant-item14");
      KJ_REQUIRE(account.stats().trackedObjects == 0);
      KJ_REQUIRE(account.absorbedColdNamespaceBytes("ns-item14") == PAGE);
      KJ_REQUIRE(account.localTenantBytes("tenant-item14") == PAGE);

      // A's delayed restore with stale verA AND even a forged current-version replay of X MUST
      // BOTH be rejected without debiting Y's page!
      KJ_REQUIRE(!account.restoreAbsorbedObject(xFacet.object, {{1, PAGE}}, verA),
          "delayed restore of deleted X with stale version must be rejected");
      KJ_REQUIRE(!account.restoreAbsorbedObject(xFacet.object, {{1, PAGE}}, account.coldVersion("ns-item14")),
          "identity summary must reject replay of deleted X against Y's absorbed page");
      KJ_REQUIRE(account.absorbedColdNamespaceBytes("ns-item14") == PAGE);
      KJ_REQUIRE(account.localTenantBytes("tenant-item14") == PAGE);

      // A observes deletion, loads X as empty, removes X again -> Y STILL retains its 1-page charge!
      account.loadVerifiedObject(xFacet.object, {});
      account.removeDatabase(xFacet);
      KJ_REQUIRE(account.absorbedColdNamespaceBytes("ns-item14") == PAGE);
      KJ_REQUIRE(account.localTenantBytes("tenant-item14") == PAGE);

      // Finally restore Y to prove Y's absorbed identity and exact 1-page charge stayed intact!
      KJ_REQUIRE(account.restoreAbsorbedObject(yRoot.object, {{0, PAGE}}, account.coldVersion("ns-item14")));
      KJ_REQUIRE(account.objectBytes(yRoot.object) == PAGE);
      KJ_REQUIRE(account.absorbedColdNamespaceBytes("ns-item14") == 0);
    };

    runItem14ReplayScenario("obj-x-distinct", "obj-y-distinct");
    // Exercise 400 pairs so multiple pairs collide in the 64-bucket absorbed summary!
    for (uint32_t k = 0; k < 400; ++k) {
      runItem14ReplayScenario("obj-collide-x", "obj-collide-y-" + std::to_string(k));
    }
  }

  //    (f) Item 23 exact takeover scenario: registering a 1-page root via setDatabaseBytes()
  //        must NOT mark the object coldVerified, so a subsequent loadVerifiedObject() supplying
  //        the complete 2-page root-and-facet inventory installs the cold facet and enforces the
  //        2-page object limit without double-charging the resident root!
  {
    GrowthAccount account({.objectBytes = 2 * PAGE, .recordLimit = 64 * 1024});
    account.bindNamespace("ns-item23", "tenant-item23");
    account.setTenantQuota("tenant-item23", 10 * PAGE);
    const Database root = makeDb("ns-item23", "obj-takeover", 0);
    const Database facet1 = makeDb("ns-item23", "obj-takeover", 1);
    const Database facet2 = makeDb("ns-item23", "obj-takeover", 2);

    // Takeover registers 1-page root before full facet scan finishes.
    account.setDatabaseBytes(root, PAGE);
    KJ_REQUIRE(account.objectBytes(root.object) == PAGE);

    // Full scan supplies accurate 2-page root-and-facet inventory via loadVerifiedObject():
    account.loadVerifiedObject(root.object, {{0, PAGE}, {1, PAGE}});
    KJ_REQUIRE(account.databaseBytes(root) == PAGE, "resident root stays 1 page (no double charge)");
    KJ_REQUIRE(account.objectBytes(root.object) == 2 * PAGE,
        "loadVerifiedObject must install cold facet 1 instead of returning early");
    KJ_REQUIRE(account.localTenantBytes("tenant-item23") == 2 * PAGE);
    KJ_REQUIRE(account.stats().residentDatabases == 1 && account.stats().evictedDatabases == 1);
    KJ_REQUIRE(std::get<Refusal>(account.hold(facet2, PAGE)) == Refusal::OBJECT_SIZE,
        "another writer must NOT exceed the 2-page object limit");

    // Second call is an idempotent no-op.
    account.loadVerifiedObject(root.object, {{0, PAGE}, {1, PAGE}});
    KJ_REQUIRE(account.objectBytes(root.object) == 2 * PAGE);
    KJ_REQUIRE(account.localTenantBytes("tenant-item23") == 2 * PAGE);
    // Reopening facet 1 works cleanly and removes its evicted entry once.
    account.reopenEvictedDatabase(facet1, PAGE);
    KJ_REQUIRE(account.objectBytes(root.object) == 2 * PAGE);
    KJ_REQUIRE(account.stats().residentDatabases == 2 && account.stats().evictedDatabases == 0);
  }

  //    (g) Item 24: REAL multi-facet sibling test on ONE object (65 databases: root 0 + facets 1..64)
  //        forcing multiple hash-table rehashes during single-call restoreAbsorbedObject() and
  //        loadVerifiedObject(), plus per-facet reopen and deletion leaving siblings intact!
  {
    constexpr uint32_t TOTAL_DBS = 65;
    GrowthAccount account({.objectBytes = 100 * PAGE, .recordLimit = 64 * 1024});
    account.bindNamespace("ns-item24", "tenant-item24");
    account.setTenantQuota("tenant-item24", 200 * PAGE);
    const Object multiObj{"ns-item24", "obj-many-facets"};

    std::vector<std::pair<uint32_t, uint64_t>> allDbs;
    allDbs.reserve(TOTAL_DBS);
    for (uint32_t d = 0; d < TOTAL_DBS; ++d) {
      allDbs.emplace_back(d, PAGE);
    }
    account.loadVerifiedObject(multiObj, allDbs);
    account.absorbIdleColdObjects("tenant-item24");
    KJ_REQUIRE(account.stats().evictedDatabases == 0 && account.stats().trackedObjects == 0);
    KJ_REQUIRE(account.absorbedColdNamespaceBytes("ns-item24") == TOTAL_DBS * PAGE);

    // Restore all 65 facets of the SAME object in one call (triggers rehashes in evictedDatabases)!
    KJ_REQUIRE(account.restoreAbsorbedObject(multiObj, allDbs, account.coldVersion("ns-item24")));
    KJ_REQUIRE(account.absorbedColdNamespaceBytes("ns-item24") == 0);
    KJ_REQUIRE(account.stats().evictedDatabases == TOTAL_DBS);
    KJ_REQUIRE(account.objectBytes(multiObj) == TOTAL_DBS * PAGE);
    KJ_REQUIRE(account.localTenantBytes("tenant-item24") == TOTAL_DBS * PAGE);

    // Reopen sibling facet 1 at 4 pages: settles ONLY facet 1's 1 page, leaving 64 siblings intact!
    const Database facet1{multiObj, 1};
    const Database facet2{multiObj, 2};
    account.reopenEvictedDatabase(facet1, 4 * PAGE);
    KJ_REQUIRE(account.databaseBytes(facet1) == 4 * PAGE);
    KJ_REQUIRE(account.stats().residentDatabases == 1);
    KJ_REQUIRE(account.stats().evictedDatabases == TOTAL_DBS - 1);
    KJ_REQUIRE(account.objectBytes(multiObj) == (TOTAL_DBS + 3) * PAGE);

    // Delete evicted sibling facet 2: frees exact 1 page!
    account.removeDatabase(facet2);
    KJ_REQUIRE(account.stats().evictedDatabases == TOTAL_DBS - 2);
    KJ_REQUIRE(account.objectBytes(multiObj) == (TOTAL_DBS + 2) * PAGE);
  }

  //    (h) Item 25: Retain per-namespace absorbed balance and settle cleanly on namespace purge
  //        under bucket-format §9 without harming sibling namespaces of the same tenant!
  {
    GrowthAccount account({.objectBytes = 10 * PAGE, .recordLimit = 64 * 1024});
    account.bindNamespace("ns-purge-1", "tenant-purge");
    account.bindNamespace("ns-purge-2", "tenant-purge");
    account.setTenantQuota("tenant-purge", 4 * PAGE);

    const Database a1 = makeDb("ns-purge-1", "obj-a1", 0);
    const Database a2 = makeDb("ns-purge-1", "obj-a2", 0);
    const Database b1 = makeDb("ns-purge-2", "obj-b1", 0);
    const Database b2 = makeDb("ns-purge-2", "obj-b2", 0);
    const Database bNew = makeDb("ns-purge-2", "obj-b-new", 0);

    account.loadVerifiedObject(a1.object, {{0, PAGE}});
    account.loadVerifiedObject(a2.object, {{0, PAGE}});
    account.loadVerifiedObject(b1.object, {{0, PAGE}});
    account.loadVerifiedObject(b2.object, {{0, PAGE}});
    account.absorbIdleColdObjects("tenant-purge");

    KJ_REQUIRE(account.absorbedColdNamespaceBytes("ns-purge-1") == 2 * PAGE);
    KJ_REQUIRE(account.absorbedColdNamespaceBytes("ns-purge-2") == 2 * PAGE);
    KJ_REQUIRE(account.absorbedColdTenantBytes("tenant-purge") == 4 * PAGE);
    account.loadVerifiedObject(bNew.object, {});
    KJ_REQUIRE(account.available(bNew).tenantBytesFree == 0);
    KJ_REQUIRE(std::get<Refusal>(account.hold(bNew, PAGE)) == Refusal::QUOTA);

    // Purge ns-purge-1 under bucket-format §9 -> returns its exact 2 absorbed pages to tenant!
    account.removeNamespace("ns-purge-1");
    account.removeNamespace("ns-purge-1");  // Idempotent!
    KJ_REQUIRE(account.absorbedColdNamespaceBytes("ns-purge-1") == 0);
    KJ_REQUIRE(account.absorbedColdNamespaceBytes("ns-purge-2") == 2 * PAGE);
    KJ_REQUIRE(account.absorbedColdTenantBytes("tenant-purge") == 2 * PAGE);
    KJ_REQUIRE(account.localTenantBytes("tenant-purge") == 2 * PAGE);
    KJ_REQUIRE(account.available(bNew).tenantBytesFree == 2 * PAGE,
        "surviving namespace must immediately recover purged namespace's absorbed quota");

    // Surviving namespace can now allocate its freed 2 pages and still blocks a 3rd!
    auto hSurv = account.hold(bNew, 2 * PAGE);
    KJ_REQUIRE(std::holds_alternative<std::unique_ptr<GrowthHold>>(hSurv));
    // Active hold blocks removing ns-purge-2 until hold is settled!
    bool threwActiveHold = false;
    try { account.removeNamespace("ns-purge-2"); } catch (const std::logic_error&) { threwActiveHold = true; }
    KJ_REQUIRE(threwActiveHold);
    std::get<std::unique_ptr<GrowthHold>>(hSurv)->commit();
    KJ_REQUIRE(account.localTenantBytes("tenant-purge") == 4 * PAGE);
    KJ_REQUIRE(std::get<Refusal>(account.hold(bNew, PAGE)) == Refusal::QUOTA);

    // Removing ns-purge-2 settles BOTH resident (bNew: 2 pages) AND absorbed (b1+b2: 2 pages)!
    account.removeNamespace("ns-purge-2");
    KJ_REQUIRE(account.localTenantBytes("tenant-purge") == 0);
    KJ_REQUIRE(account.absorbedColdTenantBytes("tenant-purge") == 0);
    KJ_REQUIRE(account.stats().residentDatabases == 0 && account.stats().trackedObjects == 0);
  }

  //    (i) Item 26: Cleanup absorbing a verified database between available() and holdFinalBytes()
  //        inside reserveCommit() must return a retryable Refusal::OBJECT_SIZE (never throw
  //        logic_error!), AND pinVerifiedObject() pins verification through admission!
  {
    struct AbsorbOnAvailableBudget final: GrowthBudget {
      GrowthAccount& inner;
      std::string tenant;
      bool armed = true;
      AbsorbOnAvailableBudget(GrowthAccount& inner, std::string tenant)
          : inner(inner), tenant(std::move(tenant)) {}
      CommitBudget available(const Database& db) const override {
        const auto b = inner.available(db);
        if (armed) inner.absorbIdleColdObjects(tenant);  // Race right after available()!
        return b;
      }
      std::variant<std::unique_ptr<GrowthHold>, Refusal> hold(const Database& db, uint64_t g) override {
        return inner.hold(db, g);
      }
      std::variant<std::unique_ptr<GrowthHold>, Refusal> holdFinalBytes(
          const Database& db, uint64_t f) override {
        return inner.holdFinalBytes(db, f);
      }
    };

    GrowthAccount account({.objectBytes = 4 * PAGE, .recordLimit = 64 * 1024});
    account.bindNamespace("ns-item26", "tenant-item26");
    account.setTenantQuota("tenant-item26", PAGE);
    const Database dbRst = makeDb("ns-item26", "obj-rst", 0);
    // Load the complete verified inventory BEFORE racing cleanup (Item 26).
    account.loadVerifiedObject(dbRst.object, {{0, PAGE}});

    FakeNodeUpload nodeUpload(64 * 1024);
    FakePendingAdmission adm(defaultPendingLimits(5000), nodeUpload);
    const ProposedCommit resetProp{
      .previousBytes = PAGE,
      .recordBytes = 512,
      .pageSize = PAGE,
      .finalPageCount = 0,
    };

    // Unpinned race: cleanup absorbs verified dbRst between available() and holdFinalBytes() ->
    // reserveCommit() returns Refusal::OBJECT_SIZE cleanly without throwing or calling pending!
    AbsorbOnAvailableBudget racing(account, "tenant-item26");
    const auto racedDec = reserveCommit(dbRst, resetProp, racing, adm);
    KJ_REQUIRE(std::holds_alternative<Refusal>(racedDec) &&
        std::get<Refusal>(racedDec) == Refusal::OBJECT_SIZE,
        "reset racing against absorption must return Refusal::OBJECT_SIZE instead of throwing");
    KJ_REQUIRE(adm.state->reserveCalls == 0, "pending admission must not be touched on refusal");
    KJ_REQUIRE(account.absorbedColdNamespaceBytes("ns-item26") == PAGE);

    // Restore dbRst, acquire pinVerifiedObject(), and retry through the SAME racing wrapper:
    // cleanup cannot absorb the pinned object, so reserveCommit() succeeds on the first try!
    KJ_REQUIRE(account.restoreAbsorbedObject(dbRst.object, {{0, PAGE}}, account.coldVersion("ns-item26")));
    {
      auto pin = account.pinVerifiedObject(dbRst.object);
      KJ_REQUIRE(pin != nullptr);
      auto pinnedDec = reserveCommit(dbRst, resetProp, racing, adm);
      KJ_REQUIRE(std::holds_alternative<ReservedCommit>(pinnedDec),
          "pinVerifiedObject must prevent absorption between available() and holdFinalBytes()");
      auto reserved = std::move(std::get<ReservedCommit>(pinnedDec));
      reserved.growth->commit();
      adm.commitTicket(std::move(reserved.pending), resetProp.recordBytes);
      adm.confirmAndUploadAll();
    }
    KJ_REQUIRE(account.localTenantBytes("tenant-item26") == 0);
    KJ_REQUIRE(account.absorbedColdNamespaceBytes("ns-item26") == 0);
    KJ_REQUIRE(account.stats().trackedObjects == 0);
  }

  //    (i2) Item 30: Cleanup MUST NOT absorb an object whose inventory is incomplete
  //         (e.g. root registered and evicted during takeover before loadVerifiedObject
  //         finishes); otherwise both loadVerifiedObject (absorbed identity) and
  //         restoreAbsorbedObject (larger accurate total) fail and wedge the object!
  {
    GrowthAccount account({.objectBytes = 3 * PAGE, .recordLimit = 64 * 1024});
    account.bindNamespace("ns-item30", "tenant-item30");
    account.setTenantQuota("tenant-item30", 10 * PAGE);
    const Database root = makeDb("ns-item30", "obj-incomplete", 0);
    const Database facet1 = makeDb("ns-item30", "obj-incomplete", 1);
    const Database facet2 = makeDb("ns-item30", "obj-incomplete", 2);

    // A registers X's 1-page root during takeover (coldVerified == false) and evicts it.
    account.setDatabaseBytes(root, PAGE);
    account.evictDatabase(root);

    // Cleanup runs BEFORE takeover finishes loading X's complete 2-page inventory:
    // incomplete root MUST stay tracked in evictedDatabases (never absorbed into absorbedCold).
    account.absorbIdleColdObjects("tenant-item30");
    KJ_REQUIRE(account.absorbedColdNamespaceBytes("ns-item30") == 0,
        "cleanup must not absorb an object whose inventory is incomplete");
    KJ_REQUIRE(account.stats().evictedDatabases == 1);
    KJ_REQUIRE(account.localTenantBytes("tenant-item30") == PAGE);

    // B now supplies X's accurate 2-page inventory (root + facet1): verification MUST
    // succeed without double-counting root, and X MUST be able to grow up to its 3-page limit!
    account.loadVerifiedObject(root.object, {{0, PAGE}, {1, PAGE}});
    KJ_REQUIRE(account.objectBytes(root.object) == 2 * PAGE);
    KJ_REQUIRE(account.localTenantBytes("tenant-item30") == 2 * PAGE);
    KJ_REQUIRE(account.available(facet2).objectBytesFree == PAGE);

    // Once verified and idle, subsequent cleanup absorbs the COMPLETE 2-page inventory cleanly,
    // and restoreAbsorbedObject() restores it so X can grow to its 3-page limit!
    account.absorbIdleColdObjects("tenant-item30");
    KJ_REQUIRE(account.absorbedColdNamespaceBytes("ns-item30") == 2 * PAGE);
    KJ_REQUIRE(account.stats().evictedDatabases == 0 && account.stats().trackedObjects == 0);
    KJ_REQUIRE(account.restoreAbsorbedObject(root.object, {{0, PAGE}, {1, PAGE}},
        account.coldVersion("ns-item30")));
    auto holdFacet2 = account.hold(facet2, PAGE);
    KJ_REQUIRE(std::holds_alternative<std::unique_ptr<GrowthHold>>(holdFacet2),
        "verified object must be able to grow after incomplete-root cleanup race");
    std::get<std::unique_ptr<GrowthHold>>(holdFacet2)->commit();
    KJ_REQUIRE(account.objectBytes(root.object) == 3 * PAGE);
    KJ_REQUIRE(std::get<Refusal>(account.hold(facet2, PAGE)) == Refusal::OBJECT_SIZE);
  }

  //    (j) Item 29 (can follow): duplicate database numbers and overflowing verified totals
  //        are rejected with invalid_argument / overflow_error on both restore and load!
  {
    GrowthAccount account({.objectBytes = 10 * PAGE, .recordLimit = 64 * 1024});
    account.bindNamespace("ns-item29", "tenant-item29");
    const Object obj{"ns-item29", "obj-29"};
    account.loadVerifiedObject(obj, {{0, PAGE}});
    account.absorbIdleColdObjects("tenant-item29");
    const uint64_t v = account.coldVersion("ns-item29");

    auto throwsInvalidArg = [](auto&& fn) {
      try { fn(); return false; } catch (const std::invalid_argument&) { return true; }
    };
    auto throwsOverflow = [](auto&& fn) {
      try { fn(); return false; } catch (const std::overflow_error&) { return true; }
    };

    KJ_REQUIRE(throwsInvalidArg([&] {
      (void)account.restoreAbsorbedObject(obj, {{0, PAGE}, {0, PAGE}}, v);
    }));
    KJ_REQUIRE(throwsOverflow([&] {
      (void)account.restoreAbsorbedObject(obj, {{0, std::numeric_limits<uint64_t>::max()}, {1, 1}}, v);
    }));
    const Object objNew{"ns-item29", "obj-29-new"};
    KJ_REQUIRE(throwsInvalidArg([&] {
      account.loadVerifiedObject(objNew, {{1, PAGE}, {1, PAGE}});
    }));
    KJ_REQUIRE(throwsOverflow([&] {
      account.loadVerifiedObject(objNew, {{0, std::numeric_limits<uint64_t>::max()}, {1, 1}});
    }));
    KJ_REQUIRE(account.absorbedColdNamespaceBytes("ns-item29") == PAGE);
    KJ_REQUIRE(account.coldVersion("ns-item29") == v);
  }

  // 4. Disabled limits (0), saturating remote (UINT64_MAX + 1 local page), and identical
  //    object IDs across different namespaces/tenants.
  {
    GrowthAccount unlimited({.objectBytes = 0, .recordLimit = 64 * 1024});
    unlimited.bindNamespace("ns-u", "tenant-u");
    unlimited.setTenantQuota("tenant-u", 0);
    const auto availU = unlimited.available(makeDb("ns-u", "obj-same", 0));
    KJ_REQUIRE(availU.objectBytesFree == std::numeric_limits<uint64_t>::max());
    KJ_REQUIRE(availU.tenantBytesFree == std::numeric_limits<uint64_t>::max());
    KJ_REQUIRE(std::holds_alternative<std::unique_ptr<GrowthHold>>(
        unlimited.hold(makeDb("ns-u", "obj-same", 0), 1ull << 40)));

    GrowthAccount sep({.objectBytes = 2 * PAGE, .recordLimit = 64 * 1024});
    sep.bindNamespace("ns-t1", "tenant-1");
    sep.bindNamespace("ns-t2", "tenant-2");
    sep.setTenantQuota("tenant-1", 100 * PAGE);
    sep.setTenantQuota("tenant-2", 100 * PAGE);
    const Database sameIdT1 = makeDb("ns-t1", "shared-object-id", 0);
    const Database sameIdT2 = makeDb("ns-t2", "shared-object-id", 0);

    // Saturating remote + 1 local page must NOT wrap around to small used bytes!
    sep.setDatabaseBytes(sameIdT1, PAGE);
    sep.setRemoteTenantBytes("tenant-1", std::numeric_limits<uint64_t>::max());
    KJ_REQUIRE(sep.available(sameIdT1).tenantBytesFree == 0);
    KJ_REQUIRE(std::get<Refusal>(sep.hold(sameIdT1, PAGE)) == Refusal::QUOTA);

    // Identical objectId in tenant-2 / ns-t2 is completely isolated!
    const auto availT2 = sep.available(sameIdT2);
    KJ_REQUIRE(availT2.objectBytesFree == 2 * PAGE);
    KJ_REQUIRE(availT2.tenantBytesFree == 100 * PAGE);
    KJ_REQUIRE(std::holds_alternative<std::unique_ptr<GrowthHold>>(sep.hold(sameIdT2, 2 * PAGE)));
  }
}

class RacingGrowthBudget final: public GrowthBudget {
public:
  RacingGrowthBudget(CommitBudget visible, std::variant<std::unique_ptr<GrowthHold>, Refusal> holdOutcome)
      : visible(visible), holdOutcome(std::move(holdOutcome)) {}

  CommitBudget available(const Database&) const override { return visible; }
  std::variant<std::unique_ptr<GrowthHold>, Refusal> hold(const Database&, uint64_t growth) override {
    ++holdCalls;
    lastGrowth = growth;
    if (auto* refusal = std::get_if<Refusal>(&holdOutcome)) return *refusal;
    return std::unique_ptr<GrowthHold>{nullptr};
  }

  CommitBudget visible;
  std::variant<std::unique_ptr<GrowthHold>, Refusal> holdOutcome;
  uint64_t holdCalls = 0;
  uint64_t lastGrowth = 0;
};

void testAllRefusalsReopenRollbackAndPostCommitDistinction() {
  constexpr uint32_t PAGE = 4096;
  constexpr uint64_t RECORD_LIMIT = 4 * PAGE;

  const Database dbId = makeDb("ns-main", "obj-1", 0);
  const Database otherFacet = makeDb("ns-main", "obj-1", 1);

  GrowthAccount account({.objectBytes = 6 * PAGE, .recordLimit = RECORD_LIMIT});
  account.bindNamespace("ns-main", "tenant-a");
  account.setTenantQuota("tenant-a", 8 * PAGE);
  account.setDatabaseBytes(otherFacet, 2 * PAGE);

  FakeDurableDb db = FakeDurableDb::create(dbId, PAGE, 2);
  account.setDatabaseBytes(dbId, db.bytes());  // object total = 4 pages, tenant total = 4 pages

  FakeNodeUpload nodeUpload(10 * PAGE);
  FakePendingAdmission admission(PendingLimits{.bytes = 6 * PAGE, .count = 2, .ageMs = 100}, nodeUpload, /*term=*/7);

  auto verifyNoMutationAndReopen = [&](const DurableDiskImage& before,
                                       uint64_t expectedPendingBytes, uint64_t expectedPendingCount,
                                       uint64_t expectedNodeBytes) {
    KJ_REQUIRE(db.snapshot() == before, "refused write must leave live state untouched");
    KJ_REQUIRE(account.reservedObjectBytes(dbId.object) == 0, "no growth reservation may leak on refusal");
    KJ_REQUIRE(account.reservedTenantBytes("tenant-a") == 0, "no tenant reservation may leak on refusal");
    KJ_REQUIRE(admission.pending().bytes == expectedPendingBytes);
    KJ_REQUIRE(admission.pending().count == expectedPendingCount);
    KJ_REQUIRE(nodeUpload.usedBytes == expectedNodeBytes);
    db = db.reopen();
    KJ_REQUIRE(db.snapshot() == before, "reopened persisted image must match pre-refusal state");
  };

  // Self-test of reopen(): injecting a persisted frame followed by restoring live counters
  // fools an in-memory snapshot check but is immediately caught by reopen()!
  {
    FakeDurableDb probe = FakeDurableDb::create(dbId, PAGE, 2);
    const auto before = probe.snapshot();
    probe.persisted->committedFrames += 1;  // leaked durable frame!
    probe.live = before;                    // restore live counters!
    KJ_REQUIRE(probe.snapshot() == before, "live counters alone are fooled");
    const auto reopened = probe.reopen();
    KJ_REQUIRE(reopened.snapshot() != before, "reopen() must expose persisted frame leak");
  }

  // 1. RECORD_SIZE (raw frames fit, metadata puts whole record 1 byte over limit; growth == 0).
  {
    const auto before = db.snapshot();
    const uint64_t callsBefore = admission.state->reserveCalls;
    const auto res = executeTransaction(db, /*nextPageCount=*/2,
        /*frameBytes=*/RECORD_LIMIT - 64, /*metadataBytes=*/65, account, admission);
    KJ_REQUIRE(std::get<Refusal>(res.status) == Refusal::RECORD_SIZE);
    KJ_REQUIRE(admission.state->reserveCalls == callsBefore);
    verifyNoMutationAndReopen(before, 0, 0, 0);
  }

  // 2. OBJECT_SIZE (other facet holds 2 pages, db has 2 pages, object limit is 6 -> +3 pages refused).
  {
    const auto before = db.snapshot();
    const uint64_t callsBefore = admission.state->reserveCalls;
    const auto res = executeTransaction(db, /*nextPageCount=*/5, PAGE, 128, account, admission);
    KJ_REQUIRE(std::get<Refusal>(res.status) == Refusal::OBJECT_SIZE);
    KJ_REQUIRE(admission.state->reserveCalls == callsBefore);
    verifyNoMutationAndReopen(before, 0, 0, 0);
  }

  // 3. QUOTA (remote estimate brings tenant to 7 pages of 8; object has 2 pages free, +2 pages hits QUOTA).
  {
    account.setRemoteTenantBytes("tenant-a", 3 * PAGE);
    const auto before = db.snapshot();
    const uint64_t callsBefore = admission.state->reserveCalls;
    const auto res = executeTransaction(db, /*nextPageCount=*/4, PAGE, 128, account, admission);
    KJ_REQUIRE(std::get<Refusal>(res.status) == Refusal::QUOTA);
    KJ_REQUIRE(admission.state->reserveCalls == callsBefore);
    verifyNoMutationAndReopen(before, 0, 0, 0);
    account.setRemoteTenantBytes("tenant-a", 0);
  }

  // 4. PENDING_BYTES (pending limit is 6 pages; hold 4 pages, then propose 3 pages -> growth hold rolled back).
  {
    auto heldTicket = std::move(std::get<Ticket>(admission.reserve(4 * PAGE)));
    const auto before = db.snapshot();
    const uint64_t callsBefore = admission.state->reserveCalls;
    const auto res = executeTransaction(db, /*nextPageCount=*/3, 3 * PAGE, 1, account, admission);
    KJ_REQUIRE(std::get<Refusal>(res.status) == Refusal::PENDING_BYTES);
    KJ_REQUIRE(admission.state->reserveCalls == callsBefore + 1);
    verifyNoMutationAndReopen(before, 4 * PAGE, 1, 4 * PAGE);
    heldTicket.reset();
  }

  // 5. PENDING_COUNT (count limit is 2; hold 2 tickets, then propose growing write -> growth hold rolled back).
  {
    auto t1 = std::move(std::get<Ticket>(admission.reserve(PAGE)));
    auto t2 = std::move(std::get<Ticket>(admission.reserve(PAGE)));
    const auto before = db.snapshot();
    const auto res = executeTransaction(db, /*nextPageCount=*/3, PAGE, 64, account, admission);
    KJ_REQUIRE(std::get<Refusal>(res.status) == Refusal::PENDING_COUNT);
    verifyNoMutationAndReopen(before, 2 * PAGE, 2, 2 * PAGE);
    t1.reset();
    t2.reset();
  }

  // 6. NODE_UNUPLOADED_BYTES (shared node upload headroom exhausted by another stream -> growth hold rolled back).
  {
    KJ_REQUIRE(nodeUpload.reserve(9 * PAGE));
    const auto before = db.snapshot();
    const auto res = executeTransaction(db, /*nextPageCount=*/3, 2 * PAGE, 64, account, admission);
    KJ_REQUIRE(std::get<Refusal>(res.status) == Refusal::NODE_UNUPLOADED_BYTES);
    verifyNoMutationAndReopen(before, 0, 0, 9 * PAGE);
    nodeUpload.release(9 * PAGE);
  }

  // 7. TERM_INACTIVE: inactive issuer, uncovered byte allowance, wrong issuer, and stale term.
  {
    const auto before = db.snapshot();
    admission.state->active = false;
    KJ_REQUIRE(std::get<Refusal>(executeTransaction(db, 3, PAGE, 64, account, admission).status) ==
        Refusal::TERM_INACTIVE);
    verifyNoMutationAndReopen(before, 0, 0, 0);
    admission.state->active = true;

    // Uncovered recordBytes allowance.
    admission.state->issueUncoveredTicket = true;
    admission.state->ticketAllowanceOverride = PAGE;
    KJ_REQUIRE(std::get<Refusal>(executeTransaction(db, 3, PAGE, 64, account, admission).status) ==
        Refusal::TERM_INACTIVE);
    admission.state->issueUncoveredTicket = false;
    verifyNoMutationAndReopen(before, 0, 0, 0);

    // Wrong issuer ticket.
    FakePendingAdmission otherLog(PendingLimits{.bytes = 6 * PAGE, .count = 2, .ageMs = 100}, nodeUpload, /*term=*/7);
    admission.state->ticketIssuerOverride = &otherLog;
    KJ_REQUIRE(std::get<Refusal>(executeTransaction(db, 3, PAGE, 64, account, admission).status) ==
        Refusal::TERM_INACTIVE);
    admission.state->ticketIssuerOverride = nullptr;
    verifyNoMutationAndReopen(before, 0, 0, 0);

    // Stale term ticket.
    admission.state->ticketTermOverride = 6;
    KJ_REQUIRE(std::get<Refusal>(executeTransaction(db, 3, PAGE, 64, account, admission).status) ==
        Refusal::TERM_INACTIVE);
    admission.state->ticketTermOverride.reset();
    verifyNoMutationAndReopen(before, 0, 0, 0);
  }

  // 8. Concurrent race between available() and hold(), AND null positive-growth hold refusal.
  {
    RacingGrowthBudget racing({.tenantBytesFree = 4 * PAGE, .objectBytesFree = 4 * PAGE, .recordLimit = RECORD_LIMIT},
        Refusal::QUOTA);
    const uint64_t callsBefore = admission.state->reserveCalls;
    const ProposedCommit grow{.previousBytes = 2 * PAGE, .recordBytes = PAGE + 64, .pageSize = PAGE, .finalPageCount = 3};
    KJ_REQUIRE(std::get<Refusal>(reserveCommit(dbId, grow, racing, admission)) == Refusal::QUOTA);
    KJ_REQUIRE(racing.holdCalls == 1 && racing.lastGrowth == PAGE);
    KJ_REQUIRE(admission.state->reserveCalls == callsBefore);

    // Null positive-growth hold from budget must refuse BEFORE pending admission!
    RacingGrowthBudget nullHold({.tenantBytesFree = 4 * PAGE, .objectBytesFree = 4 * PAGE, .recordLimit = RECORD_LIMIT},
        std::unique_ptr<GrowthHold>{nullptr});
    KJ_REQUIRE(std::get<Refusal>(reserveCommit(dbId, grow, nullHold, admission)) == Refusal::QUOTA);
    KJ_REQUIRE(nullHold.holdCalls == 1);
    KJ_REQUIRE(admission.state->reserveCalls == callsBefore,
        "null positive-growth hold must refuse before calling pending admission");
  }

  // 9. Shrink / reuse never invokes GrowthBudget::hold (even when over quota).
  {
    RacingGrowthBudget racing({.tenantBytesFree = 0, .objectBytesFree = 0, .recordLimit = RECORD_LIMIT},
        Refusal::QUOTA);
    const ProposedCommit shrink{.previousBytes = 4 * PAGE, .recordBytes = PAGE + 64, .pageSize = PAGE, .finalPageCount = 1};
    auto decision = reserveCommit(dbId, shrink, racing, admission);
    KJ_REQUIRE(std::holds_alternative<ReservedCommit>(decision));
    KJ_REQUIRE(racing.holdCalls == 0, "shrink must not debit GrowthBudget::hold");
    auto reserved = std::move(std::get<ReservedCommit>(decision));
    KJ_REQUIRE(reserved.growth != nullptr);
    reserved.growth->commit();
    reserved.pending.reset();
    KJ_REQUIRE(admission.pending().bytes == 0 && admission.pending().count == 0);
  }

  // 10. Post-commit NOT_CONFIRMED and PENDING_AGE: distinguishable from pre-commit refusals.
  {
    const auto before = db.snapshot();
    const auto unconfirmed = executeTransaction(db, /*nextPageCount=*/3, PAGE, 64, account, admission,
        /*sqliteRollsBack=*/false, /*partnerTimesOut=*/true);
    KJ_REQUIRE(std::get<TxnOutcome>(unconfirmed.status) == TxnOutcome::NOT_CONFIRMED);
    KJ_REQUIRE(db.live.commitNumber == before.commitNumber + 1);
    KJ_REQUIRE(db.live.pageCount == 3);
    KJ_REQUIRE(db.live.checksum != before.checksum);
    KJ_REQUIRE(db.live.partnerMessages == before.partnerMessages + 1);
    KJ_REQUIRE(account.databaseBytes(dbId) == 3 * PAGE);
    KJ_REQUIRE(admission.pending().count == 1 && admission.pending().bytes == PAGE + 64);

    admission.state->nowMs += 100;
    const auto afterCommit = db.snapshot();
    const auto ageRefused = executeTransaction(db, /*nextPageCount=*/4, PAGE, 64, account, admission);
    KJ_REQUIRE(std::get<Refusal>(ageRefused.status) == Refusal::PENDING_AGE);
    verifyNoMutationAndReopen(afterCommit, PAGE + 64, 1, PAGE + 64);

    admission.confirmAndUploadAll();
    const auto recovered = executeTransaction(db, /*nextPageCount=*/4, PAGE, 64, account, admission);
    KJ_REQUIRE(std::get<TxnOutcome>(recovered.status) == TxnOutcome::CONFIRMED);
    KJ_REQUIRE(db.live.pageCount == 4 && db.live.commitNumber == before.commitNumber + 2);
    KJ_REQUIRE(account.databaseBytes(dbId) == 4 * PAGE);
    KJ_REQUIRE(admission.pending().count == 0 && admission.pending().bytes == 0);
  }

  // 11. Real rollback proof (NOT accepting a refusal) + immediate retry succeeding in released page.
  {
    // Object has 2 (otherFacet) + 4 (db) = 6/6; lower otherFacet to 1 page so exact 1 page is free.
    account.setDatabaseBytes(otherFacet, PAGE);
    const auto before = db.snapshot();
    const auto rolledBack = executeTransaction(db, /*nextPageCount=*/5, PAGE, 64, account, admission,
        /*sqliteRollsBack=*/true);
    KJ_REQUIRE(std::get<TxnOutcome>(rolledBack.status) == TxnOutcome::ROLLED_BACK,
        "rollback test must prove reservation succeeded and rolled back, not an early refusal");
    verifyNoMutationAndReopen(before, 0, 0, 0);

    // Retry fitting in the exact released 1 page MUST succeed!
    const auto retryOk = executeTransaction(db, /*nextPageCount=*/5, PAGE, 64, account, admission);
    KJ_REQUIRE(std::get<TxnOutcome>(retryOk.status) == TxnOutcome::CONFIRMED,
        "retry into headroom freed by rollback must succeed");
    KJ_REQUIRE(db.live.pageCount == 5 && account.databaseBytes(dbId) == 5 * PAGE);
  }

  // 12. Shrink AND reset strictly OVER BOTH object limit (6) and tenant quota (8),
  //     then release otherFacet and verify growth succeeds!
  {
    // Seed otherFacet with 7 pages (> 6 object limit!) + db has 5 pages + 2 remote pages
    // -> object = 12 > 6, tenant = 14 > 8.
    account.setDatabaseBytes(otherFacet, 7 * PAGE);
    account.setRemoteTenantBytes("tenant-a", 2 * PAGE);
    KJ_REQUIRE(account.objectBytes(dbId.object) == 12 * PAGE);
    KJ_REQUIRE(account.localTenantBytes("tenant-a") == 12 * PAGE);
    KJ_REQUIRE(account.available(dbId).objectBytesFree == 0);
    KJ_REQUIRE(account.available(dbId).tenantBytesFree == 0);

    // Shrink 5 -> 1 strictly over BOTH limits (12 > 6 object, 14 > 8 tenant).
    const auto shrunk = executeTransaction(db, /*nextPageCount=*/1, PAGE, 64, account, admission);
    KJ_REQUIRE(std::get<TxnOutcome>(shrunk.status) == TxnOutcome::CONFIRMED);
    KJ_REQUIRE(db.live.pageCount == 1 && account.databaseBytes(dbId) == PAGE);

    // Still strictly OVER BOTH limits before reset: object = 8 > 6, tenant = 10 > 8!
    KJ_REQUIRE(account.objectBytes(dbId.object) == 8 * PAGE);
    KJ_REQUIRE(account.localTenantBytes("tenant-a") + 2 * PAGE == 10 * PAGE);
    KJ_REQUIRE(account.available(dbId).objectBytesFree == 0);
    KJ_REQUIRE(account.available(dbId).tenantBytesFree == 0);

    // Reset 1 -> 0 strictly over BOTH limits!
    const auto reset = executeTransaction(db, /*nextPageCount=*/0, 256, 64, account, admission);
    KJ_REQUIRE(std::get<TxnOutcome>(reset.status) == TxnOutcome::CONFIRMED);
    KJ_REQUIRE(db.live.pageCount == 0 && account.databaseBytes(dbId) == 0);

    // Still strictly OVER BOTH limits after reset (otherFacet=7 > 6, 7+2 remote = 9 > 8):
    // +1 page growth MUST still be refused!
    const auto stillOver = executeTransaction(db, /*nextPageCount=*/1, PAGE, 64, account, admission);
    KJ_REQUIRE(std::get<Refusal>(stillOver.status) == Refusal::OBJECT_SIZE);

    // Release otherFacet and remote estimate -> growth now succeeds!
    account.removeDatabase(otherFacet);
    account.setRemoteTenantBytes("tenant-a", 0);
    const auto grewAgain = executeTransaction(db, /*nextPageCount=*/1, PAGE, 64, account, admission);
    KJ_REQUIRE(std::get<TxnOutcome>(grewAgain.status) == TxnOutcome::CONFIRMED);
    KJ_REQUIRE(db.live.pageCount == 1 && account.databaseBytes(dbId) == PAGE);
  }
}

void testExhaustiveInterleavingsDFS() {
  constexpr uint32_t PAGE = 4096;
  constexpr uint64_t RECORD = PAGE + 128;
  const Database f0 = makeDb("ns-x", "obj-a", 0);
  const Database f1 = makeDb("ns-x", "obj-a", 1);
  const Database objB = makeDb("ns-x", "obj-b", 0);

  struct Regime {
    uint64_t objectLimit;
    uint64_t tenantQuota;
    uint64_t pendingBytes;
    uint64_t pendingCount;
    uint64_t nodeUploadLimit;
  };
  const std::array<Regime, 3> regimes = {{
    // Tight object limit (2 pages for obj-a), generous tenant quota (6 pages): F0 & F1 compete, B fits.
    {2 * PAGE, 6 * PAGE, 10 * RECORD, 10, 10 * RECORD},
    // Tight tenant quota (2 pages across obj-a and obj-b), generous object limit (6 pages): F0, F1, B compete.
    {6 * PAGE, 2 * PAGE, 10 * RECORD, 10, 10 * RECORD},
    // Tight pending/node upload headroom (2 records total across streams).
    {6 * PAGE, 6 * PAGE, 2 * RECORD, 2, 2 * RECORD},
  }};

  // 5 independent two-step operations:
  //   0: F0 grow +1 page (commits when ended)
  //   1: F1 grow +1 page (commits when ended)
  //   2: ObjB grow +1 page (commits when ended)
  //   3: F0 grow +1 page (rolls back when ended, releasing headroom)
  //   4: F1 grow +1 page (cancelled: drops pre-commit when cancelPreCommit==true,
  //                       or completes post-commit when cancelPreCommit==false)
  // Enumerate EVERY legal interleaving of independent reserve and end events!
  // Action encoding: +1..+5 = reserve op (a-1), -1..-5 = end op (-a-1).
  // Witness 1 (original review item 6):
  // Reserve F0 (+1), Reserve F1 (+2), Commit F1 (-2), Reserve B (+3), Commit B (-3), Commit F0 (-1).
  const std::vector<int> witnessPrefix = {1, 2, -2, 3, -3, -1};
  // Witness 2 (2-page tenant-limit regime):
  // Reserve Rollback (+4), Reserve F1 (+2), Refuse B (+3), Rollback (-4),
  // Retry B (+3), Commit B (-3), Commit F1 (-2)!
  const std::vector<int> retryWitnessBPrefix = {4, 2, 3, -4, 3, -3, -2};
  // Witness 3 (Item 6, 2-page tenant-limit regime with committing actor 4):
  // Reserve Rollback (+4), Reserve B (+3), Refuse Actor 4 (+5), Rollback (-4),
  // Retry Actor 4 (+5), Commit Actor 4 (-5) (then post-commit cancel leaves page durable)!
  const std::vector<int> retryWitnessActor4Prefix = {4, 3, 5, -4, 5, -5};
  bool sawWitnessOrder = false;
  bool sawTenantRetryWitnessB = false;
  bool sawTenantRetryWitnessActor4 = false;
  uint64_t totalSchedules = 0;

  for (size_t regimeIdx = 0; regimeIdx < regimes.size(); ++regimeIdx) {
    const auto& regime = regimes[regimeIdx];
    const bool isTenantLimitRegime = (regimeIdx == 1);
    for (const bool cancelPreCommit : {true, false}) {
      // Enumerate all legal interleavings of 5 actors where initial reserve,
      // independent retry after refusal for EVERY committing actor (including
      // actor 4 when !cancelPreCommit!) once model headroom frees, and
      // completion are all first-class DFS events!
      enum class OpState : uint8_t { INIT, HELD, REFUSED, RETRIED_HELD, DONE };

      struct DfsRunner {
        const Regime& regime;
        bool isTenantLimitRegime;
        bool cancelPreCommit;
        const Database& f0;
        const Database& f1;
        const Database& objB;
        const std::vector<int>& witnessPrefix;
        const std::vector<int>& retryWitnessBPrefix;
        const std::vector<int>& retryWitnessActor4Prefix;
        bool& sawWitnessOrder;
        bool& sawTenantRetryWitnessB;
        bool& sawTenantRetryWitnessActor4;
        uint64_t& totalSchedules;
        std::vector<int> trace;

        static int streamOf(int op) {
          if (op == 0 || op == 3) return 0;  // F0
          if (op == 1 || op == 4) return 1;  // F1
          return 2;                          // B
        }

        bool actorCommits(int op) const {
          return (op <= 2) || (op == 4 && !cancelPreCommit);
        }

        // Exact model-derived headroom predicate for actor `op` in `states`.
        bool canFitNext(const std::array<OpState, 5>& states, int op) const {
          uint64_t objAUsed = 0, objBUsed = 0, tenantUsed = 0, nodeUsed = 0;
          std::array<uint64_t, 3> streamBytes = {0, 0, 0};
          std::array<uint64_t, 3> streamCount = {0, 0, 0};
          for (int i = 0; i < 5; ++i) {
            const bool commits = actorCommits(i);
            const bool holdsResources =
                (states[i] == OpState::HELD) || (states[i] == OpState::RETRIED_HELD) ||
                (states[i] == OpState::DONE && commits);
            if (!holdsResources) continue;
            if (i == 2) objBUsed += PAGE;
            else objAUsed += PAGE;
            tenantUsed += PAGE;
            nodeUsed += RECORD;
            const int s = streamOf(i);
            streamBytes[s] += RECORD;
            streamCount[s] += 1;
          }
          const bool isObjB = (op == 2);
          const int s = streamOf(op);
          if ((isObjB ? objBUsed : objAUsed) + PAGE > regime.objectLimit) return false;
          if (tenantUsed + PAGE > regime.tenantQuota) return false;
          if (nodeUsed + RECORD > regime.nodeUploadLimit) return false;
          if (streamBytes[s] + RECORD > regime.pendingBytes) return false;
          if (streamCount[s] + 1 > regime.pendingCount) return false;
          return true;
        }

        void runAndBranch(std::array<OpState, 5> states) {
          bool anyAction = false;
          for (int op = 0; op < 5; ++op) {
            if (states[op] == OpState::INIT) {
              anyAction = true;
              const bool willFit = canFitNext(states, op);
              auto nextStates = states;
              nextStates[op] = willFit ? OpState::HELD : OpState::REFUSED;
              trace.push_back(op + 1);
              runAndBranch(nextStates);
              trace.pop_back();
            } else if (states[op] == OpState::REFUSED && actorCommits(op) && canFitNext(states, op)) {
              // Independent retry event for EVERY refused committing actor (0, 1, 2, and
              // actor 4 when !cancelPreCommit) once model headroom frees!
              anyAction = true;
              auto nextStates = states;
              nextStates[op] = OpState::RETRIED_HELD;
              trace.push_back(op + 1);
              runAndBranch(nextStates);
              trace.pop_back();
            } else if (states[op] == OpState::HELD || states[op] == OpState::RETRIED_HELD) {
              anyAction = true;
              auto nextStates = states;
              nextStates[op] = OpState::DONE;
              trace.push_back(-(op + 1));
              runAndBranch(nextStates);
              trace.pop_back();
            }
          }

          if (!anyAction) {
            ++totalSchedules;
            if (trace.size() >= witnessPrefix.size() &&
                std::equal(witnessPrefix.begin(), witnessPrefix.end(), trace.begin())) {
              sawWitnessOrder = true;
            }
            if (isTenantLimitRegime && trace.size() >= retryWitnessBPrefix.size() &&
                std::equal(retryWitnessBPrefix.begin(), retryWitnessBPrefix.end(), trace.begin())) {
              sawTenantRetryWitnessB = true;
            }
            if (isTenantLimitRegime && !cancelPreCommit &&
                trace.size() >= retryWitnessActor4Prefix.size() &&
                std::equal(retryWitnessActor4Prefix.begin(), retryWitnessActor4Prefix.end(), trace.begin())) {
              sawTenantRetryWitnessActor4 = true;
            }
            verifyTrace(states);
          }
        }

        void verifyTrace(const std::array<OpState, 5>& expectedTerminal) const {
          GrowthAccount account({.objectBytes = regime.objectLimit, .recordLimit = 64 * 1024});
          account.bindNamespace("ns-x", "tenant-x");
          account.setTenantQuota("tenant-x", regime.tenantQuota);

          FakeNodeUpload nodeUpload(regime.nodeUploadLimit);
          FakePendingAdmission admF0(PendingLimits{regime.pendingBytes, regime.pendingCount, 5000}, nodeUpload);
          FakePendingAdmission admF1(PendingLimits{regime.pendingBytes, regime.pendingCount, 5000}, nodeUpload);
          FakePendingAdmission admB(PendingLimits{regime.pendingBytes, regime.pendingCount, 5000}, nodeUpload);

          FakeDurableDb dbF0 = FakeDurableDb::create(f0, PAGE, 0);
          FakeDurableDb dbF1 = FakeDurableDb::create(f1, PAGE, 0);
          FakeDurableDb dbB = FakeDurableDb::create(objB, PAGE, 0);

          auto dbStateOf = [&](int op) -> FakeDurableDb& {
            if (op == 0 || op == 3) return dbF0;
            if (op == 1 || op == 4) return dbF1;
            return dbB;
          };
          auto admOf = [&](int op) -> FakePendingAdmission& {
            if (op == 0 || op == 3) return admF0;
            if (op == 1 || op == 4) return admF1;
            return admB;
          };

          std::array<OpState, 5> modelState = {OpState::INIT, OpState::INIT, OpState::INIT, OpState::INIT, OpState::INIT};
          std::array<std::optional<ReservedCommit>, 5> held;
          uint64_t expectedCommittedPages = 0;

          auto checkBounds = [&]() {
            KJ_REQUIRE(account.objectBytes(f0.object) + account.reservedObjectBytes(f0.object) <= regime.objectLimit);
            KJ_REQUIRE(account.objectBytes(objB.object) + account.reservedObjectBytes(objB.object) <= regime.objectLimit);
            KJ_REQUIRE(account.localTenantBytes("tenant-x") + account.reservedTenantBytes("tenant-x") <= regime.tenantQuota);
            KJ_REQUIRE(nodeUpload.usedBytes <= regime.nodeUploadLimit);
          };

          for (int action : trace) {
            if (action > 0) {
              const int op = action - 1;
              const bool expectFit = canFitNext(modelState, op);
              auto& db = dbStateOf(op);
              const auto before = db.snapshot();
              const uint64_t prev = db.bytes();
              const uint32_t nextPages = db.live.pageCount + 1;
              const ProposedCommit proposed{
                .previousBytes = prev,
                .recordBytes = RECORD,
                .pageSize = PAGE,
                .finalPageCount = nextPages,
              };
              auto decision = reserveCommit(db.id, proposed, account, admOf(op));
              if (expectFit) {
                KJ_REQUIRE(std::holds_alternative<ReservedCommit>(decision),
                    "model-derived headroom required admission/retry to succeed");
                held[op] = std::move(std::get<ReservedCommit>(decision));
                modelState[op] = (modelState[op] == OpState::REFUSED) ? OpState::RETRIED_HELD : OpState::HELD;
              } else {
                KJ_REQUIRE(std::holds_alternative<Refusal>(decision),
                    "model-derived headroom required refusal");
                modelState[op] = OpState::REFUSED;
                KJ_REQUIRE(db.snapshot() == before);
                db = db.reopen();
                KJ_REQUIRE(db.snapshot() == before);
              }
            } else {
              const int op = -action - 1;
              KJ_REQUIRE(held[op].has_value());
              const bool shouldCommit = (op <= 2) || (op == 4 && !cancelPreCommit);
              if (shouldCommit) {
                auto& db = dbStateOf(op);
                db.live.pageCount += 1;
                db.live.commitNumber += 1;
                db.live.checksum ^= db.live.commitNumber * 0x9e3779b97f4a7c15ull;
                db.live.committedFrames += 2;
                db.live.partnerMessages += 1;
                *db.persisted = db.live;
                held[op]->growth->commit();
                admOf(op).commitTicket(std::move(held[op]->pending), RECORD);
                held[op].reset();
                ++expectedCommittedPages;
              } else {
                held[op].reset();
              }
              modelState[op] = OpState::DONE;
            }
            checkBounds();
          }

          KJ_REQUIRE(modelState == expectedTerminal);

          admF0.confirmAndUploadAll();
          admF1.confirmAndUploadAll();
          admB.confirmAndUploadAll();

          KJ_REQUIRE(account.reservedObjectBytes(f0.object) == 0);
          KJ_REQUIRE(account.reservedObjectBytes(objB.object) == 0);
          KJ_REQUIRE(account.reservedTenantBytes("tenant-x") == 0);
          KJ_REQUIRE(account.localTenantBytes("tenant-x") == expectedCommittedPages * PAGE);
          KJ_REQUIRE(dbF0.live.pageCount + dbF1.live.pageCount + dbB.live.pageCount == expectedCommittedPages);
          KJ_REQUIRE(admF0.pending().bytes == 0 && admF0.pending().count == 0);
          KJ_REQUIRE(admF1.pending().bytes == 0 && admF1.pending().count == 0);
          KJ_REQUIRE(admB.pending().bytes == 0 && admB.pending().count == 0);
          KJ_REQUIRE(nodeUpload.usedBytes == 0);
        }
      };

      DfsRunner runner{regime, isTenantLimitRegime, cancelPreCommit, f0, f1, objB,
          witnessPrefix, retryWitnessBPrefix, retryWitnessActor4Prefix,
          sawWitnessOrder, sawTenantRetryWitnessB, sawTenantRetryWitnessActor4,
          totalSchedules, {}};
      runner.runAndBranch({OpState::INIT, OpState::INIT, OpState::INIT, OpState::INIT, OpState::INIT});
    }
  }

  KJ_REQUIRE(sawWitnessOrder, "exhaustive DFS must visit Reserve F0, Reserve F1, Commit F1, Reserve B, Commit B, Commit F0");
  KJ_REQUIRE(sawTenantRetryWitnessB,
      "tenant-limit regime DFS must visit Reserve Rollback, Reserve F1, Refuse B, Rollback, Retry B, Commit B, Commit F1");
  KJ_REQUIRE(sawTenantRetryWitnessActor4,
      "tenant-limit regime DFS must visit Reserve Rollback, Reserve B, Refuse Actor 4, Rollback, Retry Actor 4, Commit Actor 4");
  KJ_REQUIRE(totalSchedules > 10000, "exhaustive DFS must explore full legal schedule space", totalSchedules);
}

void testLateCancelledDestructorAcrossLogReplacement() {
  constexpr uint32_t PAGE = 4096;
  const Database db = makeDb("ns-late", "obj-late", 0);

  // 1. Keep shared FakeNodeUpload alive across log replacement: dropping a stale ticket from
  //    the torn-down old log must be safe AND must never release the replacement log's charge!
  {
    FakeNodeUpload sharedNodeUpload(64 * 1024);
    GrowthAccount account({.objectBytes = 4 * PAGE, .recordLimit = 64 * 1024});
    account.bindNamespace("ns-late", "tenant-late");
    account.setTenantQuota("tenant-late", 4 * PAGE);

    const ProposedCommit proposed{.previousBytes = 0, .recordBytes = PAGE + 64, .pageSize = PAGE, .finalPageCount = 1};
    std::optional<ReservedCommit> staleFromOldLog;
    {
      FakePendingAdmission oldLog(defaultPendingLimits(5000), sharedNodeUpload, /*term=*/1);
      auto decision = reserveCommit(db, proposed, account, oldLog);
      KJ_REQUIRE(std::holds_alternative<ReservedCommit>(decision));
      staleFromOldLog = std::move(std::get<ReservedCommit>(decision));
      KJ_REQUIRE(sharedNodeUpload.usedBytes == PAGE + 64);
    }
    // oldLog was torn down (releasing its own charge); sharedNodeUpload stays alive!
    KJ_REQUIRE(sharedNodeUpload.usedBytes == 0);

    // Replacement log reserves on the SAME sharedNodeUpload.
    FakePendingAdmission newLog(defaultPendingLimits(5000), sharedNodeUpload, /*term=*/2);
    auto newDec = reserveCommit(db, proposed, account, newLog);
    KJ_REQUIRE(std::holds_alternative<ReservedCommit>(newDec));
    auto newReserved = std::move(std::get<ReservedCommit>(newDec));
    KJ_REQUIRE(sharedNodeUpload.usedBytes == PAGE + 64);

    // Drop the stale ticket from oldLog now: must NOT touch newLog's charge in sharedNodeUpload!
    staleFromOldLog->pending.reset();
    KJ_REQUIRE(sharedNodeUpload.usedBytes == PAGE + 64,
        "late destructor of old ticket must never release replacement log's upload charge");
    KJ_REQUIRE(newLog.pending().bytes == PAGE + 64 && newLog.pending().count == 1);

    // Drop old growth hold, then finish newReserved cleanly.
    staleFromOldLog.reset();
    newReserved.growth->commit();
    newLog.commitTicket(std::move(newReserved.pending), proposed.recordBytes);
    newLog.confirmAndUploadAll();
    KJ_REQUIRE(sharedNodeUpload.usedBytes == 0);
    KJ_REQUIRE(account.databaseBytes(db) == PAGE);
  }

  // 2. Consumed records survive owner-log teardown until exact upload coverage keyed by
  //    (database, term, commitNumber) settles each handed-off commit once (owner-log.h:115-117,
  //    durable-data §§2, 9.1, Item 16):
  //    - Hand off commit 1 (& 2) of dbA AND commit 1 of dbB in the SAME term 1; uploading
  //      either settles ONLY that database's charge.
  //    - Replacement log for dbA in term 2 continues commit numbering at 3 (never restarts at 1).
  //    - Replaying old term-1 coverage (including commit numbers >= term 2's) AFTER handing off
  //      replacement term-2 records never settles term-2 charges!
  {
    constexpr uint64_t REC = PAGE + 64;
    FakeNodeUpload sharedNodeUpload(3 * REC);  // Capacity for THREE unuploaded records.
    GrowthAccount account({.objectBytes = 10 * PAGE, .recordLimit = 64 * 1024});
    account.bindNamespace("ns-late", "tenant-late");
    account.setTenantQuota("tenant-late", 20 * PAGE);
    const Database dbA = db;
    const Database dbB = makeDb("ns-late", "obj-late-sibling", 1);
    const ProposedCommit p1{.previousBytes = 0, .recordBytes = REC, .pageSize = PAGE, .finalPageCount = 1};
    const ProposedCommit p2{.previousBytes = PAGE, .recordBytes = REC, .pageSize = PAGE, .finalPageCount = 2};

    uint64_t cA1 = 0, cA2 = 0, cB1 = 0;
    {
      FakePendingAdmission oldLogA(defaultPendingLimits(5000), sharedNodeUpload, /*term=*/1, dbA, 1);
      FakePendingAdmission oldLogB(defaultPendingLimits(5000), sharedNodeUpload, /*term=*/1, dbB, 1);

      auto dA1 = reserveCommit(dbA, p1, account, oldLogA);
      KJ_REQUIRE(std::holds_alternative<ReservedCommit>(dA1));
      auto rA1 = std::move(std::get<ReservedCommit>(dA1));
      rA1.growth->commit();
      cA1 = oldLogA.commitTicket(std::move(rA1.pending), REC);

      auto dA2 = reserveCommit(dbA, p2, account, oldLogA);
      KJ_REQUIRE(std::holds_alternative<ReservedCommit>(dA2));
      auto rA2 = std::move(std::get<ReservedCommit>(dA2));
      rA2.growth->commit();
      cA2 = oldLogA.commitTicket(std::move(rA2.pending), REC);

      auto dB1 = reserveCommit(dbB, p1, account, oldLogB);
      KJ_REQUIRE(std::holds_alternative<ReservedCommit>(dB1));
      auto rB1 = std::move(std::get<ReservedCommit>(dB1));
      rB1.growth->commit();
      cB1 = oldLogB.commitTicket(std::move(rB1.pending), REC);
      // Uploads delayed -> BOTH logs are destroyed WITHOUT confirmAndUploadAll()!
    }
    KJ_REQUIRE(cA1 == 1 && cA2 == 2 && cB1 == 1);
    KJ_REQUIRE(sharedNodeUpload.usedBytes == 3 * REC,
        "tearing down logs must not release consumed unuploaded records");

    // Coverage below cA1 settles nothing.
    sharedNodeUpload.settleUploadedThrough(dbA, /*term=*/1, 0);
    KJ_REQUIRE(sharedNodeUpload.usedBytes == 3 * REC);

    // Uploading dbA commit 1 in term 1 settles ONLY dbA commit 1 (dbB commit 1 & dbA commit 2 stay!).
    sharedNodeUpload.settleUploadedThrough(dbA, /*term=*/1, cA1);
    sharedNodeUpload.settleUploadedThrough(dbA, /*term=*/1, cA1);  // Idempotent!
    KJ_REQUIRE(sharedNodeUpload.usedBytes == 2 * REC,
        "settling dbA commit 1 must NOT clear dbB commit 1 in the same term");

    // Uploading dbB commit 1 settles ONLY dbB commit 1 (dbA commit 2 stays!).
    sharedNodeUpload.settleUploadedThrough(dbB, /*term=*/1, cB1);
    sharedNodeUpload.settleUploadedThrough(dbB, /*term=*/1, cB1);  // Idempotent!
    KJ_REQUIRE(sharedNodeUpload.usedBytes == REC);

    // Replacement log for dbA in term 2 MUST continue commit numbering at 3 (durable-data §§2, 9.1).
    const ProposedCommit p3{.previousBytes = 2 * PAGE, .recordBytes = REC, .pageSize = PAGE, .finalPageCount = 3};
    const ProposedCommit p4{.previousBytes = 3 * PAGE, .recordBytes = REC, .pageSize = PAGE, .finalPageCount = 4};
    const ProposedCommit p5{.previousBytes = 4 * PAGE, .recordBytes = REC, .pageSize = PAGE, .finalPageCount = 5};
    uint64_t cA3 = 0, cA4 = 0;
    {
      FakePendingAdmission replacementLogA(defaultPendingLimits(5000), sharedNodeUpload,
          /*term=*/2, dbA, /*startingCommitNumber=*/cA2 + 1);
      auto d3 = reserveCommit(dbA, p3, account, replacementLogA);
      KJ_REQUIRE(std::holds_alternative<ReservedCommit>(d3));
      auto r3 = std::move(std::get<ReservedCommit>(d3));
      r3.growth->commit();
      cA3 = replacementLogA.commitTicket(std::move(r3.pending), REC);

      auto d4 = reserveCommit(dbA, p4, account, replacementLogA);
      KJ_REQUIRE(std::holds_alternative<ReservedCommit>(d4));
      auto r4 = std::move(std::get<ReservedCommit>(d4));
      r4.growth->commit();
      cA4 = replacementLogA.commitTicket(std::move(r4.pending), REC);

      // Node upload cap (3 * REC) is now full: (dbA,t1,2), (dbA,t2,3), (dbA,t2,4).
      KJ_REQUIRE(std::get<Refusal>(reserveCommit(dbA, p5, account, replacementLogA)) ==
          Refusal::NODE_UNUPLOADED_BYTES);
      // Tear down replacementLogA so term-2 commits 3 and 4 are handed off alongside term-1 commit 2!
    }
    KJ_REQUIRE(cA3 == 3 && cA4 == 4, "replacement term must continue database commit sequence");
    KJ_REQUIRE(sharedNodeUpload.usedBytes == 3 * REC);

    // Replay old term-1 coverage AFTER handing off term-2 records:
    // settles ONLY (dbA, term 1, 2) once; NEVER touches term-2 commits 3 or 4 even if commit >= 4!
    sharedNodeUpload.settleUploadedThrough(dbA, /*term=*/1, cA2);
    sharedNodeUpload.settleUploadedThrough(dbA, /*term=*/1, cA2);  // Duplicate replay!
    sharedNodeUpload.settleUploadedThrough(dbA, /*term=*/1, 100);  // Old term with higher commit!
    KJ_REQUIRE(sharedNodeUpload.usedBytes == 2 * REC,
        "replaying old term coverage must never settle replacement term's handed-off commits");

    // Wrong database in term 2 settles nothing!
    sharedNodeUpload.settleUploadedThrough(dbB, /*term=*/2, 100);
    KJ_REQUIRE(sharedNodeUpload.usedBytes == 2 * REC);

    // Settle term 2 commit 3, replay old term 1 again (no effect), then settle term 2 commit 4!
    sharedNodeUpload.settleUploadedThrough(dbA, /*term=*/2, cA3);
    sharedNodeUpload.settleUploadedThrough(dbA, /*term=*/1, cA4);
    KJ_REQUIRE(sharedNodeUpload.usedBytes == REC);
    sharedNodeUpload.settleUploadedThrough(dbA, /*term=*/2, cA4);
    sharedNodeUpload.settleUploadedThrough(dbA, /*term=*/2, cA4);  // Idempotent!
    KJ_REQUIRE(sharedNodeUpload.usedBytes == 0);
  }

  // 3. Late decision for a cancelled request while owner stays alive: dropping immediately
  //    releases both growth and pending reservations for the next caller.
  {
    GrowthAccount account({.objectBytes = PAGE, .recordLimit = 64 * 1024});
    account.bindNamespace("ns-late", "tenant-late");
    account.setTenantQuota("tenant-late", PAGE);
    FakeNodeUpload nodeUpload(PAGE + 64);
    FakePendingAdmission admission(PendingLimits{PAGE + 64, 1, 5000}, nodeUpload);
    const ProposedCommit proposed{.previousBytes = 0, .recordBytes = PAGE + 64, .pageSize = PAGE, .finalPageCount = 1};
    {
      auto lateDecision = reserveCommit(db, proposed, account, admission);
      KJ_REQUIRE(std::holds_alternative<ReservedCommit>(lateDecision));
    }
    KJ_REQUIRE(account.reservedObjectBytes(db.object) == 0);
    KJ_REQUIRE(account.reservedTenantBytes("tenant-late") == 0);
    KJ_REQUIRE(admission.pending().count == 0 && admission.pending().bytes == 0);
    KJ_REQUIRE(nodeUpload.usedBytes == 0);

    auto nextDecision = reserveCommit(db, proposed, account, admission);
    KJ_REQUIRE(std::holds_alternative<ReservedCommit>(nextDecision));
    auto reserved = std::move(std::get<ReservedCommit>(nextDecision));
    reserved.growth->commit();
    admission.commitTicket(std::move(reserved.pending), proposed.recordBytes);
    admission.confirmAndUploadAll();
    KJ_REQUIRE(account.databaseBytes(db) == PAGE);
  }
}

}  // namespace
}  // namespace coworkerd::data

int main() {
  coworkerd::data::testDefaultPendingLimits();
  coworkerd::data::testBeforeCommitAndEncodedSmallLogBounds();
  coworkerd::data::testShrinkPublishesReductionAndRollbackRetainsCharge();
  coworkerd::data::testLateNamespaceBindingAndO1BindIsolation();
  coworkerd::data::testAllocationFailureSafety();
  coworkerd::data::testGrowthAccountLocalVsEstimatedEvictionAndLimits();
  coworkerd::data::testAllRefusalsReopenRollbackAndPostCommitDistinction();
  coworkerd::data::testExhaustiveInterleavingsDFS();
  coworkerd::data::testLateCancelledDestructorAcrossLogReplacement();
  return 0;
}
