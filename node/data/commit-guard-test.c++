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

void* checkedAlloc(std::size_t size, std::size_t alignment = 0) {
  if (gFailAllocCountdown > 0) {
    if (--gFailAllocCountdown == 0) {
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

  uint64_t limitBytes;
  uint64_t usedBytes = 0;
};

class FakePendingAdmission final: public PendingAdmission {
public:
  struct State {
    State(PendingLimits limits, FakeNodeUpload& nodeUpload, uint64_t term)
        : limits(limits), nodeUpload(nodeUpload), term(term) {}

    ~State() {
      // Tear down: release any still-outstanding unconsumed reservations from the
      // shared node upload budget so a late ticket destroyed after log replacement
      // never releases another log's charge.
      if (pendingBytes > 0) {
        nodeUpload.release(pendingBytes);
        pendingBytes = 0;
        pendingCount = 0;
      }
    }

    PendingLimits limits;
    FakeNodeUpload& nodeUpload;
    uint64_t term;
    bool active = true;
    uint64_t nowMs = 0;
    uint64_t reserveCalls = 0;
    uint64_t pendingBytes = 0;
    uint64_t pendingCount = 0;
    std::vector<uint64_t> committedStartMs;
    std::vector<uint64_t> committedBytes;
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
      locked->pendingBytes -= reservedBytes;
      locked->pendingCount -= 1;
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

  FakePendingAdmission(PendingLimits limits, FakeNodeUpload& nodeUpload, uint64_t term = 1)
      : state(std::make_shared<State>(limits, nodeUpload, term)) {}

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
    ticket->activate();
    return Ticket(std::move(ticket));
  }

  void commitTicket(Ticket ticket, uint64_t recordBytes) {
    auto* raw = dynamic_cast<FakeTicket*>(ticket.get());
    KJ_REQUIRE(raw != nullptr, "unexpected ticket implementation");
    const uint64_t charged = raw->consume(*this, recordBytes);
    state->committedStartMs.push_back(state->nowMs);
    state->committedBytes.push_back(charged);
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
    account.bindNamespace("ns-bound", "tenant-t");
    auto held1 = reserveCommit(db1, grow1, account, adm1);
    KJ_REQUIRE(std::holds_alternative<ReservedCommit>(held1));
    KJ_REQUIRE(std::get<Refusal>(reserveCommit(db2, grow1, account, adm2)) == Refusal::QUOTA,
        "second object of same tenant must see outstanding hold");

    // Rebinding ns-unbound to tenant-u transfers its active reservation to tenant-u in O(1),
    // freeing tenant-t's 1 page and charging tenant-u immediately!
    account.setTenantQuota("tenant-u", PAGE);
    account.bindNamespace("ns-unbound", "tenant-u");
    KJ_REQUIRE(account.reservedTenantBytes("tenant-t") == 0);
    KJ_REQUIRE(account.reservedTenantBytes("tenant-u") == PAGE);
    auto held2 = reserveCommit(db2, grow1, account, adm2);
    KJ_REQUIRE(std::holds_alternative<ReservedCommit>(held2));
    // Dropping held1 releases from tenant-u (NOT tenant-t)!
    held1 = Refusal::QUOTA;
    KJ_REQUIRE(account.reservedTenantBytes("tenant-u") == 0);
    KJ_REQUIRE(account.reservedTenantBytes("tenant-t") == PAGE);
    held2 = Refusal::QUOTA;
    KJ_REQUIRE(account.reservedTenantBytes("tenant-t") == 0);

    // Committed bytes set before binding are accounted immediately once bound.
    const Database preExisting = makeDb("ns-pre", "obj-pre", 0);
    account.setDatabaseBytes(preExisting, PAGE);
    account.bindNamespace("ns-pre", "tenant-t");
    KJ_REQUIRE(account.localTenantBytes("tenant-t") == PAGE);
    KJ_REQUIRE(account.available(db2).tenantBytesFree == 0);
  }

  // 2. O(1) bindNamespace isolation: populate tenant A with 20,000 resident databases,
  //    bind 500 fresh empty namespaces for tenant B while a concurrent thread admits
  //    tenant B writes, proving O(1) lookup with zero unrelated database scan.
  {
    GrowthAccount account({.objectBytes = 100 * PAGE, .recordLimit = 64 * 1024});
    account.bindNamespace("ns-a", "tenant-a");
    for (uint32_t i = 0; i < 20000; ++i) {
      account.setDatabaseBytes(makeDb("ns-a", "obj-" + std::to_string(i), 0), PAGE);
    }
    KJ_REQUIRE(account.localTenantBytes("tenant-a") == 20000ull * PAGE);
    KJ_REQUIRE(account.stats().residentDatabases == 20000);
    const uint64_t touchesBeforeBind = account.stats().databaseTableTouches;
    KJ_REQUIRE(touchesBeforeBind >= 20000);

    // Binding 500 empty namespaces must perform ZERO touches on the database table.
    for (uint32_t j = 0; j < 500; ++j) {
      account.bindNamespace("ns-b-empty-" + std::to_string(j), "tenant-b");
    }
    KJ_REQUIRE(account.stats().databaseTableTouches == touchesBeforeBind,
        "binding empty namespaces must visit zero unrelated databases");

    account.bindNamespace("ns-b-live", "tenant-b");
    account.setTenantQuota("tenant-b", 1000 * PAGE);
    FakeNodeUpload nodeUpload(64 * 1024);
    FakePendingAdmission admB(defaultPendingLimits(5000), nodeUpload);
    const Database dbB = makeDb("ns-b-live", "obj-b", 0);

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
    KJ_REQUIRE(account.stats().residentDatabases == 20000);
    KJ_REQUIRE(account.reservedTenantBytes("tenant-b") == 0);
  }
}

void testAllocationFailureSafety() {
#if !defined(__SANITIZE_ADDRESS__) && !defined(__SANITIZE_THREAD__)
  constexpr uint32_t PAGE = 4096;
  const Database db = makeDb("ns-oom", "obj-oom", 0);

  // 1. Fail every allocation step inside reserveCommit for positive growth with exact 1 page left.
  uint64_t injectedFailures = 0;
  for (uint64_t failAt = 1; failAt <= 64; ++failAt) {
    GrowthAccount account({.objectBytes = PAGE, .recordLimit = 64 * 1024});
    account.bindNamespace("ns-oom", "tenant-oom");
    account.setTenantQuota("tenant-oom", PAGE);
    FakeNodeUpload nodeUpload(PAGE + 64);
    FakePendingAdmission admission(PendingLimits{PAGE + 64, 1, 5000}, nodeUpload);
    const ProposedCommit grow{.previousBytes = 0, .recordBytes = PAGE + 64, .pageSize = PAGE, .finalPageCount = 1};

    bool threwBadAlloc = false;
    gFailAllocCountdown = failAt;
    try {
      auto res = reserveCommit(db, grow, account, admission);
      gFailAllocCountdown = 0;
      KJ_REQUIRE(std::holds_alternative<ReservedCommit>(res));
    } catch (const std::bad_alloc&) {
      gFailAllocCountdown = 0;
      threwBadAlloc = true;
      ++injectedFailures;
    }

    // Whether thrown or dropped after success, ZERO quota or pending headroom may leak!
    KJ_REQUIRE(account.reservedObjectBytes(db.object) == 0, failAt);
    KJ_REQUIRE(account.reservedTenantBytes("tenant-oom") == 0, failAt);
    KJ_REQUIRE(admission.pending().bytes == 0 && admission.pending().count == 0, failAt);
    KJ_REQUIRE(nodeUpload.usedBytes == 0, failAt);

    // Retry immediately without fault injection: MUST succeed with the exact 1 page left!
    auto retry = reserveCommit(db, grow, account, admission);
    KJ_REQUIRE(std::holds_alternative<ReservedCommit>(retry),
        "retry after allocation failure must succeed with zero leaked quota", failAt);
    if (!threwBadAlloc) break;
  }
  KJ_REQUIRE(injectedFailures >= 4, "must exercise Hold, map node, and ticket allocations", injectedFailures);

  // 2. Fail every allocation step inside reserveCommit for shrink (holdFinalBytes) and reuse.
  for (const bool isShrink : {true, false}) {
    uint64_t shrinkFailures = 0;
    for (uint64_t failAt = 1; failAt <= 32; ++failAt) {
      GrowthAccount account({.objectBytes = 2 * PAGE, .recordLimit = 64 * 1024});
      account.bindNamespace("ns-oom", "tenant-oom");
      account.setTenantQuota("tenant-oom", 2 * PAGE);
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
      gFailAllocCountdown = failAt;
      try {
        auto res = reserveCommit(db, prop, account, admission);
        gFailAllocCountdown = 0;
        KJ_REQUIRE(std::holds_alternative<ReservedCommit>(res));
      } catch (const std::bad_alloc&) {
        gFailAllocCountdown = 0;
        threw = true;
        ++shrinkFailures;
      }
      KJ_REQUIRE(account.databaseBytes(db) == 2 * PAGE);
      KJ_REQUIRE(admission.pending().count == 0 && nodeUpload.usedBytes == 0);
      if (!threw) break;
    }
    KJ_REQUIRE(shrinkFailures >= 2);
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
      staleShrink = account.holdFinalBytes(objAFacet0, 0);
    }
    staleCommit->commit();
    staleShrink->commit();
    staleRollback.reset();
    staleCommit.reset();
    staleShrink.reset();
  }

  // 3. Cold object eviction preserves exact tenant quota totals with bounded resident memory.
  {
    GrowthAccount account({.objectBytes = 10 * PAGE, .recordLimit = 64 * 1024});
    account.bindNamespace("ns-cold", "tenant-cold");
    account.setTenantQuota("tenant-cold", 2000ull * PAGE);
    for (uint32_t i = 0; i < 2000; ++i) {
      const Database cold = makeDb("ns-cold", "cold-obj-" + std::to_string(i), 0);
      account.setDatabaseBytes(cold, PAGE);
      account.evictDatabase(cold);
    }
    const auto st = account.stats();
    KJ_REQUIRE(st.residentDatabases == 0 && st.residentObjects == 0,
        "evicting cold databases must keep resident maps bounded");
    KJ_REQUIRE(account.localTenantBytes("tenant-cold") == 2000ull * PAGE,
        "evicted cold objects must preserve exact tenant quota total");
    const Database another = makeDb("ns-cold", "cold-obj-next", 0);
    KJ_REQUIRE(account.available(another).tenantBytesFree == 0);
    KJ_REQUIRE(std::get<Refusal>(account.hold(another, PAGE)) == Refusal::QUOTA);

    // Reopening a previously evicted cold object transfers its bytes back to resident
    // tracking without double-counting tenant quota!
    const Database reopened = makeDb("ns-cold", "cold-obj-0", 0);
    account.reopenEvictedDatabase(reopened, PAGE);
    KJ_REQUIRE(account.stats().residentDatabases == 1 && account.stats().residentObjects == 1);
    KJ_REQUIRE(account.databaseBytes(reopened) == PAGE);
    KJ_REQUIRE(account.localTenantBytes("tenant-cold") == 2000ull * PAGE);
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
  // Witness trace required by review: Reserve F0 (+1), Reserve F1 (+2), Commit F1 (-2),
  // Reserve B (+3), Commit B (-3), Commit F0 (-1).
  const std::vector<int> witnessPrefix = {1, 2, -2, 3, -3, -1};
  bool sawWitnessOrder = false;
  uint64_t totalSchedules = 0;

  for (size_t regimeIdx = 0; regimeIdx < regimes.size(); ++regimeIdx) {
    const auto& regime = regimes[regimeIdx];
    for (const bool cancelPreCommit : {true, false}) {
      // Enumerate all legal interleavings of 5 two-step ops (reserve_i before end_i),
      // pruning illegal/impossible ends dynamically (if reserve_i was refused, op_i has
      // no end step — and if a rollback/cancel later frees headroom, we also verify retry!).
      enum class OpState : uint8_t { INIT, HELD, REFUSED, DONE };

      struct DfsRunner {
        const Regime& regime;
        bool cancelPreCommit;
        const Database& f0;
        const Database& f1;
        const Database& objB;
        const std::vector<int>& witnessPrefix;
        bool& sawWitnessOrder;
        uint64_t& totalSchedules;
        std::vector<int> trace;

        const Database& dbOf(int op) const {
          if (op == 0 || op == 3) return f0;
          if (op == 1 || op == 4) return f1;
          return objB;
        }

        // Replay `trace` from fresh state to verify bounds, reopen on every refusal,
        // and strict retry-after-rollback behavior without duplicating non-copyable handles.
        void runAndBranch(std::array<OpState, 5> states) {
          bool allTerminal = true;
          for (OpState s : states) {
            if (s == OpState::INIT || s == OpState::HELD) {
              allTerminal = false;
              break;
            }
          }

          if (allTerminal) {
            ++totalSchedules;
            if (trace.size() >= witnessPrefix.size() &&
                std::equal(witnessPrefix.begin(), witnessPrefix.end(), trace.begin())) {
              sawWitnessOrder = true;
            }
            verifyTrace(states);
            return;
          }

          for (int op = 0; op < 5; ++op) {
            if (states[op] == OpState::INIT) {
              // Predict whether reserve succeeds or refuses in this state to branch cleanly.
              const bool willFit = canFitNext(states, op);
              auto nextStates = states;
              nextStates[op] = willFit ? OpState::HELD : OpState::REFUSED;
              trace.push_back(op + 1);
              runAndBranch(nextStates);
              trace.pop_back();
            } else if (states[op] == OpState::HELD) {
              auto nextStates = states;
              nextStates[op] = OpState::DONE;
              trace.push_back(-(op + 1));
              runAndBranch(nextStates);
              trace.pop_back();
            }
          }
        }

        bool canFitNext(const std::array<OpState, 5>& states, int op) const {
          uint64_t objAUsed = 0, objBUsed = 0, tenantUsed = 0, nodeUsed = 0;
          for (int i = 0; i < 5; ++i) {
            const bool commits = (i <= 2) || (i == 4 && !cancelPreCommit);
            const bool active = (states[i] == OpState::HELD) || (states[i] == OpState::DONE && commits);
            if (!active) continue;
            if (i == 2) objBUsed += PAGE;
            else objAUsed += PAGE;
            tenantUsed += PAGE;
            nodeUsed += RECORD;
          }
          const bool isObjB = (op == 2);
          if ((isObjB ? objBUsed : objAUsed) + PAGE > regime.objectLimit) return false;
          if (tenantUsed + PAGE > regime.tenantQuota) return false;
          if (nodeUsed + RECORD > regime.nodeUploadLimit) return false;
          return true;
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

          std::array<std::optional<ReservedCommit>, 5> held;
          std::array<bool, 5> refused = {};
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
              if (auto* reserved = std::get_if<ReservedCommit>(&decision)) {
                held[op] = std::move(*reserved);
              } else {
                refused[op] = true;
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
                // Rollback or pre-commit cancel drops both holds.
                held[op].reset();
              }
            }
            checkBounds();
          }

          for (int op = 0; op < 5; ++op) {
            KJ_REQUIRE(refused[op] == (expectedTerminal[op] == OpState::REFUSED));
          }

          // Strict retry verification: if any committing op (0, 1, 2) was refused earlier
          // AND headroom now fits after rollbacks/pre-commit-cancels, retry MUST succeed!
          for (int op : {0, 1, 2}) {
            if (!refused[op]) continue;
            auto& db = dbStateOf(op);
            const auto avail = account.available(db.id);
            const bool pendingFits = (nodeUpload.usedBytes + RECORD <= regime.nodeUploadLimit) &&
                (admOf(op).pending().bytes + RECORD <= regime.pendingBytes) &&
                (admOf(op).pending().count < regime.pendingCount);
            if (avail.objectBytesFree >= PAGE && avail.tenantBytesFree >= PAGE && pendingFits) {
              const ProposedCommit retry{
                .previousBytes = db.bytes(),
                .recordBytes = RECORD,
                .pageSize = PAGE,
                .finalPageCount = db.live.pageCount + 1,
              };
              auto retryDec = reserveCommit(db.id, retry, account, admOf(op));
              KJ_REQUIRE(std::holds_alternative<ReservedCommit>(retryDec),
                  "retry into freed headroom after rollback/cancel must succeed");
              auto r = std::move(std::get<ReservedCommit>(retryDec));
              db.live.pageCount += 1;
              db.live.commitNumber += 1;
              *db.persisted = db.live;
              r.growth->commit();
              admOf(op).commitTicket(std::move(r.pending), RECORD);
              ++expectedCommittedPages;
              checkBounds();
            }
          }

          admF0.confirmAndUploadAll();
          admF1.confirmAndUploadAll();
          admB.confirmAndUploadAll();

          KJ_REQUIRE(account.reservedObjectBytes(f0.object) == 0);
          KJ_REQUIRE(account.reservedObjectBytes(objB.object) == 0);
          KJ_REQUIRE(account.reservedTenantBytes("tenant-x") == 0);
          KJ_REQUIRE(account.localTenantBytes("tenant-x") == expectedCommittedPages * PAGE);
          KJ_REQUIRE(dbF0.live.pageCount + dbF1.live.pageCount + dbB.live.pageCount == expectedCommittedPages);
          KJ_REQUIRE(nodeUpload.usedBytes == 0);
        }
      };

      DfsRunner runner{regime, cancelPreCommit, f0, f1, objB, witnessPrefix, sawWitnessOrder, totalSchedules, {}};
      runner.runAndBranch({OpState::INIT, OpState::INIT, OpState::INIT, OpState::INIT, OpState::INIT});
    }
  }

  KJ_REQUIRE(sawWitnessOrder, "exhaustive DFS must visit Reserve F0, Reserve F1, Commit F1, Reserve B, Commit B, Commit F0");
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

  // 2. Late decision for a cancelled request while owner stays alive: dropping immediately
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
