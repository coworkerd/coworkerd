#include "commit-guard.h"

#include <kj/debug.h>

#include <algorithm>
#include <array>
#include <cstdint>
#include <limits>
#include <memory>
#include <numeric>
#include <optional>
#include <string>
#include <utility>
#include <variant>
#include <vector>

namespace coworkerd::data {
namespace {

enum class TxnOutcome { CONFIRMED, NOT_CONFIRMED };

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

    ~FakeTicket() override {
      if (consumed) return;
      auto locked = state.lock();
      if (!locked) return;
      KJ_REQUIRE(locked->pendingBytes >= reservedBytes);
      KJ_REQUIRE(locked->pendingCount >= 1);
      locked->pendingBytes -= reservedBytes;
      locked->pendingCount -= 1;
      locked->nodeUpload.release(reservedBytes);
    }

    bool covers(const PendingAdmission& candidate, uint64_t recordBytes) const override {
      if (consumed || &candidate != issuer || recordBytes > coveredBytes) return false;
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
    if (!state->nodeUpload.reserve(recordBytes)) return Refusal::NODE_UNUPLOADED_BYTES;

    state->pendingBytes += recordBytes;
    state->pendingCount += 1;
    const uint64_t covered = state->issueUncoveredTicket
        ? state->ticketAllowanceOverride
        : recordBytes;
    return Ticket(std::make_unique<FakeTicket>(state, this, state->term, recordBytes, covered));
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

// Minimal fake SQLite + owner log driver that models pre-commit guard, SQLite
// commit/rollback, partner replication, confirmation vs NOT_CONFIRMED, and
// database reopen after any refusal.
struct FakeDurableDb {
  Database id;
  uint32_t pageSize = 4096;
  uint32_t pageCount = 0;
  uint64_t commitNumber = 0;
  uint64_t checksum = 0x123456789abcdef0ull;
  uint64_t partnerMessages = 0;
  uint64_t committedFrames = 0;

  uint64_t bytes() const { return uint64_t{pageSize} * uint64_t{pageCount}; }

  struct Snapshot {
    uint32_t pageSize;
    uint32_t pageCount;
    uint64_t commitNumber;
    uint64_t checksum;
    uint64_t partnerMessages;
    uint64_t committedFrames;
    bool operator==(const Snapshot&) const = default;
  };

  Snapshot snapshot() const {
    return {pageSize, pageCount, commitNumber, checksum, partnerMessages, committedFrames};
  }

  // Reopen discards transient in-memory state and restores from durable state.
  FakeDurableDb reopen() const {
    FakeDurableDb reopened = *this;
    return reopened;
  }
};

struct TransactionResult {
  std::variant<TxnOutcome, Refusal> status;
};

TransactionResult executeTransaction(FakeDurableDb& db, uint32_t nextPageCount,
    uint64_t frameBytes, uint64_t metadataBytes, GrowthAccount& account,
    FakePendingAdmission& admission, bool sqliteRollsBack = false,
    bool partnerTimesOut = false, bool cancelAfterCommit = false) {
  const ProposedCommit proposed{
    .previousBytes = db.bytes(),
    .recordBytes = frameBytes + metadataBytes,
    .pageSize = db.pageSize,
    .finalPageCount = nextPageCount,
  };
  auto decision = reserveCommit(db.id, proposed, account, admission);
  if (auto* refusal = std::get_if<Refusal>(&decision)) {
    return {*refusal};
  }
  auto reserved = std::move(std::get<ReservedCommit>(decision));
  if (sqliteRollsBack) {
    // Drop reserved commit without committing growth or passing ticket.
    return {Refusal::TERM_INACTIVE};
  }
  // SQLite commits locally, then consumes both holds once.
  KJ_REQUIRE(reserved.pending->covers(admission, proposed.recordBytes));
  db.pageCount = nextPageCount;
  db.commitNumber += 1;
  db.checksum = (db.checksum * 1315423911ull) ^ (db.commitNumber + nextPageCount + frameBytes);
  db.committedFrames += frameBytes / db.pageSize + 1;
  db.partnerMessages += 1;
  reserved.growth->commit();
  account.setDatabaseBytes(db.id, db.bytes());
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

void testBeforeCommitBoundaries() {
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

  // Whole-record check: raw frame chunk fits, framing + metadata alone pushes record over limit,
  // even when growth is zero (reuse or shrink).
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

  // Default GrowthLimits bounds (10 GiB objectBytes, ~64 MiB recordLimit = 67,104,768).
  {
    const GrowthAccount defaults;
    const auto budget = defaults.available(makeDb("ns-def", "obj-def", 0));
    KJ_REQUIRE(budget.objectBytesFree == (10ull << 30));
    KJ_REQUIRE(budget.recordLimit == 67104768);
    const ProposedCommit exactDefault{.previousBytes = 0, .recordBytes = 67104768, .pageSize = 4096, .finalPageCount = 1};
    const ProposedCommit oneByteOverDefault{.previousBytes = 0, .recordBytes = 67104769, .pageSize = 4096, .finalPageCount = 1};
    KJ_REQUIRE(!beforeCommit(budget, exactDefault).has_value());
    KJ_REQUIRE(beforeCommit(budget, oneByteOverDefault) == Refusal::RECORD_SIZE);
  }
}

void testGrowthAccountLocalVsEstimatedAndLateDrop() {
  constexpr uint32_t PAGE = 4096;
  const Database objAFacet0 = makeDb("ns-1", "obj-a", 0);
  const Database objAFacet1 = makeDb("ns-1", "obj-a", 1);
  const Database objB = makeDb("ns-1", "obj-b", 0);

  // Remote tenant estimate triggers QUOTA without triggering OBJECT_SIZE,
  // while local object limit triggers OBJECT_SIZE without blocking another object.
  {
    GrowthAccount account({.objectBytes = 6 * PAGE, .recordLimit = 64 * 1024});
    account.bindNamespace("ns-1", "tenant-1");
    account.setTenantQuota("tenant-1", 10 * PAGE);
    account.setDatabaseBytes(objAFacet0, 3 * PAGE);
    account.setDatabaseBytes(objAFacet1, 2 * PAGE);
    account.setRemoteTenantBytes("tenant-1", 5 * PAGE);  // 5 local + 5 remote == 10 quota

    // Object A still has 1 page of exact local object room, but tenant estimate is at quota.
    const auto availA = account.available(objAFacet0);
    KJ_REQUIRE(availA.objectBytesFree == PAGE);
    KJ_REQUIRE(availA.tenantBytesFree == 0);
    KJ_REQUIRE(std::get<Refusal>(account.hold(objAFacet0, PAGE)) == Refusal::QUOTA);

    // Lower remote estimate so tenant has room; now object A's exact local limit (6 pages) decides.
    account.setRemoteTenantBytes("tenant-1", 0);
    const auto availA2 = account.available(objAFacet1);
    KJ_REQUIRE(availA2.objectBytesFree == PAGE);
    KJ_REQUIRE(availA2.tenantBytesFree == 5 * PAGE);
    KJ_REQUIRE(std::get<Refusal>(account.hold(objAFacet1, 2 * PAGE)) == Refusal::OBJECT_SIZE);

    // Object B of the same tenant still has full 6-page object room and 5-page tenant room.
    const auto availB = account.available(objB);
    KJ_REQUIRE(availB.objectBytesFree == 6 * PAGE);
    KJ_REQUIRE(availB.tenantBytesFree == 5 * PAGE);

    // Double commit on one hold is idempotent (consume once).
    auto held = std::move(std::get<std::unique_ptr<GrowthHold>>(account.hold(objAFacet1, PAGE)));
    KJ_REQUIRE(account.reservedObjectBytes(objAFacet0.object) == PAGE);
    KJ_REQUIRE(account.reservedTenantBytes("tenant-1") == PAGE);
    held->commit();
    held->commit();
    KJ_REQUIRE(account.reservedObjectBytes(objAFacet0.object) == 0);
    KJ_REQUIRE(account.reservedTenantBytes("tenant-1") == 0);
    KJ_REQUIRE(account.databaseBytes(objAFacet1) == 3 * PAGE);
    KJ_REQUIRE(account.objectBytes(objAFacet0.object) == 6 * PAGE);
    KJ_REQUIRE(account.localTenantBytes("tenant-1") == 6 * PAGE);

    // Removing a database releases committed bytes cleanly.
    account.removeDatabase(objAFacet1);
    KJ_REQUIRE(account.objectBytes(objAFacet0.object) == 3 * PAGE);
    KJ_REQUIRE(account.localTenantBytes("tenant-1") == 3 * PAGE);
  }

  // Late destructor and late commit after GrowthAccount teardown must remain safe.
  {
    std::unique_ptr<GrowthHold> staleRollback;
    std::unique_ptr<GrowthHold> staleCommit;
    {
      GrowthAccount account({.objectBytes = 10 * PAGE, .recordLimit = 64 * 1024});
      account.bindNamespace("ns-1", "tenant-1");
      account.setTenantQuota("tenant-1", 10 * PAGE);
      staleRollback = std::move(std::get<std::unique_ptr<GrowthHold>>(account.hold(objAFacet0, PAGE)));
      staleCommit = std::move(std::get<std::unique_ptr<GrowthHold>>(account.hold(objAFacet1, PAGE)));
    }
    staleCommit->commit();
    staleRollback.reset();
    staleCommit.reset();
  }
}

// Fake GrowthBudget that injects a concurrent race between available() and hold().
class RacingGrowthBudget final: public GrowthBudget {
public:
  RacingGrowthBudget(CommitBudget visible, Refusal holdRefusal)
      : visible(visible), holdRefusal(holdRefusal) {}

  CommitBudget available(const Database&) const override { return visible; }
  std::variant<std::unique_ptr<GrowthHold>, Refusal> hold(const Database&, uint64_t growth) override {
    ++holdCalls;
    lastGrowth = growth;
    return holdRefusal;
  }

  CommitBudget visible;
  Refusal holdRefusal;
  uint64_t holdCalls = 0;
  uint64_t lastGrowth = 0;
};

void testAllRefusalsReopenAndPostCommitDistinction() {
  constexpr uint32_t PAGE = 4096;
  constexpr uint64_t RECORD_LIMIT = 4 * PAGE;

  const Database dbId = makeDb("ns-main", "obj-1", 0);
  const Database otherFacet = makeDb("ns-main", "obj-1", 1);

  GrowthAccount account({.objectBytes = 6 * PAGE, .recordLimit = RECORD_LIMIT});
  account.bindNamespace("ns-main", "tenant-a");
  account.setTenantQuota("tenant-a", 8 * PAGE);
  account.setDatabaseBytes(otherFacet, 2 * PAGE);

  FakeDurableDb db{.id = dbId, .pageSize = PAGE, .pageCount = 2};
  account.setDatabaseBytes(dbId, db.bytes());  // object total = 4 pages, tenant total = 4 pages

  FakeNodeUpload nodeUpload(10 * PAGE);
  FakePendingAdmission admission(PendingLimits{.bytes = 6 * PAGE, .count = 2, .ageMs = 100}, nodeUpload, /*term=*/7);

  auto verifyNoMutationAndReopen = [&](const FakeDurableDb::Snapshot& before,
                                       uint64_t expectedPendingBytes, uint64_t expectedPendingCount,
                                       uint64_t expectedNodeBytes) {
    KJ_REQUIRE(db.snapshot() == before, "refused write must leave frames, number, checksum and partner untouched");
    KJ_REQUIRE(account.reservedObjectBytes(dbId.object) == 0, "no growth reservation may leak on refusal");
    KJ_REQUIRE(account.reservedTenantBytes("tenant-a") == 0, "no tenant reservation may leak on refusal");
    KJ_REQUIRE(admission.pending().bytes == expectedPendingBytes);
    KJ_REQUIRE(admission.pending().count == expectedPendingCount);
    KJ_REQUIRE(nodeUpload.usedBytes == expectedNodeBytes);
    db = db.reopen();
    KJ_REQUIRE(db.snapshot() == before);
  };

  // 1. RECORD_SIZE (raw frames fit, metadata puts whole record 1 byte over limit; growth == 0).
  {
    const auto before = db.snapshot();
    const uint64_t callsBefore = admission.state->reserveCalls;
    const auto res = executeTransaction(db, /*nextPageCount=*/2,
        /*frameBytes=*/RECORD_LIMIT - 64, /*metadataBytes=*/65, account, admission);
    KJ_REQUIRE(std::get<Refusal>(res.status) == Refusal::RECORD_SIZE);
    KJ_REQUIRE(admission.state->reserveCalls == callsBefore, "RECORD_SIZE must refuse before calling pending reserve");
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
    KJ_REQUIRE(admission.state->reserveCalls == callsBefore + 1, "single pending reserve call");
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

  // 7. TERM_INACTIVE (direct refusal AND uncovered ticket rejection both roll back growth hold).
  {
    admission.state->active = false;
    const auto before = db.snapshot();
    const auto res = executeTransaction(db, /*nextPageCount=*/3, PAGE, 64, account, admission);
    KJ_REQUIRE(std::get<Refusal>(res.status) == Refusal::TERM_INACTIVE);
    verifyNoMutationAndReopen(before, 0, 0, 0);
    admission.state->active = true;

    admission.state->issueUncoveredTicket = true;
    admission.state->ticketAllowanceOverride = PAGE;  // smaller than proposed recordBytes
    const auto resUncovered = executeTransaction(db, /*nextPageCount=*/3, PAGE, 64, account, admission);
    KJ_REQUIRE(std::get<Refusal>(resUncovered.status) == Refusal::TERM_INACTIVE);
    admission.state->issueUncoveredTicket = false;
    verifyNoMutationAndReopen(before, 0, 0, 0);
  }

  // 8. Concurrent race between available() and hold(): pendingAdmission.reserve must NOT be called.
  {
    RacingGrowthBudget racing({.tenantBytesFree = 4 * PAGE, .objectBytesFree = 4 * PAGE, .recordLimit = RECORD_LIMIT},
        Refusal::QUOTA);
    const uint64_t callsBefore = admission.state->reserveCalls;
    const ProposedCommit grow{.previousBytes = 2 * PAGE, .recordBytes = PAGE + 64, .pageSize = PAGE, .finalPageCount = 3};
    const auto decision = reserveCommit(dbId, grow, racing, admission);
    KJ_REQUIRE(std::get<Refusal>(decision) == Refusal::QUOTA);
    KJ_REQUIRE(racing.holdCalls == 1 && racing.lastGrowth == PAGE);
    KJ_REQUIRE(admission.state->reserveCalls == callsBefore);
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
    reserved.growth->commit();  // no-op safe
    reserved.pending.reset();   // returns pending charge
    KJ_REQUIRE(admission.pending().bytes == 0 && admission.pending().count == 0);
  }

  // 10. Post-commit NOT_CONFIRMED and PENDING_AGE: distinguishable from pre-commit refusals.
  {
    const auto before = db.snapshot();
    const auto unconfirmed = executeTransaction(db, /*nextPageCount=*/3, PAGE, 64, account, admission,
        /*sqliteRollsBack=*/false, /*partnerTimesOut=*/true);
    KJ_REQUIRE(std::get<TxnOutcome>(unconfirmed.status) == TxnOutcome::NOT_CONFIRMED);
    // Commit happened: frames, number, checksum, partner message, growth and pending all reflect it.
    KJ_REQUIRE(db.commitNumber == before.commitNumber + 1);
    KJ_REQUIRE(db.pageCount == 3);
    KJ_REQUIRE(db.checksum != before.checksum);
    KJ_REQUIRE(db.partnerMessages == before.partnerMessages + 1);
    KJ_REQUIRE(account.databaseBytes(dbId) == 3 * PAGE);
    KJ_REQUIRE(admission.pending().count == 1 && admission.pending().bytes == PAGE + 64);

    // Advance clock past ageMs: next write is refused BEFORE commit with PENDING_AGE,
    // leaving the earlier unconfirmed commit intact and adding nothing new.
    admission.state->nowMs += 100;
    const auto afterCommit = db.snapshot();
    const auto ageRefused = executeTransaction(db, /*nextPageCount=*/4, PAGE, 64, account, admission);
    KJ_REQUIRE(std::get<Refusal>(ageRefused.status) == Refusal::PENDING_AGE);
    verifyNoMutationAndReopen(afterCommit, PAGE + 64, 1, PAGE + 64);

    // Once partners confirm and upload finishes, reopened DB accepts the next write cleanly.
    admission.confirmAndUploadAll();
    const auto recovered = executeTransaction(db, /*nextPageCount=*/4, PAGE, 64, account, admission);
    KJ_REQUIRE(std::get<TxnOutcome>(recovered.status) == TxnOutcome::CONFIRMED);
    KJ_REQUIRE(db.pageCount == 4 && db.commitNumber == before.commitNumber + 2);
    KJ_REQUIRE(account.databaseBytes(dbId) == 4 * PAGE);
    KJ_REQUIRE(admission.pending().count == 0 && admission.pending().bytes == 0);
  }

  // 11. SQLite rollback after reserveCommit returns both growth and pending reservations with zero mutation.
  {
    // Free 1 page on otherFacet so +1 page growth is admitted before SQLite rolls back.
    account.setDatabaseBytes(otherFacet, PAGE);
    const auto before = db.snapshot();
    const auto rolledBack = executeTransaction(db, /*nextPageCount=*/5, PAGE, 64, account, admission,
        /*sqliteRollsBack=*/true);
    KJ_REQUIRE(std::holds_alternative<Refusal>(rolledBack.status));
    verifyNoMutationAndReopen(before, 0, 0, 0);
    account.setDatabaseBytes(otherFacet, 2 * PAGE);
  }

  // 12. End-to-end shrink/truncation and reset (finalPageCount == 0) succeed when already over both
  // object limit and tenant quota, then restore headroom for a subsequent growing write.
  {
    account.setRemoteTenantBytes("tenant-a", 4 * PAGE);  // 6 local + 4 remote = 10 > 8 quota; object = 6/6 full
    const auto availOver = account.available(dbId);
    KJ_REQUIRE(availOver.objectBytesFree == 0 && availOver.tenantBytesFree == 0);

    const auto truncated = executeTransaction(db, /*nextPageCount=*/1, PAGE, 64, account, admission);
    KJ_REQUIRE(std::get<TxnOutcome>(truncated.status) == TxnOutcome::CONFIRMED);
    KJ_REQUIRE(db.pageCount == 1);
    KJ_REQUIRE(account.databaseBytes(dbId) == PAGE);

    const auto reset = executeTransaction(db, /*nextPageCount=*/0, 256, 64, account, admission);
    KJ_REQUIRE(std::get<TxnOutcome>(reset.status) == TxnOutcome::CONFIRMED);
    KJ_REQUIRE(db.pageCount == 0);
    KJ_REQUIRE(account.databaseBytes(dbId) == 0);

    // Local usage is now 2 pages (otherFacet) + 4 remote = 6 < 8 quota, object = 2 < 6 -> +1 page succeeds.
    const auto grewAgain = executeTransaction(db, /*nextPageCount=*/1, PAGE, 64, account, admission);
    KJ_REQUIRE(std::get<TxnOutcome>(grewAgain.status) == TxnOutcome::CONFIRMED);
    KJ_REQUIRE(db.pageCount == 1 && account.databaseBytes(dbId) == PAGE);
    account.setRemoteTenantBytes("tenant-a", 0);
  }
}

void testExhaustiveInterleavings() {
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

  // 5 concurrent operations:
  // 0: F0 grow +1 page, commits if admitted
  // 1: F1 grow +1 page, commits if admitted
  // 2: B  grow +1 page, commits if admitted
  // 3: F0 grow +1 page, rolls back if admitted
  // 4: F1 grow +1 page, cancelled request whose hold is dropped late (after all other ops)
  // For every permutation of the 5 reserve attempts AND every order of completing admitted holds,
  // verify strict budget & pending invariants and clean zero-leak finish.
  for (const auto& regime : regimes) {
    for (const bool cancelPreCommit : {true, false}) {
      std::array<int, 5> reserveOrder = {0, 1, 2, 3, 4};
      do {
        GrowthAccount account({.objectBytes = regime.objectLimit, .recordLimit = 64 * 1024});
        account.bindNamespace("ns-x", "tenant-x");
        account.setTenantQuota("tenant-x", regime.tenantQuota);

        FakeNodeUpload nodeUpload(regime.nodeUploadLimit);
        FakePendingAdmission admF0(PendingLimits{regime.pendingBytes, regime.pendingCount, 5000}, nodeUpload);
        FakePendingAdmission admF1(PendingLimits{regime.pendingBytes, regime.pendingCount, 5000}, nodeUpload);
        FakePendingAdmission admB(PendingLimits{regime.pendingBytes, regime.pendingCount, 5000}, nodeUpload);

        auto dbOf = [&](int op) -> const Database& {
          if (op == 0 || op == 3) return f0;
          if (op == 1 || op == 4) return f1;
          return objB;
        };
        auto admOf = [&](int op) -> FakePendingAdmission& {
          if (op == 0 || op == 3) return admF0;
          if (op == 1 || op == 4) return admF1;
          return admB;
        };

        std::array<std::optional<ReservedCommit>, 5> held;
        std::array<uint64_t, 5> proposedNext = {};

        auto checkInvariants = [&]() {
          const uint64_t objATotal = account.objectBytes(f0.object) + account.reservedObjectBytes(f0.object);
          const uint64_t objBTotal = account.objectBytes(objB.object) + account.reservedObjectBytes(objB.object);
          const uint64_t tenantTotal = account.localTenantBytes("tenant-x") + account.reservedTenantBytes("tenant-x");
          KJ_REQUIRE(objATotal <= regime.objectLimit, objATotal, regime.objectLimit);
          KJ_REQUIRE(objBTotal <= regime.objectLimit, objBTotal, regime.objectLimit);
          KJ_REQUIRE(tenantTotal <= regime.tenantQuota, tenantTotal, regime.tenantQuota);
          KJ_REQUIRE(nodeUpload.usedBytes <= regime.nodeUploadLimit, nodeUpload.usedBytes, regime.nodeUploadLimit);
        };

        // Phase 1: attempt all reservations in this permutation order, holding them concurrently.
        for (int op : reserveOrder) {
          const auto& db = dbOf(op);
          const uint64_t prev = account.databaseBytes(db);
          const uint32_t nextPages = static_cast<uint32_t>(prev / PAGE + 1);
          proposedNext[op] = uint64_t{nextPages} * PAGE;
          const ProposedCommit proposed{
            .previousBytes = prev,
            .recordBytes = RECORD,
            .pageSize = PAGE,
            .finalPageCount = nextPages,
          };
          auto decision = reserveCommit(db, proposed, account, admOf(op));
          if (auto* reserved = std::get_if<ReservedCommit>(&decision)) {
            held[op] = std::move(*reserved);
          } else {
            const auto refusal = std::get<Refusal>(decision);
            KJ_REQUIRE(refusal == Refusal::OBJECT_SIZE || refusal == Refusal::QUOTA ||
                refusal == Refusal::PENDING_BYTES || refusal == Refusal::PENDING_COUNT ||
                refusal == Refusal::NODE_UNUPLOADED_BYTES);
          }
          checkInvariants();
        }

        // Phase 2: roll back op 3 (if admitted) and immediately retry any refused op among 0, 1, 2
        // to prove rolled-back headroom is reusable while remaining holds are still in flight.
        if (held[3]) {
          held[3].reset();
          checkInvariants();
          for (int op : {0, 1, 2}) {
            if (held[op]) continue;
            const auto& db = dbOf(op);
            const uint64_t prev = account.databaseBytes(db);
            const uint32_t nextPages = static_cast<uint32_t>(prev / PAGE + 1);
            const ProposedCommit retry{
              .previousBytes = prev,
              .recordBytes = RECORD,
              .pageSize = PAGE,
              .finalPageCount = nextPages,
            };
            auto decision = reserveCommit(db, retry, account, admOf(op));
            if (auto* reserved = std::get_if<ReservedCommit>(&decision)) {
              held[op] = std::move(*reserved);
            }
            checkInvariants();
          }
        }

        // Phase 3: commit ops 0, 1, 2 (if admitted) while op 4 (cancelled) is still held!
        uint64_t expectedCommittedPages = 0;
        for (int op : {0, 1, 2}) {
          if (!held[op]) continue;
          held[op]->growth->commit();
          admOf(op).commitTicket(std::move(held[op]->pending), RECORD);
          held[op].reset();
          ++expectedCommittedPages;
          checkInvariants();
        }

        // Phase 4: handle cancelled request op 4 late.
        if (held[4]) {
          if (cancelPreCommit) {
            // Cancelled before SQLite commit: late drop returns both growth and pending reservations.
            held[4].reset();
          } else {
            // Cancelled AFTER SQLite committed: pending commit cannot be undone by cancellation.
            held[4]->growth->commit();
            admOf(4).commitTicket(std::move(held[4]->pending), RECORD);
            held[4].reset();
            ++expectedCommittedPages;
          }
          checkInvariants();
        }

        // Drain confirmed/uploaded commits across all streams.
        admF0.confirmAndUploadAll();
        admF1.confirmAndUploadAll();
        admB.confirmAndUploadAll();

        // Final strict zero-leak & accounting verification.
        KJ_REQUIRE(account.reservedObjectBytes(f0.object) == 0);
        KJ_REQUIRE(account.reservedObjectBytes(objB.object) == 0);
        KJ_REQUIRE(account.reservedTenantBytes("tenant-x") == 0);
        KJ_REQUIRE(account.localTenantBytes("tenant-x") == expectedCommittedPages * PAGE);
        KJ_REQUIRE(admF0.pending().bytes == 0 && admF0.pending().count == 0);
        KJ_REQUIRE(admF1.pending().bytes == 0 && admF1.pending().count == 0);
        KJ_REQUIRE(admB.pending().bytes == 0 && admB.pending().count == 0);
        KJ_REQUIRE(nodeUpload.usedBytes == 0);
      } while (std::next_permutation(reserveOrder.begin(), reserveOrder.end()));
    }
  }

  // Event-level interleavings: interleave reserve and finish (commit / rollback / late cancel)
  // across the 5 actors (F0, F1, ObjB, F0-rollback, F1-cancelled), verifying every refusal leaves
  // the fake durable DB untouched across reopen and zero reservations leak.
  for (const auto& regime : regimes) {
    // 5 operations with 2 steps each: +1..+5 = reserve op (k-1), -1..-5 = finish op (k-1).
    // Explore all 5! reserve orders crossed with 4 key finish placements (immediate rollback,
    // mid-flight commit, late cancelled drop before retry, late cancelled commit after all).
    for (int finishMode = 0; finishMode < 4; ++finishMode) {
      std::array<int, 5> order = {0, 1, 2, 3, 4};
      do {
        GrowthAccount account({.objectBytes = regime.objectLimit, .recordLimit = 64 * 1024});
        account.bindNamespace("ns-x", "tenant-x");
        account.setTenantQuota("tenant-x", regime.tenantQuota);

        FakeNodeUpload nodeUpload(regime.nodeUploadLimit);
        FakePendingAdmission admF0(PendingLimits{regime.pendingBytes, regime.pendingCount, 5000}, nodeUpload);
        FakePendingAdmission admF1(PendingLimits{regime.pendingBytes, regime.pendingCount, 5000}, nodeUpload);
        FakePendingAdmission admB(PendingLimits{regime.pendingBytes, regime.pendingCount, 5000}, nodeUpload);

        FakeDurableDb dbF0{.id = f0, .pageSize = PAGE, .pageCount = 0};
        FakeDurableDb dbF1{.id = f1, .pageSize = PAGE, .pageCount = 0};
        FakeDurableDb dbB{.id = objB, .pageSize = PAGE, .pageCount = 0};

        auto dbOf = [&](int op) -> FakeDurableDb& {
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
        uint64_t committedPages = 0;

        auto finishOp = [&](int op) {
          if (!held[op]) return;
          const bool shouldCommit = (op <= 2) || (op == 4 && finishMode == 3);
          if (shouldCommit) {
            auto& db = dbOf(op);
            db.pageCount += 1;
            db.commitNumber += 1;
            db.checksum ^= db.commitNumber * 0x9e3779b97f4a7c15ull;
            db.committedFrames += 2;
            db.partnerMessages += 1;
            held[op]->growth->commit();
            admOf(op).commitTicket(std::move(held[op]->pending), RECORD);
            ++committedPages;
          }
          held[op].reset();
        };

        auto checkBounds = [&]() {
          KJ_REQUIRE(account.objectBytes(f0.object) + account.reservedObjectBytes(f0.object) <= regime.objectLimit);
          KJ_REQUIRE(account.objectBytes(objB.object) + account.reservedObjectBytes(objB.object) <= regime.objectLimit);
          KJ_REQUIRE(account.localTenantBytes("tenant-x") + account.reservedTenantBytes("tenant-x") <= regime.tenantQuota);
          KJ_REQUIRE(nodeUpload.usedBytes <= regime.nodeUploadLimit);
        };

        for (size_t step = 0; step < order.size(); ++step) {
          const int op = order[step];
          auto& db = dbOf(op);
          const auto before = db.snapshot();
          const uint64_t prev = db.bytes();
          const uint32_t nextPages = db.pageCount + 1;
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
            // Reopen after every refusal and verify zero durable side effects.
            KJ_REQUIRE(db.snapshot() == before);
            db = db.reopen();
            KJ_REQUIRE(db.snapshot() == before);
          }
          checkBounds();

          // Interleave mid-flight rollback / commit / cancel depending on finishMode.
          if (finishMode == 0 && op == 3) finishOp(3);  // rollback immediately after reserve
          if (finishMode == 1 && step == 2) {
            finishOp(order[0]);  // earliest op completes mid-flight before later ops reserve
          }
          if (finishMode == 2 && op == 4) finishOp(4);  // cancelled op dropped mid-flight
          checkBounds();
        }

        for (int op : order) {
          finishOp(op);
          checkBounds();
        }
        admF0.confirmAndUploadAll();
        admF1.confirmAndUploadAll();
        admB.confirmAndUploadAll();

        KJ_REQUIRE(account.reservedObjectBytes(f0.object) == 0);
        KJ_REQUIRE(account.reservedObjectBytes(objB.object) == 0);
        KJ_REQUIRE(account.reservedTenantBytes("tenant-x") == 0);
        KJ_REQUIRE(account.localTenantBytes("tenant-x") == committedPages * PAGE);
        KJ_REQUIRE(dbF0.pageCount + dbF1.pageCount + dbB.pageCount == committedPages);
        KJ_REQUIRE(nodeUpload.usedBytes == 0);
      } while (std::next_permutation(order.begin(), order.end()));
    }
  }
}

void testLateCancelledDestructorAfterOwnerTeardown() {
  constexpr uint32_t PAGE = 4096;
  const Database db = makeDb("ns-late", "obj-late", 0);
  std::optional<ReservedCommit> lateCancelled;
  {
    GrowthAccount account({.objectBytes = 4 * PAGE, .recordLimit = 64 * 1024});
    account.bindNamespace("ns-late", "tenant-late");
    account.setTenantQuota("tenant-late", 4 * PAGE);
    FakeNodeUpload nodeUpload(64 * 1024);
    FakePendingAdmission admission(defaultPendingLimits(5000), nodeUpload);

    const ProposedCommit proposed{.previousBytes = 0, .recordBytes = PAGE + 64, .pageSize = PAGE, .finalPageCount = 1};
    auto decision = reserveCommit(db, proposed, account, admission);
    KJ_REQUIRE(std::holds_alternative<ReservedCommit>(decision));
    lateCancelled = std::move(std::get<ReservedCommit>(decision));
    KJ_REQUIRE(account.reservedObjectBytes(db.object) == PAGE);
    KJ_REQUIRE(admission.pending().count == 1);
  }
  // Account and PendingAdmission are already destroyed; dropping lateCancelled must be safe.
  lateCancelled.reset();

  // Late decision for a cancelled request while owner stays alive: dropping the returned
  // ReservedCommit immediately releases both growth and pending reservations for the next caller.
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
      // Request was already cancelled when decision arrived: drop without commit/append.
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
  coworkerd::data::testBeforeCommitBoundaries();
  coworkerd::data::testGrowthAccountLocalVsEstimatedAndLateDrop();
  coworkerd::data::testAllRefusalsReopenAndPostCommitDistinction();
  coworkerd::data::testExhaustiveInterleavings();
  coworkerd::data::testLateCancelledDestructorAfterOwnerTeardown();
  return 0;
}
