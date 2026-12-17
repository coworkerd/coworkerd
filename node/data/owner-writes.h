#pragma once

#include "commit-guard.h"
#include "commit-publication.h"
#include "object-size.h"

#include <kj/time.h>
#include <memory>

namespace coworkerd::data {

// The transport identifies the original open and owner stream before
// dispatch. Copy the kernel proposal on the writer's loop. No SQLite
// pointer or borrowed string crosses to the owner.
struct WriteAttempt {
  uint64_t open, sequence;
  bool operator==(const WriteAttempt&) const = default;
};
struct KernelWrite {
  Database database;
  WriteAttempt attempt;
  uint32_t pageSize, previousPageCount, finalPageCount, firstFrame, frameCount;
  // Follow the original grant through settlement, recovery and batched
  // delivery. A later live alarm report belongs to no particular commit.
  std::optional<uint64_t> alarmDueUnixMs = std::nullopt;

  template <class Proposal>
  static KernelWrite from(const Proposal& p) {
    auto& db = p.database;
    KernelWrite offer{{{std::string(db.namespaceId.begin(), db.namespaceId.size()),
        std::string(db.objectId.begin(), db.objectId.size())}, db.number},
        {p.attempt.open, p.attempt.sequence}, p.pageSize, p.previousPageCount, p.finalPageCount,
        p.firstFrame, p.frameCount};
    KJ_IF_SOME(due, p.alarmDueUnixMs) offer.alarmDueUnixMs = due;
    return offer;
  }
  uint64_t bytes() const { return uint64_t{frameCount} * (uint64_t{pageSize} + 24); }
};

// A connection-local attempt number can repeat after a process restart.
// Keep the original object alive through both waits. Reconstructing its
// fields, even exactly, does not authorize another ledger's settlement.
struct InterruptedWrite {
  KernelWrite offer;
  Term term;
  uint64_t before;
  // An explicit RECOVERY_REQUIRED from SQLite cannot be an unsent grant.
  bool disconnectedAfterGrant = false;
};
using WriteCheck = std::shared_ptr<const InterruptedWrite>;

class WriterRecovery {
public:
  enum class Outcome { UNKNOWN, EXCLUDED, ADOPTED };
  struct Result {
    WriteCheck check;
    Outcome outcome = Outcome::UNKNOWN;
  };
  virtual ~WriterRecovery() = default;
  // Resolve only when the old writer and its I/O can no longer publish.
  // Socket closure and a cancelled request alone cannot prove this.
  virtual kj::Promise<void> excludeWriter(WriteCheck) = 0;
  // Under exclusive reopen verify the database, original term, selected
  // history and WAL boundary, including the frames and checksums. A local
  // miss cannot establish exclusion. Keep the writer closed on all paths.
  virtual kj::Promise<Result> inspect(WriteCheck) = 0;
  // Recheck the recovery binding in the turn that consumes the hold.
  virtual bool current(const WriteCheck&) const = 0;
};

struct ConfirmationWatch;

// One ledger per SQLite open on the owner loop. The stream owns this
// ledger across connection loss. Keep it, the account and the issuing
// log until all reservations and local commits have been reconciled.
// The synchronous admission and settlement paths never wait for I/O.
class OwnerWrites {
public:
  enum class Image { RECORDED, NEW_SQLITE_FILE };
  using RecordSize = std::function<uint64_t(uint64_t frameBytes)>;

  // The clock must outlive this ledger and provide a nonthrowing reading
  // in the synchronous settlement path. KJ uses signed nanoseconds,
  // up to 2262-04-11 23:47:16.854 UTC at whole millisecond precision.
  OwnerWrites(SizeHistory& history, ObjectSize& sizes, GrowthAccount& account,
      PendingAdmission& owner, PublicationPolicy policy, RecordSize measure,
      Image image = Image::RECORDED, const kj::Clock& clock = kj::systemPreciseCalendarClock())
      : history(history), sizes(sizes), account(account), owner(owner),
        policy(std::move(policy)), measure(std::move(measure)), image(image), clock(clock) {}
  KJ_DISALLOW_COPY_AND_MOVE(OwnerWrites);

  std::optional<Refusal> propose(KernelWrite request) {
    auto& base = history.current();
    auto id = request.attempt;
    if (retired || waiting() || request.database != base.database || !id.sequence ||
        (request.database.number && request.alarmDueUnixMs) ||
        !sizes.current(base.database, base.term) ||
        (last && (last->open != id.open || last->sequence >= id.sequence))) {
      return Refusal::TERM_INACTIVE;
    }
    last = id;
    // SQLite can initialize the main file with a single header page when
    // entering WAL mode. Before commit 1 that page has no durable position
    // or charge. Require the first WAL to supply the entire resulting image.
    bool initialHeader = image == Image::NEW_SQLITE_FILE && !base.through && !base.pageCount &&
        request.firstFrame == 1 && request.previousPageCount == 1;
    if (!base.pageSize || request.pageSize != base.pageSize ||
        (request.previousPageCount != base.pageCount && !initialHeader) ||
        !request.firstFrame || !request.frameCount ||
        request.frameCount - 1 > UINT32_MAX - request.firstFrame) return Refusal::RECORD_SIZE;

    if (!base.through) {
      auto required = request.finalPageCount;
      if (required > 0x40000000u / base.pageSize) --required;
      if (request.frameCount < required) return Refusal::RECORD_SIZE;
    }

    const auto& db = base.database;
    auto previous = uint64_t{base.pageSize} * base.pageCount;
    if (account.databaseBytes(db) != previous) return Refusal::OBJECT_SIZE;
    std::unique_ptr<VerificationPin> pin;
    if (request.finalPageCount > base.pageCount) {
      if (!sizes.prepared(db)) return Refusal::OBJECT_SIZE;
      pin = sizes.pinGrowth(account, db);
    }
    auto frames = request.bytes();
    ProposedCommit commit{previous, measure(frames), request.pageSize, request.finalPageCount};
    auto budget = account.available(db);
    if (commit.recordBytes < frames || !policy.prepare(budget, commit, frames))
      return Refusal::RECORD_SIZE;
    if (pin) {
      auto extra = sizes.siblingReserve(db);
      budget.objectBytesFree -= std::min(budget.objectBytesFree, extra);
      if (auto refusal = beforeCommit(budget, commit)) return refusal;
    }
    auto held = reserveCommit(db, commit, account, owner);
    if (auto refused = std::get_if<Refusal>(&held)) return *refused;
    entries.emplace_back(history, std::move(request), commit.recordBytes,
        std::get<ReservedCommit>(std::move(held)));
    sizes.accountingChanged();
    return {};
  }

  bool live(WriteAttempt id) const {
    if (retired || !waiting() || entries.back().offer.attempt != id) return false;
    auto& item = entries.back();
    auto& base = history.current();
    return sizes.current(base.database, base.term) &&
        (item.offer.finalPageCount <= base.pageCount || sizes.prepared(base.database)) &&
        item.hold.pending->covers(owner, item.recordBytes);
  }

  // Settle in the same turn as the kernel notification. A late fence
  // cannot roll back a write SQLite has already published. All memory for
  // growth, history and the owner ticket was reserved before checkLive.
  template <class Outcome>
  bool settle(WriteAttempt id, Outcome result) noexcept {
    if (!waiting() || entries.back().offer.attempt != id) return false;
    if (result == Outcome::RECOVERY_REQUIRED) {
      entries.back().state = State::UNCERTAIN;
      retired = true;
    } else if (result == Outcome::COMMITTED || result == Outcome::ROLLED_BACK) {
      finish(result == Outcome::COMMITTED);
    } else {
      return false;
    }
    return true;
  }

  // Keep this ledger and its dependencies alive until reconciliation.
  // Retry the original check after cancellation or unknown evidence.
  // ADOPTED transfers the existing hold into the pending delivery queue.
  // Only the normal owner log path can subsequently confirm the write.
  WriteCheck interrupted();
  kj::Promise<WriterRecovery::Outcome> reconcile(WriteCheck, WriterRecovery&);

  // A shipper batch can contain several settlements. Validate the whole
  // prefix, including each commit boundary, before consuming any ticket.
  // The first byte of a new generation can return to frame 1. The WAL
  // header and rolling checksums are checked separately by the receiver.
  struct Delivery {
    KernelWrite offer;
    int64_t unixMs;
  };
  std::vector<Delivery> deliveries(uint32_t first, uint32_t count, uint32_t commits,
      uint32_t pageSize, std::string_view frames) const {
    KJ_REQUIRE(first && count && commits && uint64_t(first) + count - 1 <= UINT32_MAX &&
        frames.size() == uint64_t(count) * (24ull + pageSize), "invalid WAL batch");
    std::vector<Delivery> result;
    size_t offset = 0;
    for (auto& entry: entries) {
      if (result.size() == commits) break;
      auto& offer = entry.offer;
      KJ_REQUIRE(entry.state == State::COMMITTED && offer.firstFrame == first &&
          offer.pageSize == pageSize && offer.bytes() <= frames.size() - offset,
          "batch does not match settled WAL proposals");
      for (uint32_t i = 0; i < offer.frameCount; ++i) {
        uint32_t marker = 0;
        for (auto j = offset + 4; j < offset + 8; ++j) marker = marker * 256 + uint8_t(frames[j]);
        KJ_REQUIRE(marker == (i + 1 == offer.frameCount ? offer.finalPageCount : 0),
            "WAL commit boundary differs from admission");
        offset += pageSize + 24;
      }
      result.push_back({offer, entry.unixMs});
      first += offer.frameCount;
    }
    KJ_REQUIRE(result.size() == commits && offset == frames.size(), "unsettled or incomplete WAL batch");
    return result;
  }

  uint64_t committedBytes() const {
    uint64_t bytes = 0;
    for (auto& entry: entries) {
      if (entry.state != State::COMMITTED) break;
      bytes += entry.offer.bytes();
    }
    return bytes;
  }

  // Deliver whole commits to OwnerLog in local publication order, even
  // when the shipper batched several commits into the same message.
  Ticket take(WriteAttempt id, uint32_t firstFrame, uint32_t pageSize, std::string_view frames) {
    KJ_REQUIRE(!entries.empty());
    auto& item = entries.front();
    KJ_REQUIRE(item.state == State::COMMITTED && item.offer.attempt == id &&
        item.offer.firstFrame == firstFrame && item.offer.pageSize == pageSize &&
        item.offer.bytes() == frames.size(), "wrong kernel delivery");
    // The big-endian database size follows the last frame's page number.
    auto mark = frames.size() - (item.offer.pageSize + 24) + 4;
    uint32_t pages = 0;
    for (auto i = mark; i < mark + 4; ++i) pages = pages * 256 + uint8_t(frames[i]);
    KJ_REQUIRE(pages == item.offer.finalPageCount, "different WAL commit marker");
    auto ticket = std::move(item.hold.pending);
    entries.pop_front();
    return ticket;
  }
  bool boundTo(SizeHistory& position, ObjectSize& account, PendingAdmission& sink) const {
    return &history == &position && &sizes == &account && &owner == &sink;
  }
  bool empty() const { return entries.empty(); }
  bool fenced() const { return retired; }
  // After channel teardown a retired ledger can drain once the uncertain
  // tail is settled and every committed predecessor has left the queue.
  // This says nothing about outstanding flushes in the owner log.
  bool drainable() const { return empty() && !recovering; }

private:
  enum class State { RESERVED, COMMITTED, UNCERTAIN };
  struct Entry {
    KernelWrite offer;
    uint64_t recordBytes;
    ReservedCommit hold;
    SizeHistory::Change change;
    State state = State::RESERVED;
    int64_t unixMs = 0;
    Entry(SizeHistory& history, KernelWrite request, uint64_t bytes, ReservedCommit held)
        : offer(std::move(request)), recordBytes(bytes), hold(std::move(held)),
          change(history, offer.pageSize, offer.finalPageCount) {}
  };
  SizeHistory& history;
  ObjectSize& sizes;
  GrowthAccount& account;
  PendingAdmission& owner;
  PublicationPolicy policy;
  RecordSize measure;
  Image image;
  const kj::Clock& clock;
  std::list<Entry> entries;
  std::optional<WriteAttempt> last;
  friend class WriterAdmission;
  friend class WriterFrames;
  // The ledger outlives the receiver and borrows the same history and
  // object account. Drop the subscription before either borrow ends.
  std::shared_ptr<const ConfirmationWatch> confirmations;
  bool retired = false, recovering = false, disconnectedAfterGrant = false;
  WriteCheck check;

  bool waiting() const { return !entries.empty() && entries.back().state == State::RESERVED; }
  void finish(bool committed) noexcept {
    if (committed) {
      auto& item = entries.back();
      // Sample once on local settlement or, after a lost notice, when
      // recovery first verifies the commit. Batched and repeated
      // deliveries carry that same reading.
      item.unixMs = (clock.now() - kj::UNIX_EPOCH) / kj::MILLISECONDS;
      item.hold.growth->commit();
      item.change.commit();
      item.state = State::COMMITTED;
      sizes.sizeChanged(history);
    } else {
      entries.pop_back();
      sizes.accountingChanged();
    }
  }
};

}  // namespace coworkerd::data
