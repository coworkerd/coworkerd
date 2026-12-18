#pragma once

#include "owner-writes.h"
#include <kj/async-io.h>
#include <array>

namespace coworkerd::data {

// One private socket per SQLite open, separate from the asynchronous
// shipper. The node binds its end to one verified database and owner
// stream. Never reuse it on reconnect. No frame payload travels here.
namespace admission {
enum class Action: uint8_t { PROPOSE = 1, LIVE, COMMITTED, ROLLED_BACK, RECOVERY_REQUIRED };
enum class Answer: uint8_t { REQUEST, ACCEPT, REFUSED, OBJECT_SIZE, QUOTA };

// Version, action, status, attempt, proposal fields and database identity.
// Always echo the entire request, changing only the status byte. The two
// fixed-length ids are the canonical hexadecimal ids from the data keys.
using Packet = std::array<kj::byte, 3 + 16 + 6 * 4 + 1 + 8 + 2 * 64>;
inline constexpr kj::byte VERSION = 2;

inline Packet encode(Action action, const KernelWrite& offer) {
  auto& object = offer.database.object;
  KJ_REQUIRE(object.namespaceId.size() == 64 && object.objectId.size() == 64);
  Packet bytes{VERSION, static_cast<kj::byte>(action)};
  size_t at = 3;
  auto put = [&](auto value) {
    for (size_t i = 0; i < sizeof(value); ++i) bytes[at++] = kj::byte(value >> (8 * i));
  };
  put(offer.attempt.open);
  put(offer.attempt.sequence);
  put(offer.pageSize);
  put(offer.previousPageCount);
  put(offer.finalPageCount);
  put(offer.firstFrame);
  put(offer.frameCount);
  put(offer.database.number);
  put(uint8_t(offer.alarmDueUnixMs.has_value()));
  put(offer.alarmDueUnixMs.value_or(0));
  for (auto c: object.namespaceId) bytes[at++] = kj::byte(c);
  for (auto c: object.objectId) bytes[at++] = kj::byte(c);
  return bytes;
}
}  // namespace admission

// One per selected writer. The transport may go away while a LIVE
// response or its settlement is in flight. Only an exclusive reopen
// can release a reservation after that boundary.
class WriterAdmission {
public:
  explicit WriterAdmission(OwnerWrites& writes): writes(writes) {}
  KJ_DISALLOW_COPY_AND_MOVE(WriterAdmission);
  ~WriterAdmission() noexcept { disconnect(); }
  admission::Answer propose(KernelWrite offer, bool current);
  admission::Answer answer(admission::Action action, WriteAttempt attempt, bool current);
  void disconnect() noexcept;
  bool pending() const { return waiting.has_value(); }

private:
  OwnerWrites& writes;
  std::optional<WriteAttempt> waiting;
  bool exposed = false, checked = false;
};

// Resolve exit only after reaping the original process, draining its
// captured channel tail and excluding any further writes from that open.
// Set unsent only for a grant that never entered the socket write. A
// failed send, EOF or a lost reply cannot establish that fact.
struct WriterExit {
  WriteCheck check;
  std::optional<WriteAttempt> unsent = {};
};

struct WriterRestart {
  std::function<kj::Promise<WriterExit>(WriteCheck)> exit;
  // Under exclusive reopen, resolve the exact proposal against the
  // verified history and WAL, including frame boundaries and checksums.
  // Return UNKNOWN when neither adoption nor exclusion is proved.
  std::function<kj::Promise<WriterRecovery::Result>(WriteCheck)> inspect;
  // Check the retained registration, process generation and open, not
  // permission to take new writes. Keep the old writer closed throughout.
  std::function<bool(const WriteCheck&)> current;
};

// Keep the original ledger and its dependencies alive through settlement.
// Retry its same interrupted() check after cancellation or UNKNOWN.
// ADOPTED leaves the original reservation queued for delivery. A write
// already handed to the file worker has a separate FlushCheck.
kj::Promise<WriterRecovery::Outcome> reconcileWriterAdmission(
    OwnerWrites&, WriteCheck, WriterRestart);

// The owner loop services the socket asynchronously. The ledger and the
// original eligibility check outlive this call and any recovery it leaves
// behind. A successful LIVE reply can be followed by a local publication
// even after a fence. That settlement must reach the original ledger.
kj::Promise<void> serveWriterAdmission(kj::AsyncIoStream& socket, OwnerWrites& writes,
    const Database& database, std::function<bool()> current);

}  // namespace coworkerd::data
