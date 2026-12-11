#pragma once

#include "native-rpc-session.h"
#include <capnp/serialize.h>
#include <cstring>
#include <list>
#include <map>

namespace coworkerd {

// Control-loop parent-channel accounting for the durable transport only.
struct DurableBudgetRegistry {
  struct SqlFrame {
    SqlFrame(uint64_t ticket, kj::Array<capnp::word> words, kj::Own<NativeExecutionByteCredit> memory)
        : ticket(ticket), words(kj::mv(words)), memory(kj::mv(memory)) {}
    uint64_t ticket;
    kj::Array<capnp::word> words;
    kj::Own<NativeExecutionByteCredit> memory;
  };

  struct SqlAttempt {
    SqlAttempt(uint64_t session, std::shared_ptr<SqlFrame> frame)
        : session(session), frame(std::move(frame)) {
      unsent.push_back(this->frame);
    }
    uint64_t session;
    std::shared_ptr<SqlFrame> frame;
    std::list<std::shared_ptr<SqlFrame>> unsent;
    bool acknowledged = false;
    bool canceled = false;
  };

  bool reserveSql(uint64_t ticket, const NativeExecutionAttempt& attempt,
      const std::shared_ptr<NativeExecutionByteBudget>& pool) {
    capnp::MallocMessageBuilder message;
    auto cancel = message.initRoot<v1::rpc::NativeSqlCancel>();
    cancel.setBudgetTicket(ticket);
    attempt.write(cancel.initAttempt());
    auto payload = capnp::messageToFlatArray(message);
    const uint64_t size = payload.asBytes().size();
    if (size > 512) return false;
    constexpr size_t FRAME_METADATA = 192;
    const size_t charge = size + sizeof(size) + FRAME_METADATA + sizeof(NativeExecutionByteCredit);
    // Reserve before issuing the Open. Cancellation then needs no fresh
    // memory, even if the node has reached its limit by the time it cancels.
    auto credit = kj::heap<NativeExecutionByteCredit>(pool, NativeExecutionBytes::SQL_CANCEL, charge);
    if (!credit->isAcquired()) return false;
    auto buffer = kj::heapArray<capnp::word>(payload.size() + 1);
    memcpy(buffer.asBytes().begin(), &size, sizeof(size));
    memcpy(buffer.slice(1).asBytes().begin(), payload.asBytes().begin(), size);
    auto frame = std::make_shared<SqlFrame>(ticket, kj::mv(buffer), kj::mv(credit));
    KJ_ASSERT(sqlAttempts.emplace(ticket, SqlAttempt{attempt.endpoint.sessionIncarnation, std::move(frame)}).second);
    return true;
  }

  void finish(uint64_t ticket) {
    sqlAttempts.erase(ticket);
    tokens.erase(ticket);
  }

  // A pre-ack cancel is also sent in order on the RPC session. Once the
  // acknowledgement arrives the parent channel can reach the registered bit.
  bool cancelSql(uint64_t ticket) {
    auto at = sqlAttempts.find(ticket);
    if (!connected || at == sqlAttempts.end() || at->second.canceled) return false;
    auto& attempt = at->second;
    attempt.canceled = true;
    if (attempt.acknowledged) queueSql(attempt);
    return !attempt.acknowledged;
  }

  void acknowledgeSql(uint64_t ticket) {
    auto at = sqlAttempts.find(ticket);
    KJ_REQUIRE(connected && at != sqlAttempts.end(), "shared SQL cancellation registration was lost");
    auto& attempt = at->second;
    KJ_ASSERT(!attempt.acknowledged);
    attempt.acknowledged = true;
    if (attempt.canceled) queueSql(attempt);
  }

  void cancelSessionSql(uint64_t session) {
    for (auto& [ticket, attempt]: sqlAttempts) {
      if (attempt.session == session) cancelSql(ticket);
    }
  }

  void queueSql(SqlAttempt& attempt) {
    sqlOutgoing.splice(sqlOutgoing.end(), attempt.unsent);
    wakeControlWriter();
  }

  bool requestExecutionDrain() {
    if (!connected) return false;
    drainPending = true;
    wakeControlWriter();
    return true;
  }

  void wakeControlWriter() {
    KJ_IF_SOME(wake, controlWake) {
      if (wake->isWaiting()) wake->fulfill();
    }
  }

  void disconnect() {
    connected = false;
    sqlAttempts.clear();
    sqlOutgoing.clear();
    tokens.clear();
  }

  uint64_t nextTicket = 1;
  bool connected = true;
  bool drainPending = false;
  std::map<uint64_t, capnp::Capability::Client> tokens;
  std::map<uint64_t, SqlAttempt> sqlAttempts;
  std::list<std::shared_ptr<SqlFrame>> sqlOutgoing;
  kj::Maybe<kj::Own<kj::PromiseFulfiller<void>>> controlWake;
};

}  // namespace coworkerd
