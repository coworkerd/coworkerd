#pragma once

#include "native-rpc-session.h"
#include "execution-budget-returns.h"
#include <capnp/serialize.h>
#include <cerrno>
#include <cstring>
#include <fcntl.h>
#include <list>
#include <map>
#include <mutex>
#include <unistd.h>
#include <utility>

namespace coworkerd {

// The frame that tells an ordinary process a tenant was deleted: the prefix
// that names the kind, the message's byte length, the message. Empty when
// the id does not fit the 64 words a process takes; a tenant id is shorter.
inline kj::Array<kj::byte> tenantGoneFrame(const std::string& tenant) {
  capnp::MallocMessageBuilder message;
  message.initRoot<v1::rpc::NativeTenantGone>().setTenant(kj::StringPtr(tenant.c_str(), tenant.size()));
  auto payload = capnp::messageToFlatArray(message);
  const uint64_t kind = v1::rpc::NATIVE_TENANT_GONE_CONTROL, size = payload.asBytes().size();
  if (tenant.empty() || size > 64 * sizeof(capnp::word)) return nullptr;
  auto frame = kj::heapArray<kj::byte>(sizeof(kind) + sizeof(size) + size);
  memcpy(frame.begin(), &kind, sizeof(kind));
  memcpy(frame.begin() + sizeof(kind), &size, sizeof(size));
  memcpy(frame.begin() + sizeof(kind) + sizeof(size), payload.asBytes().begin(), size);
  return frame;
}

// Owner-neutral parent-channel commands. Capabilities and the actual parent
// socket remain on CONTROL. Producers publish prepaid immutable frames and
// wake its descriptor; no event-loop promise or callback crosses owners.
class DurableParentControl final {
public:
  struct SqlFrame {
    uint64_t ticket;
    kj::Array<capnp::word> words;
    std::unique_ptr<NativeExecutionByteCredit> memory;
  };
  using Budget = std::shared_ptr<ExecutionBudgetReturns::Token>;
  DurableParentControl() {
    int fds[2]; KJ_SYSCALL(pipe(fds));
    readFd = fds[0]; writeFd = fds[1];
    KJ_ON_SCOPE_FAILURE(close(readFd); close(writeFd));
    for (int fd: {readFd, writeFd}) {
      KJ_SYSCALL(fcntl(fd, F_SETFD, FD_CLOEXEC));
      KJ_SYSCALL(fcntl(fd, F_SETFL, O_NONBLOCK));
    }
  }
  ~DurableParentControl() noexcept { closeWake(); }
  KJ_DISALLOW_COPY_AND_MOVE(DurableParentControl);

  int wakeDescriptor() const { return readFd; }
  // Drain BEFORE testing the queue, so a publication racing with the empty
  // check either leaves a frame to take or leaves the descriptor readable.
  void clearWake() {
    char bytes[128];
    for (;;) {
      const auto n = read(readFd, bytes, sizeof(bytes));
      if (n > 0 || (n < 0 && errno == EINTR)) continue;
      KJ_REQUIRE(n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK), "parent control wake pipe ended");
      return;
    }
  }
  bool isConnected() const { std::lock_guard lock(mutex); return connected; }
  uint64_t allocateTicket() {
    std::lock_guard lock(mutex);
    KJ_REQUIRE(connected && nextTicket != 0, "durable budget channel disconnected or ticket overflow");
    return nextTicket++;
  }
  // Only transferable, owner-neutral return tokens enter this table. Legacy
  // capability tokens stay in DurableBudgetRegistry's CONTROL-owned table.
  uint64_t retain(Budget budget, std::shared_ptr<NativeExecutionByteBudget> memory) {
    KJ_REQUIRE(budget != nullptr);
    auto charge = std::make_unique<NativeExecutionByteCredit>(std::move(memory),
        NativeExecutionBytes::ATTEMPT, sizeof(Returned) + 256);
    if (!charge->isAcquired())
      kj::throwRecoverableException(KJ_EXCEPTION(OVERLOADED, "durable budget transfer memory"));
    std::lock_guard lock(mutex);
    KJ_REQUIRE(connected && nextTicket != 0, "durable budget channel disconnected or ticket overflow");
    const auto ticket = nextTicket++;
    returns.emplace(ticket, Returned{std::move(budget), std::move(charge)});
    return ticket;
  }
  bool reserveSql(uint64_t ticket, const NativeExecutionAttempt& attempt,
      const std::shared_ptr<NativeExecutionByteBudget>& pool) {
    capnp::MallocMessageBuilder message;
    auto cancel = message.initRoot<v1::rpc::NativeSqlCancel>();
    cancel.setBudgetTicket(ticket); attempt.write(cancel.initAttempt());
    auto payload = capnp::messageToFlatArray(message);
    const uint64_t size = payload.asBytes().size();
    if (size > 512) return false;
    auto credit = std::make_unique<NativeExecutionByteCredit>(pool, NativeExecutionBytes::SQL_CANCEL,
        size + sizeof(size) + sizeof(SqlAttempt) + sizeof(SqlFrame) +
        attempt.endpoint.nodeIncarnation.size() + 256);
    if (!credit->isAcquired()) return false;
    auto buffer = kj::heapArray<capnp::word>(payload.size() + 1);
    memcpy(buffer.asBytes().begin(), &size, sizeof(size));
    memcpy(buffer.slice(1).asBytes().begin(), payload.asBytes().begin(), size);
    auto frame = std::make_shared<const SqlFrame>(SqlFrame{ticket, kj::mv(buffer), std::move(credit)});
    std::lock_guard lock(mutex);
    if (!connected) return false;
    KJ_REQUIRE(sql.emplace(ticket, SqlAttempt{attempt.endpoint, std::move(frame)}).second);
    return true;
  }
  void finish(uint64_t ticket) {
    // Return publishers and credits are destroyed after dropping the mutex.
    decltype(sql)::node_type oldSql;
    decltype(returns)::node_type oldReturn;
    { std::lock_guard lock(mutex); oldSql = sql.extract(ticket); oldReturn = returns.extract(ticket); }
  }
  // The parent return and the native ACK are read on different owners. Keep
  // prepaid SQL metadata until both have settled, so an early budget return
  // cannot turn a valid late ACK into a missing-registration failure.
  void returned(uint64_t ticket) {
    decltype(sql)::node_type oldSql;
    decltype(returns)::node_type oldReturn;
    { std::lock_guard lock(mutex);
      oldReturn = returns.extract(ticket);
      auto at = sql.find(ticket);
      if (at != sql.end()) {
        at->second.returned = true;
        if (at->second.receiptEnded) oldSql = sql.extract(at);
      }
    }
  }
  bool cancelSql(uint64_t ticket) {
    std::lock_guard lock(mutex);
    auto at = sql.find(ticket);
    return connected && at != sql.end() && cancel(at->second);
  }
  void acknowledgeSql(uint64_t ticket) {
    decltype(sql)::node_type oldSql;
    std::lock_guard lock(mutex);
    auto at = sql.find(ticket);
    KJ_REQUIRE(connected && at != sql.end(), "shared SQL cancellation registration was lost");
    auto& attempt = at->second;
    KJ_REQUIRE(!attempt.receiptEnded); attempt.acknowledged = attempt.receiptEnded = true;
    if (attempt.returned) oldSql = sql.extract(at);
    else if (attempt.canceled) queue(attempt);
  }
  void lostSqlReceipt(uint64_t ticket) {
    decltype(sql)::node_type oldSql;
    std::lock_guard lock(mutex);
    auto at = sql.find(ticket);
    if (at == sql.end()) return;
    at->second.receiptEnded = true;
    if (at->second.returned) oldSql = sql.extract(at);
  }
  void cancelSessionSql(const NativeExecutionEndpoint& endpoint) {
    std::lock_guard lock(mutex);
    if (!connected) return;
    for (auto& [ticket, attempt]: sql) if (attempt.endpoint == endpoint) cancel(attempt);
  }
  bool requestExecutionDrain() {
    std::lock_guard lock(mutex);
    if (!connected) return false;
    drainPending = true; wake(); return true;
  }
  bool takeDrain() {
    std::lock_guard lock(mutex);
    return std::exchange(drainPending, false);
  }
  std::shared_ptr<const SqlFrame> takeSql() {
    std::lock_guard lock(mutex);
    if (outgoing.empty()) return {};
    auto result = std::move(outgoing.front()); outgoing.pop_front(); return result;
  }
  void disconnect() {
    decltype(sql) oldSql;
    decltype(returns) oldReturns;
    decltype(outgoing) oldOutgoing;
    { std::lock_guard lock(mutex); connected = false; drainPending = false;
      oldSql.swap(sql); oldReturns.swap(returns); oldOutgoing.swap(outgoing);
      // CONTROL stops the writer and its observer before disconnecting. Other
      // owners test connected under this mutex before publishing a wake.
      closeWake(); }
  }
private:
  struct Returned { Budget budget; std::unique_ptr<NativeExecutionByteCredit> memory; };
  struct SqlAttempt {
    SqlAttempt(NativeExecutionEndpoint endpoint, std::shared_ptr<const SqlFrame> frame)
        : endpoint(std::move(endpoint)), frame(std::move(frame)) { unsent.push_back(this->frame); }
    NativeExecutionEndpoint endpoint;
    // The same charge also covers this table entry and its endpoint. A writer
    // finishing the frame cannot release it before the receipt and return.
    std::shared_ptr<const SqlFrame> frame;
    std::list<std::shared_ptr<const SqlFrame>> unsent;
    bool acknowledged = false, canceled = false, receiptEnded = false, returned = false;
  };
  bool cancel(SqlAttempt& attempt) {
    if (attempt.canceled || attempt.returned) return false;
    attempt.canceled = true;
    if (attempt.acknowledged) queue(attempt);
    return !attempt.acknowledged;
  }
  void queue(SqlAttempt& attempt) {
    outgoing.splice(outgoing.end(), attempt.unsent); wake();
  }
  void wake() {
    const char byte = 1;
    ssize_t n;
    do { n = write(writeFd, &byte, 1); } while (n < 0 && errno == EINTR);
    KJ_REQUIRE(n == 1 || (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)), "parent control wake failed");
  }
  void closeWake() noexcept {
    if (readFd >= 0) close(std::exchange(readFd, -1));
    if (writeFd >= 0) close(std::exchange(writeFd, -1));
  }
  mutable std::mutex mutex;
  int readFd = -1, writeFd = -1;
  bool connected = true, drainPending = false;
  uint64_t nextTicket = 1;
  std::map<uint64_t, Returned> returns;
  std::map<uint64_t, SqlAttempt> sql;
  std::list<std::shared_ptr<const SqlFrame>> outgoing;
};

}  // namespace coworkerd
