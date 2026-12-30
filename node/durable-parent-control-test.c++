#include "durable-parent-control.h"
#include <algorithm>
#include <future>
#include <poll.h>

namespace {
using namespace coworkerd;

void empty(const std::shared_ptr<NativeExecutionByteBudget>& memory) {
  KJ_REQUIRE(std::ranges::all_of(memory->snapshot(), [](auto value) { return value == 0; }));
}
NativeExecutionAttempt attempt(uint64_t owner) {
  return {{owner, "parent-control-test", 17, 2, 3, 1}, kj::str("sql-invocation"), 9};
}
bool readable(DurableParentControl& parent) {
  pollfd fd{parent.wakeDescriptor(), POLLIN, 0};
  KJ_REQUIRE(poll(&fd, 1, 0) >= 0);
  return (fd.revents & POLLIN) != 0;
}
void checkFrame(const DurableParentControl::SqlFrame& frame, uint64_t ticket,
    const NativeExecutionAttempt& expected) {
  KJ_REQUIRE(frame.ticket == ticket);
  uint64_t size;
  memcpy(&size, frame.words.asBytes().begin(), sizeof(size));
  KJ_REQUIRE(size == frame.words.slice(1).asBytes().size());
  capnp::FlatArrayMessageReader reader(frame.words.slice(1));
  auto message = reader.getRoot<v1::rpc::NativeSqlCancel>();
  KJ_REQUIRE(message.getBudgetTicket() == ticket && expected.matches(message.getAttempt()));
}

void sqlCancellation() {
  auto memory = std::make_shared<NativeExecutionByteBudget>(1 << 20);
  DurableParentControl parent;
  auto first = attempt(1), other = attempt(2);
  const auto a = parent.allocateTicket(), b = parent.allocateTicket();
  KJ_REQUIRE(parent.reserveSql(a, first, memory) && parent.reserveSql(b, other, memory));
  // Session incarnations are local to each receiving owner. Losing one of two
  // identically numbered sessions must not cancel the other's SQL request.
  parent.acknowledgeSql(b);
  parent.cancelSessionSql(first.endpoint);
  KJ_REQUIRE(!parent.takeSql() && !readable(parent));
  parent.acknowledgeSql(a);
  KJ_REQUIRE(readable(parent));
  parent.clearWake();
  auto frame = parent.takeSql();
  KJ_REQUIRE(frame != nullptr); checkFrame(*frame, a, first);
  KJ_REQUIRE(!parent.takeSql() && !parent.cancelSql(a) && !readable(parent));
  parent.finish(a);
  // The writer retains both the frame and its charge through partial writes.
  KJ_REQUIRE(memory->snapshot()[static_cast<size_t>(NativeExecutionBytes::SQL_CANCEL)] > 0);
  frame.reset();
  KJ_REQUIRE(!parent.cancelSql(b));  // Already ACKed: parent channel only.
  frame = parent.takeSql();
  KJ_REQUIRE(frame != nullptr); checkFrame(*frame, b, other);
  parent.finish(b); frame.reset(); empty(memory);

  const auto c = parent.allocateTicket();
  KJ_REQUIRE(parent.reserveSql(c, first, memory));
  KJ_REQUIRE(parent.cancelSql(c) && !parent.cancelSql(c) && !parent.takeSql());
  parent.acknowledgeSql(c);
  frame = parent.takeSql();
  KJ_REQUIRE(frame != nullptr); checkFrame(*frame, c, first);
  parent.disconnect(); frame.reset(); empty(memory);
  KJ_REQUIRE(!parent.requestExecutionDrain() && !parent.reserveSql(99, first, memory));
  empty(memory);
  auto denied = std::make_shared<NativeExecutionByteBudget>(1);
  DurableParentControl live;
  KJ_REQUIRE(!live.reserveSql(1, first, denied)); empty(denied);

  // CONTROL can consume the child's parent return while the receiving loop's
  // ACK is held. An answered or lost late receipt still releases all metadata.
  for (bool lost: {false, true}) {
    const auto ticket = live.allocateTicket();
    KJ_REQUIRE(live.reserveSql(ticket, first, memory));
    KJ_REQUIRE(live.cancelSql(ticket));
    live.returned(ticket);
    KJ_REQUIRE(!live.cancelSql(ticket) && !live.takeSql());
    if (lost) live.lostSqlReceipt(ticket);
    else live.acknowledgeSql(ticket);
    KJ_REQUIRE(!live.takeSql()); empty(memory);
  }
  const auto lost = live.allocateTicket();
  KJ_REQUIRE(live.reserveSql(lost, first, memory));
  live.lostSqlReceipt(lost);
  live.returned(lost); empty(memory);

  const auto written = live.allocateTicket();
  KJ_REQUIRE(live.reserveSql(written, first, memory));
  const auto charged = memory->snapshot();
  live.acknowledgeSql(written);
  KJ_REQUIRE(!live.cancelSql(written));
  frame = live.takeSql();
  KJ_REQUIRE(frame != nullptr); checkFrame(*frame, written, first);
  frame.reset();  // The parent writer finished before the child's budget return.
  KJ_REQUIRE(memory->snapshot() == charged,
      "the registered endpoint and table entry remain charged after the write");
  live.returned(written); empty(memory);
}

void budgetReturns() {
  auto memory = std::make_shared<NativeExecutionByteBudget>(1 << 20);
  ExecutionBudgetReturns returns(memory);
  DurableParentControl parent;
  auto reserved = returns.reserve("retained-across-retry", 1, 2, 3);
  KJ_REQUIRE(reserved.has_value());
  auto token = std::make_shared<ExecutionBudgetReturns::Token>(std::move(*reserved));
  auto denied = std::make_shared<NativeExecutionByteBudget>(1);
  auto shortage = kj::runCatchingExceptions([&] { parent.retain(token, denied); });
  KJ_REQUIRE(shortage != kj::none && KJ_ASSERT_NONNULL(shortage).getType() == kj::Exception::Type::OVERLOADED);
  empty(denied);
  KJ_REQUIRE(!returns.take(), "capacity refusal must not prematurely return the caller's budget");
  const auto legacy = parent.allocateTicket();
  auto ids = std::async(std::launch::async, [&] {
    const auto a = parent.retain(token, memory), b = parent.retain(token, memory);
    return std::pair(a, b);
  }).get();
  KJ_REQUIRE(legacy != ids.first && ids.first != ids.second);
  token.reset();
  parent.finish(ids.first);
  KJ_REQUIRE(!returns.take());
  std::async(std::launch::async, [&] { parent.finish(ids.second); }).get();
  auto returned = returns.take();
  KJ_REQUIRE(returned.has_value() && returned->invocation == "retained-across-retry" && !returns.take());
  parent.finish(ids.second); empty(memory);

  reserved = returns.reserve("disconnected", 4, 5, 6);
  token = std::make_shared<ExecutionBudgetReturns::Token>(std::move(*reserved));
  parent.retain(token, memory); token.reset();
  std::async(std::launch::async, [&] { parent.disconnect(); }).get();
  returned = returns.take();
  KJ_REQUIRE(returned.has_value() && returned->invocation == "disconnected" && !returns.take());
  empty(memory);
}

void wakePublication() {
  DurableParentControl parent;
  // Saturating the nonblocking wake pipe must coalesce wakes, never block a
  // producer or lose the pending command. No new allocation is needed here.
  std::async(std::launch::async, [&] {
    for (unsigned i = 0; i < 100000; ++i) KJ_REQUIRE(parent.requestExecutionDrain());
  }).get();
  KJ_REQUIRE(readable(parent)); parent.clearWake();
  KJ_REQUIRE(parent.takeDrain() && !parent.takeDrain() && !readable(parent));
  // Publication after the consumer cleared the descriptor remains visible.
  std::async(std::launch::async, [&] { KJ_REQUIRE(parent.requestExecutionDrain()); }).get();
  KJ_REQUIRE(parent.takeDrain() && readable(parent));
  parent.clearWake(); KJ_REQUIRE(!readable(parent));
}
void disconnectedWake() {
  DurableParentControl retired;
  const int readFd = retired.wakeDescriptor();
  int witness;
  KJ_SYSCALL(witness = dup(readFd));
  KJ_DEFER(close(witness));
  retired.disconnect();
  KJ_REQUIRE(retired.wakeDescriptor() == -1 && fcntl(readFd, F_GETFD) == -1 && errno == EBADF);
  char byte;
  KJ_REQUIRE(read(witness, &byte, 1) == 0,
      "all wake writers close even while the retired control remains retained");
  DurableParentControl replacement;
  retired.disconnect();
  KJ_REQUIRE(!retired.requestExecutionDrain() && replacement.requestExecutionDrain());
  KJ_REQUIRE(readable(replacement), "repeated retirement cannot close a reused descriptor");
}
void tenantGone() {
  const auto frame = tenantGoneFrame("acme");
  uint64_t kind, size;
  KJ_REQUIRE(frame.size() > sizeof(kind) + sizeof(size));
  memcpy(&kind, frame.begin(), sizeof(kind));
  memcpy(&size, frame.begin() + sizeof(kind), sizeof(size));
  // No message has a length of one or of zero, the two prefixes that are commands themselves.
  KJ_REQUIRE(kind == v1::rpc::NATIVE_TENANT_GONE_CONTROL && kind == 1 && v1::rpc::NATIVE_EXECUTION_DRAIN_CONTROL == 0);
  KJ_REQUIRE(size == frame.size() - sizeof(kind) - sizeof(size) && size % sizeof(capnp::word) == 0 &&
      size <= 64 * sizeof(capnp::word));
  auto words = kj::heapArray<capnp::word>(size / sizeof(capnp::word));
  memcpy(words.asBytes().begin(), frame.begin() + sizeof(kind) + sizeof(size), size);
  capnp::FlatArrayMessageReader reader(words);
  KJ_REQUIRE(reader.getRoot<v1::rpc::NativeTenantGone>().getTenant() == "acme");
  // The longest id a tenant can have fits; nothing is sent for no id or for more than a process takes.
  KJ_REQUIRE(tenantGoneFrame(std::string(63, 'a')).size() != 0);
  KJ_REQUIRE(tenantGoneFrame("").size() == 0 && tenantGoneFrame(std::string(600, 'a')).size() == 0);
}
}

int main() { sqlCancellation(); budgetReturns(); wakePublication(); disconnectedWake(); tenantGone(); }
