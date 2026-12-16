#include "writer-admission.h"

namespace coworkerd::data {
namespace {
using namespace admission;

KernelWrite decode(const Packet& bytes) {
  size_t at = 3;
  auto get = [&](auto& value) {
    value = 0;
    for (size_t i = 0; i < sizeof(value); ++i)
      value |= static_cast<std::remove_reference_t<decltype(value)>>(bytes[at++]) << (8 * i);
  };
  KernelWrite offer;
  get(offer.attempt.open);
  get(offer.attempt.sequence);
  get(offer.pageSize);
  get(offer.previousPageCount);
  get(offer.finalPageCount);
  get(offer.firstFrame);
  get(offer.frameCount);
  get(offer.database.number);
  uint8_t alarm;
  uint64_t due;
  get(alarm);
  get(due);
  KJ_REQUIRE(alarm <= 1 && (alarm || !due), "invalid admission alarm");
  if (alarm) offer.alarmDueUnixMs = due;
  offer.database.object.namespaceId.assign(reinterpret_cast<const char*>(bytes.data() + at), 64);
  offer.database.object.objectId.assign(reinterpret_cast<const char*>(bytes.data() + at + 64), 64);
  return offer;
}

Answer refusal(Refusal reason) {
  if (reason == Refusal::OBJECT_SIZE) return Answer::OBJECT_SIZE;
  if (reason == Refusal::QUOTA) return Answer::QUOTA;
  return Answer::REFUSED;
}

class InterruptedAdmission final: public WriterRecovery {
public:
  explicit InterruptedAdmission(WriterRestart callbacks): callbacks(std::move(callbacks)) {}

  kj::Promise<void> excludeWriter(WriteCheck check) override {
    KJ_REQUIRE(bool(callbacks.exit) && callbacks.current, "missing writer exit barrier");
    auto receipt = co_await callbacks.exit(check);
    KJ_REQUIRE(receipt.check == check && current(check), "unrelated writer exit");
    if (receipt.unsent) {
      KJ_REQUIRE(check->disconnectedAfterGrant && *receipt.unsent == check->offer.attempt,
          "unrelated unsent WAL grant");
      unsent = true;
    }
  }

  kj::Promise<Result> inspect(WriteCheck check) override {
    if (unsent) return Result{check, Outcome::EXCLUDED};
    KJ_REQUIRE(bool(callbacks.inspect), "missing exclusive WAL inspection");
    return callbacks.inspect(std::move(check));
  }

  bool current(const WriteCheck& check) const override { return callbacks.current(check); }

private:
  WriterRestart callbacks;
  bool unsent = false;
};
}  // namespace

kj::Promise<WriterRecovery::Outcome> reconcileWriterAdmission(
    OwnerWrites& writes, WriteCheck check, WriterRestart restart) {
  InterruptedAdmission recovery(std::move(restart));
  co_return co_await writes.reconcile(std::move(check), recovery);
}

WriteCheck OwnerWrites::interrupted() {
  if (entries.empty() || entries.back().state != State::UNCERTAIN) return {};
  // Never allocate in settle(). The pending Change pins the position
  // until we decide the outcome, even after losing the writer channel.
  if (!check) {
    auto& base = history.current();
    check = std::make_shared<const InterruptedWrite>(
        InterruptedWrite{entries.back().offer, base.term, base.through, disconnectedAfterGrant});
  }
  return check;
}

kj::Promise<WriterRecovery::Outcome> OwnerWrites::reconcile(WriteCheck original, WriterRecovery& recovery) {
  KJ_REQUIRE(bool(original) && original == interrupted() && !recovering, "foreign or repeated WAL recovery");
  recovering = true;
  KJ_DEFER(recovering = false);
  co_await recovery.excludeWriter(original);
  auto proof = co_await recovery.inspect(original);
  auto& base = history.current();
  KJ_REQUIRE(proof.check == original && interrupted() == original && base.term == original->term &&
      base.database == original->offer.database && base.through == original->before &&
      recovery.current(original),
      "unrelated WAL recovery proof");
  using Outcome = WriterRecovery::Outcome;
  if (proof.outcome == Outcome::UNKNOWN) co_return Outcome::UNKNOWN;
  KJ_REQUIRE(proof.outcome == Outcome::EXCLUDED || proof.outcome == Outcome::ADOPTED);
  finish(proof.outcome == Outcome::ADOPTED);
  check.reset();
  co_return proof.outcome;
}

admission::Answer WriterAdmission::propose(KernelWrite offer, bool current) {
  using namespace admission;
  KJ_REQUIRE(!waiting, "overlapping WAL proposals");
  if (!current) return Answer::REFUSED;
  auto attempt = offer.attempt;
  if (auto denied = writes.propose(std::move(offer))) return refusal(*denied);
  waiting = attempt;
  exposed = checked = false;
  return Answer::ACCEPT;
}

admission::Answer WriterAdmission::answer(admission::Action action, WriteAttempt attempt, bool current) {
  using namespace admission;
  KJ_REQUIRE(waiting == attempt, "unrelated WAL admission reply");
  if (action == Action::LIVE) {
    KJ_REQUIRE(!checked, "repeated final WAL check");
    checked = true;
    exposed = current && writes.live(attempt);
    return exposed ? Answer::ACCEPT : Answer::REFUSED;
  }
  KJ_REQUIRE(action == Action::ROLLED_BACK || action == Action::RECOVERY_REQUIRED ||
      (action == Action::COMMITTED && exposed), "ungranted WAL publication");
  KJ_REQUIRE(writes.settle(attempt, action), "stale WAL settlement");
  waiting.reset();
  return Answer::ACCEPT;
}

void WriterAdmission::disconnect() noexcept {
  using admission::Action;
  if (waiting && writes.settle(*waiting, exposed ? Action::RECOVERY_REQUIRED : Action::ROLLED_BACK)) {
    writes.disconnectedAfterGrant = exposed;
  }
  waiting.reset();
}

kj::Promise<void> serveWriterAdmission(kj::AsyncIoStream& socket, OwnerWrites& writes,
    const Database& database, std::function<bool()> current) {
  using namespace admission;
  Packet original{};
  WriterAdmission gate(writes);
  for (;;) {
    Packet packet;
    auto n = co_await socket.tryRead(packet.data(), packet.size(), packet.size());
    if (!n) co_return;
    KJ_REQUIRE(n == packet.size() && packet[0] == VERSION && !packet[2], "invalid WAL admission packet");
    auto action = static_cast<Action>(packet[1]);
    auto answer = Answer::ACCEPT;
    if (action == Action::PROPOSE) {
      auto offer = decode(packet);
      KJ_REQUIRE(offer.database == database, "foreign database on writer socket");
      original = packet;
      answer = gate.propose(std::move(offer), current());
    } else {
      original[1] = packet[1];
      KJ_REQUIRE(original == packet, "unrelated WAL admission reply");
      answer = gate.answer(action, decode(packet).attempt, action == Action::LIVE && current());
    }
    packet[2] = static_cast<kj::byte>(answer);
    co_await socket.write(kj::arrayPtr(packet.data(), packet.size()));
    if (action == Action::RECOVERY_REQUIRED) co_return;
  }
}

}  // namespace coworkerd::data
