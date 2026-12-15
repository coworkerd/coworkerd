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
  offer.database.object.namespaceId.assign(reinterpret_cast<const char*>(bytes.data() + at), 64);
  offer.database.object.objectId.assign(reinterpret_cast<const char*>(bytes.data() + at + 64), 64);
  return offer;
}

Answer refusal(Refusal reason) {
  if (reason == Refusal::OBJECT_SIZE) return Answer::OBJECT_SIZE;
  if (reason == Refusal::QUOTA) return Answer::QUOTA;
  return Answer::REFUSED;
}
}  // namespace

kj::Promise<void> serveWriterAdmission(kj::AsyncIoStream& socket, OwnerWrites& writes,
    const Database& database, std::function<bool()> current) {
  using namespace admission;
  std::optional<WriteAttempt> pending;
  Packet original{};
  bool exposed = false, checked = false;
  KJ_DEFER({
    // Before a live grant the writer cannot have published. Once a grant
    // could have arrived, only exclusive recovery can decide the outcome.
    if (pending) writes.settle(*pending, exposed ? Action::RECOVERY_REQUIRED : Action::ROLLED_BACK);
  });
  for (;;) {
    Packet packet;
    auto n = co_await socket.tryRead(packet.data(), packet.size(), packet.size());
    if (!n) co_return;
    KJ_REQUIRE(n == packet.size() && packet[0] == VERSION && !packet[2], "invalid WAL admission packet");
    auto action = static_cast<Action>(packet[1]);
    auto answer = Answer::ACCEPT;
    if (action == Action::PROPOSE) {
      KJ_REQUIRE(!pending, "overlapping WAL proposals");
      auto offer = decode(packet);
      KJ_REQUIRE(offer.database == database, "foreign database on writer socket");
      if (!current()) answer = Answer::REFUSED;
      else if (auto denied = writes.propose(offer)) answer = refusal(*denied);
      else {
        original = packet;
        pending = offer.attempt;
        exposed = checked = false;
      }
    } else {
      original[1] = packet[1];
      KJ_REQUIRE(pending.has_value() && original == packet, "unrelated WAL admission reply");
      if (action == Action::LIVE) {
        KJ_REQUIRE(!checked, "repeated final WAL check");
        checked = true;
        exposed = current() && writes.live(*pending);
        if (!exposed) answer = Answer::REFUSED;
      } else {
        KJ_REQUIRE(action == Action::ROLLED_BACK || action == Action::RECOVERY_REQUIRED ||
            (action == Action::COMMITTED && exposed), "ungranted WAL publication");
        KJ_REQUIRE(writes.settle(*pending, action), "stale WAL settlement");
        pending.reset();
      }
    }
    packet[2] = static_cast<kj::byte>(answer);
    co_await socket.write(kj::arrayPtr(packet.data(), packet.size()));
    if (action == Action::RECOVERY_REQUIRED) co_return;
  }
}

}  // namespace coworkerd::data
