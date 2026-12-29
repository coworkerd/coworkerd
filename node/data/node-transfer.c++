#include "node-sessions.h"

namespace coworkerd::data {

kj::Promise<TransferReply> NodeSessions::transfer(std::shared_ptr<const OwnerTransfer> request,
    TransferGate gate, std::function<bool()> held) const {
  KJ_REQUIRE(bool(request) && gate.current() && held() &&
      request->owner.owner == binding->local && request->owner.instance == binding->instance,
      "obsolete owner transfer");
  // The binding can go away during dial or between pieces. Nothing
  // below the first wait may use the NodeSessions object itself.
  std::weak_ptr<Binding> origin = binding;
  Member remote{request->target.registration.memberId, request->target.epoch};
  TransferReply reply;
  reply.registrations = gate.registrations;
  std::function<bool()> livePeer;
  auto current = [&](const TermRecord&, const Member& member) {
    return member == remote && gate.current() && held();
  };
  AppendSender sender(request->owner, binding->expected, {
    [&](std::string id) {
      KJ_REQUIRE(id == remote.nodeId);
      return open(origin, request->target, &reply.connection).then([&](DataSession peer) {
        livePeer = peer.current;
        return peer;
      });
    },
    current,
    [&](std::string, rpc::Position::Reader pos) {
      reply.kind = TransferReply::CONFIRMED;
      reply.through = pos.getCommit();
    },
    [&](std::string, rpc::Position::Reader pos) {
      reply.kind = TransferReply::RESUME;
      reply.through = pos.getCommit();
    },
    [&] { reply.diskFull = true; }
  });
  if (auto append = std::get_if<OwnerTransfer::Append>(&request->message)) {
    KJ_REQUIRE(bool(append->record));
    co_await sender.send(remote.nodeId, *append->record, append->prefixInBucket);
  } else {
    auto& prefix = std::get<PartnerPosition>(request->message);
    KJ_REQUIRE(prefix.shard == request->owner.shard.number, "unrelated upload notice");
    co_await sender.uploaded(remote.nodeId, prefix.database, prefix.term, prefix.through);
  }
  KJ_REQUIRE(current(request->owner, remote) && livePeer() && reply.current(), "expired transfer response");
  co_return reply;
}

}  // namespace coworkerd::data
