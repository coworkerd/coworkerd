#include "owner-delivery.h"
#include "append-transfer.h"

#include <capnp/message.h>
#include <kj/debug.h>

namespace coworkerd::data {

OwnerDelivery::OwnerDelivery(Database db, TermRecord owner, state::Bucket expected, Hooks hooks)
    : db(std::move(db)), owner(std::move(owner)), term{WRITE_GENERATION, this->owner.number},
      expected(std::move(expected)), hooks(std::move(hooks)) {
  KJ_REQUIRE(this->db.object.namespaceId == this->owner.shard.namespaceId &&
      this->hooks.resolve && this->hooks.current && this->hooks.submit && this->hooks.reply && this->hooks.retry);
  for (const auto& name: this->owner.partners) notices.emplace(name, Notice{});
}

void OwnerDelivery::taskFailed(kj::Exception&& error) {
  KJ_LOG(ERROR, error);
}

kj::Promise<PeerIdentity> OwnerDelivery::target(const std::string& partner) const {
  KJ_REQUIRE(notices.contains(partner), "unrecorded owner destination");
  auto peer = co_await hooks.resolve(partner);
  KJ_REQUIRE(peer.has_value() && peer->matches(expected, partner), "unverified owner destination");
  co_return std::move(*peer);
}

kj::Promise<void> OwnerDelivery::send(std::string partner, const Commit& commit, bool prefixInBucket) {
  KJ_REQUIRE(commit.database == db && commit.term == term && commit.shard == owner.shard.number &&
      commit.number && hooks.current(true), "obsolete owner send");
  // OwnerLog never changes an admitted commit. Share one immutable copy
  // across overlapping sends. No borrowed bytes survive cancellation.
  auto number = commit.number;
  auto& entry = copies[number];
  if (!entry.record) entry.record = std::make_shared<const Commit>(commit);
  ++entry.sends;
  KJ_DEFER({
    if (!--entry.sends) copies.erase(number);
  });
  auto peer = co_await target(partner);
  KJ_REQUIRE(hooks.current(true), "lost owner during partner lookup");
  auto reply = co_await hooks.submit(std::make_shared<const OwnerTransfer>(
      OwnerTransfer{owner, std::move(peer), OwnerTransfer::Append{entry.record, prefixInBucket}}));
  if (reply.kind == TransferReply::NONE) co_return;
  // Resume and cumulative confirmation can both cancel this very send.
  // Dispatch outside its promise, checking cancellation and the original
  // connection once more in the exact turn that delivers the answer.
  auto done = kj::newPromiseAndFulfiller<void>();
  tasks.add(kj::evalLater([this, partner = std::move(partner), reply = std::move(reply),
      done = kj::mv(done.fulfiller)]() mutable {
    if (!done->isWaiting()) return;
    if (done->rejectIfThrows([&] {
      KJ_REQUIRE(hooks.current(true) && reply.current(), "expired owner answer");
      capnp::MallocMessageBuilder message;
      auto pos = message.initRoot<rpc::Position>();
      writeDataPosition(pos, db, owner.shard.number, term, reply.through);
      hooks.reply(std::move(partner), reply.kind, pos);
    })) done->fulfill();
  }));
  co_await done.promise;
}

void OwnerDelivery::uploaded(std::string partner, const Database& scope, Term epoch, uint64_t through) {
  KJ_REQUIRE(db == scope && term == epoch && through && hooks.current(false), "unrelated owner prefix");
  auto& pending = notices.at(partner);
  pending.through = std::max(pending.through, through);
  if (!pending.running) tasks.add(notify(std::move(partner), pending));
}

kj::Promise<void> OwnerDelivery::notify(std::string partner, Notice& pending) {
  pending.running = true;
  KJ_DEFER(pending.running = false);
  // A notice carries no vote. Keep one worker per recorded partner
  // while consecutive publications advance its high water mark.
  while (hooks.current(false)) {
    auto through = pending.through;
    bool sent = false;
    try {
      auto peer = co_await target(partner);
      if (!hooks.current(false)) co_return;
      auto reply = co_await hooks.submit(std::make_shared<const OwnerTransfer>(OwnerTransfer{
          owner, std::move(peer), PartnerPosition{db, owner.shard.number, term, through}}));
      sent = reply.kind == TransferReply::NONE && reply.current();
    } catch (const kj::Exception&) {
      // A failed dial or lost notice must not block another partner.
    }
    if (sent) {
      if (pending.through == through) co_return;
    } else {
      if (!hooks.current(false)) co_return;
      co_await hooks.retry();
    }
  }
}

}  // namespace coworkerd::data
