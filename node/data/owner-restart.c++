#include "owner-restart.h"

namespace coworkerd::data {

OwnerRestart::OwnerRestart(NodeGrant& grant, BucketMembers& members, NodeClaim claim, NodeFinish transport,
    state::NodeDirectory& directory, state::NodeRegistration current,
    const VoluntaryDepartureController& admission, TermRecord old, std::optional<TermRecord> proposal, Work work,
    PartnerPolicy policy)
    : grant(grant), members(members), claim(std::move(claim)), transport(std::move(transport)),
      directory(directory), current(std::move(current)), admission(admission), old(std::move(old)),
      proposal(std::move(proposal)), work(std::move(work)), policy(policy),
      epoch(grant.node->peers.ticket(grant.local)),
      store(grant.terms({.live = [this] { return leaseValid(); }})) {
  const auto& prior = this->old;
  const auto& next = this->proposal;
  KJ_REQUIRE(prior.shard == grant.shard && prior.owner.nodeId == grant.local.nodeId &&
      prior.owner.nodeEpoch && prior.owner.nodeEpoch < grant.local.nodeEpoch &&
      prior.number && prior.number < UINT64_MAX && prior.partners.empty() && !prior.confirmations &&
      this->current.nodeId == grant.local.nodeId && this->current.epoch == grant.local.nodeEpoch,
      "unrelated owner return");
  if (next) {
    KJ_REQUIRE(next->shard == grant.shard && next->owner == grant.local && next->number == prior.number + 1 &&
        next->previousTerm == prior.number && next->previousOwner == prior.owner &&
        this->current.instance == next->instance, "unrelated restart proposal");
  }
  KJ_REQUIRE(bool(this->work.stop) && this->work.settle &&
      bool(this->work.hints) == bool(this->work.upload) &&
      this->claim.fenced && this->claim.revocations == grant.node->revocations, "incomplete owner return");
  if (next) this->claim.begin(*next);
}

std::optional<Member> OwnerRestart::selfMember() const { return grant.local; }
bool OwnerRestart::leaseValid() const { return !epoch.expired() && grant.live(); }

kj::Promise<bool> OwnerRestart::isRetired(std::string id) {
  KJ_REQUIRE(id == current.nodeId);
  auto verified = co_await directory.retired(id) || co_await members.retired(id);
  co_return grant.node->retirements.observe(id, verified);
}

kj::Promise<bool> OwnerRestart::namespaceActive(std::string id) {
  KJ_REQUIRE(id == old.shard.namespaceId);
  co_return co_await store.active(old.shard);
}

void OwnerRestart::stopConfirming(const TermRecord& term) {
  KJ_REQUIRE(term == old && leaseValid(), "lost returning owner");
  if (!stopped) {
    // Settlement on LOG requires positive evidence of the previous
    // writer's fence even on a new process with no surviving opening.
    Term prior{WRITE_GENERATION, old.number};
    previousWriter = claim.revocations->hold(old.shard, prior);
    work.stop(old);
    claim.revocations->revokeTerm(old.shard, prior);
    stopped = true;
  }
}

kj::Promise<void> OwnerRestart::publishHintsBeforeUpload(TermRecord term) {
  KJ_REQUIRE(term == old && stopped, "missing old owner fence");
  if (!holder) {
    co_await work.settle(old);
    KJ_REQUIRE(leaseValid(), "expired while settling old owner");
    frozen.emplace(co_await grant.handover(old));
    holder.emplace(directory, current, store, [this] { return leaseValid(); }, *frozen);
  }
  if (!work.hints) co_return;
  co_await holder->dispatch(old, Holder::Operation::UPLOAD, [this](TermRecord record) {
    KJ_REQUIRE(record == old, "different owner at hint dispatch");
    return work.hints(*holder, *frozen, std::move(record));
  });
}

kj::Promise<void> OwnerRestart::uploadAll(TermRecord term) {
  KJ_REQUIRE(term == old && holder && stopped, "missing old owner inventory");
  // Includes a fresh journal read for every held stream, including
  // already uploaded databases and permanently deleted facets.
  co_await holder->uploadAll(old, [this](TermRecord record) -> kj::Promise<void> {
    KJ_REQUIRE(record == old, "different owner at upload");
    if (work.upload) co_await work.upload(*holder, *frozen, std::move(record));
    RetainedPublisher publisher{grant, old, *frozen, work.policy, [this](auto send) {
      return holder->dispatch(old, Holder::Operation::UPLOAD,
          [this, send = std::move(send)](TermRecord verified) {
        KJ_REQUIRE(verified == old && leaseValid(), "different holder at publication");
        return send();
      });
    }, work.afterPut};
    co_await publisher.publishRoots(*grant.retainedOwners());
  });
}

kj::Promise<std::optional<TermRecord>> OwnerRestart::latest(Shard shard) {
  auto newest = co_await store.latest(shard);
  KJ_REQUIRE(newest.has_value() && (newest->number > old.number || *newest == old),
      "lost previous proposal");
  co_return newest;
}

kj::Promise<void> OwnerRestart::releasePrevious(Release release) {
  KJ_REQUIRE(holder.has_value() && release.shard == old.shard &&
      release.number == old.number && release.owner == old.owner, "wrong holder release");
  auto name = key(EpochKey{old.shard, old.number, EpochKey::RELEASED});
  auto body = encodeRelease(release, grant.node->peers.bucket().format);
  co_await holder->dispatch(old, Holder::Operation::RELEASE, [&](TermRecord record) -> kj::Promise<void> {
    KJ_REQUIRE(record == old && leaseValid(), "wrong owner at release dispatch");
    releasing = true;
    try {
      auto result = co_await grant.objects.createOnce(name, body);
      requireStorage(result.created || result.status == 409 || result.status == 412, "release rejected");
    } catch (const kj::Exception& e) {
      if (!isWriteOutcomeUnknown(e)) throw;
    }
    // In particular a conflict is not a receipt. Read the original
    // bytes even after losing the reply to a successful conditional PUT.
    auto response = co_await grant.objects.get(name);
    requireStorage(response.status == 200 && response.bytes == body, "unconfirmed holder release");
    KJ_REQUIRE(leaseValid(), "expired during holder release");
  });
}

kj::Promise<Takeover> OwnerRestart::acquire() {
  KJ_REQUIRE(proven && proposal.has_value() && leaseValid() && admission.mayOpenOrOwnShard(),
      "no authenticated sole-holder return");
  auto guarded = claim;
  guarded.fenced = [this](const TermRecord& next) {
    return next != proposal || !leaseValid() || !admission.mayOpenOrOwnShard() || claim.fenced(next);
  };
  co_return co_await grant.attempt(members, std::move(guarded), transport, *proposal, old.number, policy);
}

kj::Promise<std::optional<Takeover>> OwnerRestart::run() {
  KJ_REQUIRE(!running && leaseValid(), "overlapping or expired owner return");
  running = true;
  KJ_DEFER(running = false);
  co_await store.checkMarker();
  if (releasing && co_await store.release(old.shard, old.number)) co_return std::nullopt;

  if (proven && co_await store.latest(old.shard) == proposal) {
    // A lost answer to our own term PUT must not turn our exact retry
    // into a release to a foreign successor. Keep the original nonce.
    state::NodeRegistration before{old.owner.nodeId, old.instance, old.owner.nodeEpoch};
    KJ_REQUIRE(co_await directory.newest(current.nodeId) == current &&
        !(co_await isRetired(current.nodeId)) && co_await store.active(old.shard) &&
        !(co_await store.release(old.shard, old.number)) && directory.boundNodeId() == current.nodeId &&
        directory.recorded(before) && directory.recorded(current), "obsolete owner retry");
    co_return co_await acquire();
  }
  auto action = co_await recoverSoleHolder(*this, old);
  if (action == ReturnAction::RELEASED) co_return std::nullopt;
  KJ_REQUIRE(action == ReturnAction::REOPEN && proposal.has_value() && !releasing, "unresolved previous release");
  ProtectedReturn<Store> gate{directory, current, store, [this] { return leaseValid(); }, admission};
  std::optional<Takeover> result;
  co_await gate.propose(*proposal, [&](TermRecord next) -> kj::Promise<void> {
    KJ_REQUIRE(next == proposal);
    proven = true;
    result = co_await acquire();
  });
  co_return result;
}

}  // namespace coworkerd::data
