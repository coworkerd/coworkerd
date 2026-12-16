#pragma once

#include "node-grant.h"
#include "partner-switch.h"

namespace coworkerd::data {

// One CONTROL binding per verified OPEN. The service retains the binding,
// membership reader, connection history and drain worker across attempts.
// A lost reply retains the proposal. A new serving grant is published
// only after the term module returned OPEN and the namespace was pinned.
class NodePartners {
public:
  static std::shared_ptr<NodePartners> bind(NodeGrant&, BucketMembers&, NodeClaim,
      PartnerLinks&, LeavingIO&, std::function<void(const PartnerLinks::Refresh::Visit&)> streams);
  KJ_DISALLOW_COPY_AND_MOVE(NodePartners);

  // The same tracker reports every membership and connection decision
  // synchronously, before scheduling the asynchronous partner change.
  kj::Promise<void> refresh();
  std::optional<PartnerShortfall> reportFor(const Database&) const;
  std::optional<OpenDataState> snapshot() const {
    if (!active()) return {};
    return coverage.snapshot();
  }
  std::optional<TermRecord> propose(std::string nonce, uint64_t now);
  kj::Promise<Takeover> change();
  bool active() const;

private:
  NodePartners(NodeGrant&, std::shared_ptr<OpenedShard>, BucketMembers&, NodeClaim,
      PartnerLinks&, LeavingIO&, PartnerLinks::Refresh);
  BucketTerms<ObjectStore, TermCodecs> store();
  void stepBack();

  std::unique_ptr<NodeGrant> grant;
  std::shared_ptr<OpenedShard> held;
  TermRecord original;
  BucketMembers& members;
  NodeClaim claim;
  PartnerLinks& links;
  PartnerSwitch transition;
  PartnerCoverage coverage;
  std::optional<PartnerSwitch::Proposal> pending;
  PartnerDispatch dispatch;
  bool refreshing = false, changing = false;
};

}  // namespace coworkerd::data
