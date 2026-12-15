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
  static std::shared_ptr<NodePartners> bind(NodeGrant&, BucketMembers&, TermChecks,
      PartnerLinks&, LeavingIO&, std::function<void(const PartnerLinks::Refresh::Visit&)> streams);
  KJ_DISALLOW_COPY_AND_MOVE(NodePartners);

  // Feed complete bucket views into the same connection tracker. Call
  // growth synchronously from the tracker's reconsideration callback.
  kj::Promise<void> refresh();
  PartnerGrowth growth();
  std::optional<TermRecord> propose(std::string nonce, uint64_t now);
  kj::Promise<Takeover> change();
  bool active() const;

private:
  NodePartners(NodeGrant&, std::shared_ptr<OpenedShard>, BucketMembers&, TermChecks,
      PartnerLinks&, LeavingIO&, PartnerLinks::Refresh);
  BucketTerms<ObjectStore, TermCodecs> store();

  std::unique_ptr<NodeGrant> grant;
  std::shared_ptr<OpenedShard> held;
  TermRecord original;
  BucketMembers& members;
  TermChecks checks;
  PartnerLinks& links;
  PartnerSwitch transition;
  std::optional<PartnerSwitch::Proposal> pending;
  bool refreshing = false, changing = false;
};

}  // namespace coworkerd::data
