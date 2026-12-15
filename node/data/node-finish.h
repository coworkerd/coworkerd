#pragma once

#include "owner-delivery.h"
#include "partner-round.h"

namespace coworkerd::data {

// CONTROL owns the candidate, partner identities and all hint writes.
// Only LOG can touch RPC clients. Each first page starts a new reader.
struct NodeFinish {
  kj::Timer& timer;
  kj::Duration timeout;
  PartnerRound::Local local;
  OwnerDelivery::Resolve resolve;

  using Submit = std::function<kj::Promise<FinishReply>(std::shared_ptr<const FinishTransfer>)>;
  PartnerRound::Hooks bind(const TermRecord&, const state::Bucket&,
      std::function<bool(const TermRecord&)> current, Submit) const;
};

}  // namespace coworkerd::data
