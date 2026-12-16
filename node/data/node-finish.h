#pragma once

#include "owner-delivery.h"
#include "partner-round.h"

namespace coworkerd::data {

// CONTROL owns the candidate, partner identities and all hint writes.
// Only LOG can touch RPC clients. Each first page starts a new reader.
struct NodeFinish {
  kj::Timer& timer;
  kj::Duration timeout;
  OwnerDelivery::Resolve resolve;
  // Same ordinary page size as the partner drain. Tests can force a
  // continuation and observe or drop the reply before CONTROL uses it.
  uint32_t localPageSize = 32;
  std::function<kj::Promise<void>(const PartnerPage&)> afterLocal = {};

  using Submit = std::function<kj::Promise<FinishReply>(std::shared_ptr<const FinishTransfer>)>;
  PartnerRound::Hooks bind(const TermRecord&, const state::Bucket&,
      std::function<bool(const TermRecord&)> current, PartnerRound::Local, Submit) const;
};

}  // namespace coworkerd::data
