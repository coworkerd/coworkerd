#pragma once

#include "data-hooks.h"
#include "data-peer.h"

namespace coworkerd::data {

class NamespaceRevocations;

// Construct on CONTROL for one authenticated peer connection. Resolve
// each shard through dispatch. Keep admission tied to both original
// member registrations, even if a replacement has identical fields.
class NodeFinishReceiver: public FinishReceiver {
public:
  NodeFinishReceiver(DurableLogPort&, DurableShards&, std::string localInstance,
      std::shared_ptr<NamespaceRevocations>, DataConnection);

protected:
  kj::Promise<PartnerPage> readPage(FinishRequest, std::string cursor, uint32_t limit) override;

private:
  DurableShards& shards;
  std::string instance;
  std::shared_ptr<NamespaceRevocations> registry;
  SessionStart start;
  PeerRegistrations::Pair registrations;
};

}  // namespace coworkerd::data
