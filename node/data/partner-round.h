#pragma once

#include "peer-identity.h"
#include "terms.h"
#include "peer-messages.capnp.h"

#include <kj/timer.h>

namespace coworkerd::data {

struct FinishPeer {
  PeerIdentity identity;
  rpc::DataPeer::Client client;
};

// docs/durable-data-format.md §§6.3, 11. One attempt to take a shard.
// TermPartners walks the last OPEN term's recorded partners, awaits the
// hint sink between pages and counts complete answers. This transport
// supplies one page at a time. It never requests database contents.
class PartnerRound {
public:
  struct Hooks {
    // The candidate still belongs to this membership epoch, its namespace
    // is active and the attempt has not been superseded. It is not OPEN yet.
    std::function<bool(const TermRecord&)> current;
    // Bind to the local PartnerLog::finish with the configured page size.
    std::function<kj::Promise<PartnerPage>(Shard, Term, Term, std::string)> local;
    // The authenticated peer at its current epoch in this cluster.
    std::function<kj::Promise<FinishPeer>(std::string)> connect;
  };

  PartnerRound(TermRecord successor, state::Bucket expected, uint32_t shardCount,
      kj::Timer&, kj::Duration peerTimeout, Hooks);
  // Calls are sequential. An unavailable partner returns no page. A new
  // round starts from the beginning, even after a partial answer.
  kj::Promise<std::optional<PartnerPage>> finishPage(
      std::string nodeId, Shard, Term previous, Term next, std::string cursor);

private:
  struct Continuation {
    std::string nodeId, cursor;
    Term previous;
    std::optional<FinishPeer> peer;
  };
  TermRecord successor;
  state::Bucket expected;
  uint32_t shardCount;
  kj::Timer& timer;
  kj::Duration peerTimeout;
  Hooks hooks;
  std::optional<Continuation> continuation;
};

}  // namespace coworkerd::data
