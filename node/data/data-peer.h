#pragma once

#include "append-transfer.h"
#include "rpc-clock.h"

namespace coworkerd::data {

// Copied across the log/control boundary. Resolve a TermStore for this
// namespace and shard, then verify on the control loop before fencing.
struct FinishRequest {
  Shard shard;
  Term previous, successor;
  Member sender;
  std::string instance, partner;

  kj::Promise<bool> verify(TermStore&) const;
};

// One binding per authenticated connection. Identity and generation come
// from the admitted node's registration. Never adopt them from an RPC.
struct DataConnection {
  state::Bucket expected;
  Member local;
  PeerIdentity remote;
  std::string instance;
  AppendGenerations generations;
  uint32_t pageSize;
  // Local lease, absence of retirement and both original session epochs.
  std::function<bool()> current;
  std::function<bool(const PartnerPosition&)> accepts;
  std::function<uint64_t()> nowMs;
  std::function<kj::Promise<bool>(FinishRequest)> authorize;
  std::function<void(Member, std::optional<uint64_t>)> stopping;
  std::function<void()> ping;
};

// Serve the existing durable-log CONNECT stream on its own event loop.
// Close this promise before destroying the partner log. Dropping the
// session abandons incomplete inputs, not disk work already admitted.
kj::Promise<void> serveDataPeer(kj::AsyncIoStream&, RpcMessageCounts&, PartnerLog&, DataConnection);

}  // namespace coworkerd::data
