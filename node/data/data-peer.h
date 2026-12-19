#pragma once

#include "append-transfer.h"
#include "rpc-clock.h"

#include <algorithm>

namespace coworkerd::data {

// Copied across the log/control boundary. Resolve a TermStore for this
// namespace and shard, then verify on the control loop before fencing.
struct FinishRequest {
  Shard shard;
  Term previous;
  Member sender;
  std::string instance, partner;

  // Sender identity belongs to session admission only. The requesting
  // node need not be the eventual winner, or present in a shard view.
  template <class Store>
  kj::Promise<bool> verify(Store& store) const {
    if (previous.generation != WRITE_GENERATION || !previous.number || previous.number > UINT32_MAX ||
        !(co_await store.active(shard))) co_return false;
    co_await store.checkMarker();
    auto old = co_await store.record(shard, previous.number);
    co_return std::ranges::find(old.partners, partner) != old.partners.end() &&
        (co_await store.ended(shard, previous.number)) &&
        !(co_await store.declaredLost(partner)) && (co_await store.active(shard));
  }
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

// A connection can serve a takeover on the log loop itself or dispatch
// the owned request to the node. Both paths validate the original sender
// and both scopes before authorizing a fence. No RPC reader escapes.
class FinishReceiver: public rpc::DataPeer::Server {
public:
  explicit FinishReceiver(DataConnection);
  void disconnect() { live.reset(); }
  kj::Promise<void> finishTerm(FinishTermContext) final;

protected:
  DataConnection binding;
  bool current() const { return live && binding.current(); }
  std::weak_ptr<const uint8_t> connection() const { return live; }
  Member remote() const { return {binding.remote.registration.memberId, binding.remote.epoch}; }
  bool accepts(rpc::Sender::Reader) const;

private:
  std::shared_ptr<const uint8_t> live = std::make_shared<const uint8_t>(0);
  kj::Promise<void> keepAlive(KeepAliveContext) final;
  virtual kj::Promise<PartnerPage> readPage(FinishRequest, std::string cursor, uint32_t limit) = 0;
};

// Serve the existing durable-log CONNECT stream on its own event loop.
// Close this promise before destroying the partner log. Dropping the
// session abandons incomplete inputs, not disk work already admitted.
kj::Promise<void> serveDataPeer(kj::AsyncIoStream&, RpcMessageCounts&, PartnerLog&, DataConnection);

}  // namespace coworkerd::data
