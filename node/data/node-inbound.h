#pragma once

#include "data-hooks.h"
#include "data-peer.h"

namespace coworkerd::data {

class NamespaceRevocations;

// An owned message from the signed session on LOG. The registration
// and socket lifetimes are only observed, never extended by the mailbox.
struct IncomingPage {
  SessionStart start;
  std::string instance;
  PeerIdentity remote;
  PeerRegistrations::Pair registrations;
  std::weak_ptr<const uint8_t> socket;
  FinishRequest request;
  std::string cursor;
  uint32_t limit;
};

struct IncomingStop {
  SessionStart start;
  PeerIdentity sender;
  PeerRegistrations::Pair registrations;
  std::weak_ptr<const uint8_t> socket;
  std::optional<uint64_t> restartBy;
};

struct IncomingWrite {
  SessionStart start;
  PeerIdentity sender;
  std::string instance;
  PeerRegistrations::Pair registrations;
  std::weak_ptr<const uint8_t> socket;
  PartnerPosition position;
  bool notice;
};

// Construct on CONTROL for one authenticated peer connection. Resolve
// each shard through dispatch. Keep admission tied to both original
// member registrations, even if a replacement has identical fields.
class NodeFinishReceiver: public FinishReceiver {
public:
  NodeFinishReceiver(DurableLogPort&, DurableShards&, std::string localInstance,
      std::shared_ptr<NamespaceRevocations>, DataConnection);

  static kj::Promise<PartnerPage> relay(DurableLogPort&, IncomingPage);
  static bool admitted(DurableLogPort&, const IncomingWrite&);
  static kj::Promise<void> stopping(DurableLogPort&, IncomingStop);
  static kj::Promise<PartnerAuthority> authorizeWrite(DurableLogPort&, IncomingWrite);

protected:
  kj::Promise<PartnerPage> readPage(FinishRequest, std::string cursor, uint32_t limit) override;

private:
  // The complete verification of an append or a coverage notice against
  // the store, and what it read.
  struct VerifiedWrite;
  static kj::Promise<VerifiedWrite> verifyWrite(DurableLogPort&, IncomingWrite);
  static kj::Promise<PartnerPage> verify(DurableShards&, std::shared_ptr<NamespaceRevocations>,
      IncomingPage, std::function<bool()> connected);
  DurableShards& shards;
  std::string instance;
  std::shared_ptr<NamespaceRevocations> registry;
  SessionStart start;
  PeerRegistrations::Pair registrations;
};

}  // namespace coworkerd::data
