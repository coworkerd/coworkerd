#pragma once

#include "partner-log.h"
#include "peer-events.h"
#include "peer-identity.h"
#include "peer-registration.h"

namespace coworkerd::data {

// CONTROL owns the original send and its registration. The log loop
// may retain immutable frames while a cancellation crosses the mailbox.
// It must never extend the lifetime of a send or either registration.
struct OwnerTransfer {
  TermRecord owner;
  PeerIdentity target;
  struct Append {
    std::shared_ptr<const Commit> record;
    bool prefixInBucket;
  };
  std::variant<Append, PartnerPosition> message;
};

// Only LOG holds the live socket. CONTROL must present its original
// weak token when asking for another page, even within one epoch.
struct FinishLink {
  std::weak_ptr<const PeerEvent> connection;
  PeerRegistrations::Pair registrations;
  bool current() const { return !connection.expired() && registrations.current(); }
};

struct FinishTransfer {
  TermRecord successor;
  PeerIdentity target;
  Term previous;
  std::string cursor;
  std::optional<FinishLink> prior;
};

struct FinishReply {
  PartnerPage page;
  FinishLink link;
};

struct TransferGate {
  std::weak_ptr<const Member> epoch;
  PeerRegistrations::Pair registrations;
  std::weak_ptr<const uint8_t> attempt;
  bool current() const {
    return !epoch.expired() && registrations.current() && !attempt.expired();
  }
};

// AppendSender verified the complete reply against this attempt's
// immutable stream. Never send a borrowed reader or RPC client to CONTROL.
struct TransferReply {
  enum Kind { NONE, CONFIRMED, RESUME } kind = NONE;
  uint64_t through = 0;
  bool diskFull = false;  // the partner refused, its disk has no room
  std::weak_ptr<const PeerEvent> connection;
  PeerRegistrations::Pair registrations;

  bool current() const { return !connection.expired() && registrations.current(); }
};

}  // namespace coworkerd::data
