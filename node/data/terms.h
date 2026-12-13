#pragma once

#include "keys.h"

#include <kj/async.h>

#include <cstdint>
#include <functional>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

// docs/durable-data-format.md §§4.1, 6.1–6.5, 11 and docs/bucket-format.md §§9, 11.
// A term fixes its partners and confirmation count for its entire lifetime.
namespace coworkerd::data {

struct Member {
  std::string nodeId;
  uint64_t nodeEpoch;
};
struct Quorum {
  uint32_t partners, confirmations;
};
struct TermRecord {
  Shard shard;
  uint64_t number;
  Member owner;
  std::string instance, nonce, reason;  // fresh nonce per create, preserved on read-back
  uint64_t acquiredAtUnixMs;
  std::optional<Member> previousOwner;
  uint64_t previousTerm;
  std::vector<std::string> partners;
  uint32_t confirmations;
};
enum class Start { OPEN, VOID };
// The owner gave up this term and uploaded everything it held of it.
// A successor can skip this term's partner round (§§6.1, 6.3).
struct Release {
  Shard shard;
  uint64_t number;
  Member owner;
};
std::string encodeTerm(const TermRecord&);
std::string encodeStart(Start);
std::string encodeRelease(const Release&);
std::optional<TermRecord> decodeTerm(std::string_view);
std::optional<Start> decodeStart(std::string_view);
std::optional<Release> decodeRelease(std::string_view);

// 1, 2, 3, 4+ members give 0/0, 1/1, 2/1, 3/2. With P partners the
// default is ceil(P/2) confirmations, including a larger configured P.
// Recovery needs P-C+1 distinct partners when P > 0. At P == 0 there
// are no partners to ask and only the holder can supply a release.
Quorum quorum(uint32_t members, std::optional<uint32_t> partners,
    std::optional<uint32_t> confirmations);
uint32_t answersNeeded(Quorum);
struct Connection {
  std::string nodeId;
  bool reachable, announcedStop;
  uint64_t unchangedMs;  // connection state, independent of individual commits
};
std::vector<std::string> choosePartners(std::span<const Member> bucketMembersInShardOrder,
    std::string_view owner, std::span<const Connection>, uint32_t count);

// First member after the lost owner in shard order. A protected restart
// still counts as present. A retired node is never a member.
std::optional<Member> successor(std::span<const std::string> shardOrder,
    std::string_view lostOwner, std::span<const Member> bucketMembers);

// With writes pending and too few confirmations, replace missing partners
// after silence exceeds the membership loss bound. An announced stop that
// would break quorum triggers immediate replacement. Keep dispensable silent
// partners. Re-admit a returning partner only after a full stable interval.
enum class PartnerChange { KEEP, REPLACE, READMIT };
PartnerChange partnerChange(const TermRecord&, std::span<const Member> bucketMembersInShardOrder,
    std::span<const Connection>, bool writesPending, uint64_t membershipLossMs);

struct PartnerPage {
  std::string nodeId;
  Shard shard;
  Term term;
  std::vector<Database> databases;  // held or uploaded in this term
  std::string next;  // opaque continuation, empty on the last page
};
// Await the sink before fetching the next page. Retain only the cursor,
// partner identities and counts between calls. Replaying a page is safe.
// Supply the successor's term for its pre-OPEN hints, not the records' term.
using DatabaseSink = std::function<kj::Promise<void>(Shard, Term successor, std::vector<Database>)>;
struct Takeover {
  enum Status { OPEN, WAITING, SUPERSEDED, INELIGIBLE, NAMESPACE_GONE };
  Status status;
  uint64_t candidate, lastOpen;
  uint32_t required, received;
  std::vector<std::string> waitingFor;
};

// The store fake schedules late creates and races. Creation is conditional.
// createStart returns the actual winner. Check the bucket marker and features
// at term creation, and active registration for the expected tenant on
// both sides of the create. A deletion mark precludes OPEN. Resolve a
// lost create reply by comparing the exact proposal, including its nonce.
class TermStore {
public:
  virtual ~TermStore() = default;
  virtual kj::Promise<bool> active(Shard) = 0;
  virtual kj::Promise<void> checkMarker() = 0;
  virtual kj::Promise<std::optional<TermRecord>> latest(Shard) = 0;
  virtual kj::Promise<std::optional<TermRecord>> previous(Shard, uint64_t before) = 0;
  virtual kj::Promise<bool> createTerm(TermRecord) = 0;
  virtual kj::Promise<Start> createStart(Shard, uint64_t term, Start) = 0;
  virtual kj::Promise<bool> released(Shard, uint64_t term) = 0;
  // A retirement record is the only evidence that substitutes for a
  // missing answer. Count that recorded partner once with no databases.
  // Membership loss alone never supplies such evidence (§6.3).
  virtual kj::Promise<bool> declaredLost(std::string nodeId) = 0;
};
class TermPartners {
public:
  virtual ~TermPartners() = default;
  // Simulate partial, repeated and delayed replies, including local recovery
  // when the successor is itself on the recorded list. Count a partner
  // once, only after the sink has durably handled all pages from that
  // recorded partner for this shard and old term. Return distinct node ids.
  virtual kj::Promise<std::vector<std::string>> finish(TermRecord old, TermRecord successor,
      DatabaseSink markDue) = 0;
};
class OwnerDrain {
public:
  virtual ~OwnerDrain() = default;
  virtual void stopConfirming(const TermRecord&) = 0;
  virtual kj::Promise<void> uploadAll(TermRecord) = 0;
};

// The highest term alone invites a successor by release or membership
// loss. Keep planned restarts protected until their deadline. Walk back
// creating VOID until OPEN. Unless released, wait for its partners' uploads.
// With no partners, wait for the returning holder's release through the
// bucket or its retirement. Zero partner answers never suffice by themselves.
// Pass every page to markDue before creating OPEN. For database zero use
// the successor's term, commit 0 and due time 0. Skip facets. A failed hint write
// cannot count as success. Open no databases. Losing OPEN to VOID fences
// the successor.
kj::Promise<Takeover> takeOver(TermStore&, TermPartners&, TermRecord next,
    std::vector<Member> bucketMembers, DatabaseSink markDue);
// Stop confirmations, finish uploads, create precisely old+1, then OPEN.
// No release is written. Losing either create means the owner steps back.
kj::Promise<Takeover> changePartners(TermStore&, OwnerDrain&, TermRecord old, TermRecord next);

}  // namespace coworkerd::data
