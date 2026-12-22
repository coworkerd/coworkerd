#pragma once

#include "departure.h"
#include "owner-files.h"
#include "owner-receipt.h"
#include "uploader.h"

#include <filesystem>

namespace coworkerd::data {

struct OwnerIndexJob;
struct PriorHistory;

// A later owner may replay files that a partner published while this
// node was away. Only selected, verified endpoints in the original
// term can prove publication. A selected successor cut can separately
// settle the excluded suffix after the old stream has been fenced.
using ReplayedFile = std::pair<File, OwnerInventory::Retained::Image>;
kj::Promise<void> settleReplayedOwner(const OwnerInventory::Retained&, Term serving, const File& answered,
    const VerifiedHistory&, std::span<const ReplayedFile>, NodeUploadBudget&,
    SubmitOwnerFile, std::function<bool()> live);

// The holder supplies the guarded old-term store and hint dispatch.
// A successful PUT advances the encoder only. Independent replay and
// the file worker settle the original startup charges.
struct RetainedOwner {
  NodeUploadBudget& budget;
  UploadStore& store;
  UploadPolicy policy;
  SubmitOwnerFile local;
  std::function<kj::Promise<std::shared_ptr<const PriorHistory>>()> capture;
  std::function<kj::Promise<void>(AlarmHint)> hint;
  std::function<bool()> live;
  // Verify the immutable binding and resolve deletion against the
  // replayed boundary before exposing any retained facet records.
  std::function<kj::Promise<void>(const Database&, const ReadPlan&)> verifyFacet = {};

  kj::Promise<void> recover(const Handover::Stream&, const OwnerInventory::Retained&,
      const Handover&) const;
};

// Capture on the serialized file worker after fencing the holder and
// settling its admitted writes. Only these immutable positions cross to
// CONTROL. Read the live journal again after upload for Handover::read.
class FrozenOwnerIndex {
public:
  FrozenOwnerIndex(const std::filesystem::path& stack, const OwnerIndexJob&);
  Handover::Page page(const TermRecord&, size_t offset) const;
  bool contains(const OwnerIndexJob&) const;

private:
  Member owner;
  std::weak_ptr<const Member> registration;
  state::NamespaceRegistration space;
  TermRecord holder;
  std::vector<Handover::Stream> rows;
};

// After begin, an absent read freezes the roster. A read must carry
// the original roster, including its holder identity and exact term.
struct OwnerIndexJob {
  Member owner;
  std::weak_ptr<const Member> registration;
  state::NamespaceRegistration space;
  TermRecord previous;
  struct Read {
    std::shared_ptr<const FrozenOwnerIndex> index;
    Database database;
    Term term;
  };
  std::optional<Read> read;
  uint64_t format = 0;
  enum Action { INDEX, PROPOSE, DISCARD, RECEIPTS } action = INDEX;
  // RECEIPTS enumerates only this shard on the serialized file worker.
  std::optional<Shard> scope = {};
  // E1. CONTROL has fenced this registration and joined its writers.
  bool frozenHere = false;
  void afterDepartureFreeze(const std::string& instance) {
    KJ_REQUIRE(previous.owner != owner || previous.instance == instance, "unrelated departure process");
    frozenHere = previous.owner == owner;
  }
};

struct OwnerIndexReply {
  std::shared_ptr<const FrozenOwnerIndex> index;
  std::optional<OwnerEvidence> evidence;
  std::vector<OwnerReceipt> receipts = {};
  static OwnerIndexReply run(const std::filesystem::path&, const OwnerIndexJob&);
};

}  // namespace coworkerd::data
