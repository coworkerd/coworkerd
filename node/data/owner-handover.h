#pragma once

#include "departure.h"

#include <filesystem>

namespace coworkerd::data {

struct OwnerIndexJob;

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
  // Before issuing a sole-holder OPEN, install durable proof that
  // there has been no database admission under this exact winner.
  uint64_t format = 0;
  bool begin = false;
};

struct OwnerIndexReply {
  std::shared_ptr<const FrozenOwnerIndex> index;
  std::optional<OwnerEvidence> evidence;
  static OwnerIndexReply run(const std::filesystem::path&, const OwnerIndexJob&);
};

}  // namespace coworkerd::data
