#pragma once

#include "departure.h"

#include <filesystem>

namespace coworkerd::data {

struct OwnerReadJob;

// Capture on the serialized file worker after fencing the holder and
// settling its admitted writes. Only these immutable positions cross to
// CONTROL. Read the live journal again after upload for Handover::read.
class FrozenOwnerIndex {
public:
  FrozenOwnerIndex(const std::filesystem::path& stack, const OwnerReadJob&);
  Handover::Page page(const TermRecord&, size_t offset) const;
  bool contains(const OwnerReadJob&) const;

private:
  Member owner;
  std::weak_ptr<const Member> registration;
  state::NamespaceRegistration space;
  TermRecord holder;
  std::vector<Handover::Stream> rows;
};

// An absent read requests the frozen roster. A stream read must carry
// the original roster, including its holder identity and exact term.
struct OwnerReadJob {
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
};

struct OwnerReadReply {
  std::shared_ptr<const FrozenOwnerIndex> index;
  std::optional<OwnerEvidence> evidence;
  static OwnerReadReply run(const std::filesystem::path&, const OwnerReadJob&);
};

}  // namespace coworkerd::data
