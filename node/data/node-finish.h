#pragma once

#include "ltx.h"
#include "object-store.h"
#include "owner-delivery.h"
#include "partner-log.h"
#include "partner-round.h"

#include <kj/debug.h>

#include <set>

namespace coworkerd::data {

// CONTROL owns the candidate, partner identities and all hint writes.
// Only LOG can touch RPC clients. Each first page starts a new reader.
struct NodeFinish {
  kj::Timer& timer;
  kj::Duration timeout;
  OwnerDelivery::Resolve resolve;
  // Same ordinary page size as the partner drain. Tests can force a
  // continuation and observe or drop the reply before CONTROL uses it.
  uint32_t localPageSize = 32;
  std::function<kj::Promise<void>(const PartnerPage&)> afterLocal = {};

  using Submit = std::function<kj::Promise<FinishReply>(std::shared_ptr<const FinishTransfer>)>;
  PartnerRound::Hooks bind(const TermRecord&, const state::Bucket&,
      std::function<bool(const TermRecord&)> current, PartnerRound::Local, Submit) const;
};

// PartnerBucket builds its checksum vector as pages arrive. A validator
// change after a callback invalidates the whole scratch image. Keep a
// separate restart budget per key across scratch reconstructions, within
// this one verification. A different error never spends a restart.
// The binding supplies the pinned reader and the agreed directory, and
// keeps both alive until this call completes or is cancelled. Preserve
// the complete LIST evidence, including validators, across attempts.
template <class Bucket, class Marks, class Entry>
kj::Promise<std::optional<PartnerImage>> verifyFinishChain(Marks& marks,
    typename Bucket::Read read, PartnerPosition position, std::vector<Entry> files,
    std::function<bool()> current) {
  KJ_REQUIRE(bool(read) && current, "missing finish verification input");
  std::set<std::string> restarted;
  for (;;) {
    KJ_REQUIRE(current(), "withdrawn finish verification");
    std::optional<std::string> changed;
    Bucket bucket(marks, [&](FileKey file, ListedObject item, const ltx::Codec& codec,
                            ltx::Page page) -> kj::Promise<std::optional<ltx::Metadata>> {
      KJ_REQUIRE(current() && file.database == position.database && item.key == key(file),
          "unrelated finish input");
      auto result = co_await read(file, std::move(item), codec, std::move(page));
      KJ_REQUIRE(current(), "lost finish during read");
      if (!result) changed = key(file);
      co_return result;
    });
    try {
      auto image = co_await bucket.verifyChain(position, files);
      KJ_REQUIRE(current() && !changed, "stale finish image");
      co_return image;
    } catch (const kj::Exception& error) {
      if (!changed || !isStorageFailure(error) || !restarted.insert(*changed).second) throw;
    }
  }
}

}  // namespace coworkerd::data
