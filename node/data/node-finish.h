#pragma once

#include "ltx.h"
#include "object-store.h"
#include "owner-delivery.h"
#include "partner-log.h"
#include "partner-round.h"
#include "selected-read.h"

#include <kj/debug.h>

#include <algorithm>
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
  std::function<kj::Promise<void>(const std::string& cursor, const PartnerPage&)> afterLocal = {};

  using Submit = std::function<kj::Promise<FinishReply>(std::shared_ptr<const FinishTransfer>)>;
  PartnerRound::Hooks bind(const TermRecord&, const state::Bucket&,
      std::function<bool(const TermRecord&)> current, PartnerRound::Local, Submit) const;
};

// PartnerBucket builds its checksum vector as pages arrive. A validator
// change after a callback invalidates the whole scratch image. Keep a
// separate restart budget per key across scratch reconstructions, within
// this one verification. A different error never spends a restart.
// Refresh one selected key from LIST under the same authority. Retain
// the new evidence when a different file restarts the chain.
using ReadPartnerFile = std::function<kj::Promise<SelectedRead>(
    FileKey, ListedObject, const ltx::Codec&, ltx::Page)>;
using RenewPartnerFile = std::function<kj::Promise<std::optional<PartnerListedFile>>(FileKey)>;

template <class Bucket, class Marks>
kj::Promise<std::optional<PartnerImage>> verifyFinishChain(Marks& marks,
    ReadPartnerFile read, PartnerPosition position, std::vector<PartnerListedFile> files,
    std::function<bool()> current, RenewPartnerFile renew) {
  KJ_REQUIRE(bool(read) && current && renew, "missing finish verification input");
  auto validator = [](const std::string& etag) {
    auto tag = ObjectStore::strongETag(etag) ? etag : '"' + etag + '"';
    requireStorage(tag.size() > 2 && ObjectStore::strongETag(tag), "invalid partner LIST validator");
    return tag;
  };
  for (size_t i = 1; i < files.size(); ++i)
    requireStorage(files[i - 1].name < files[i].name, "unordered finish listing");
  auto listed = [&](const FileKey& file) -> PartnerListedFile& {
    auto name = fileName(file.file);
    auto it = std::ranges::lower_bound(files, name, {}, &PartnerListedFile::name);
    requireStorage(file.database == position.database && it != files.end() && it->name == name && it->size,
        "missing selected partner file");
    return *it;
  };
  std::set<std::string> restarted;
  for (;;) {
    KJ_REQUIRE(current(), "withdrawn finish verification");
    std::optional<FileKey> changed;
    std::optional<ListedObject> observed;
    Bucket bucket(marks, [&](FileKey file, ListedObject item, const ltx::Codec& codec,
                            ltx::Page page) -> kj::Promise<std::optional<ltx::Metadata>> {
      KJ_REQUIRE(current() && !changed && item.key == key(file), "unrelated finish input");
      auto& expected = listed(file);
      requireStorage(item.size == expected.size && validator(item.etag) == validator(expected.etag),
          "changed selected LIST evidence");
      auto result = co_await read(file, std::move(item), codec, std::move(page));
      KJ_REQUIRE(current(), "lost finish during read");
      if (!result.metadata) {
        changed = file;
        observed = std::move(result.changedHead);
      }
      co_return std::move(result.metadata);
    });
    try {
      auto image = co_await bucket.verifyChain(position, files);
      KJ_REQUIRE(current() && !changed, "stale finish image");
      co_return image;
    } catch (const kj::Exception& error) {
      if (!changed || !isStorageFailure(error) || !restarted.insert(key(*changed)).second) throw;
    }
    KJ_REQUIRE(current(), "lost finish before renewal");
    auto entry = co_await renew(*changed);
    KJ_REQUIRE(current(), "lost finish during renewal");
    auto& prior = listed(*changed);
    requireStorage(entry && entry->name == prior.name && entry->size &&
        (validator(entry->etag) != validator(prior.etag) || entry->size == prior.size),
        "invalid renewed partner listing");
    if (observed) {
      requireStorage(observed->key == key(*changed) && observed->size == entry->size &&
          validator(observed->etag) == validator(entry->etag), "second change before partner relist");
    }
    prior = std::move(*entry);
  }
}

}  // namespace coworkerd::data
