#pragma once

#include "alarm-hints.h"
#include "facet-marker.h"
#include "partner-log.h"

#include <kj/debug.h>

namespace coworkerd::data {

// One stream under the partner's original node registration. Publication
// can outlive the owner and its term. The caller supplies the checked
// bucket, shared revocations and namespace registration for this stream.
template <class Objects>
class PartnerPublication {
public:
  struct Access {
    // Recheck the marker and any queued namespace work before dispatch.
    std::function<kj::Promise<void>()> check;
    // Synchronous decisions on the serving loop, including after a wait.
    std::function<bool()> registered;
    std::function<PartnerNamespace()> placement;
  };

  PartnerPublication(Objects& objects, HintStore& hints, Database db, Shard shard,
      Term term, uint64_t singleRequestBytes, Access access)
      : objects(objects), hints(hints), db(std::move(db)), shard(std::move(shard)), term(term),
        limit(singleRequestBytes), access(std::move(access)) {
    (void)databasePrefix(this->db);
    (void)key(EpochKey{this->shard, term.number, EpochKey::TERM});
    KJ_REQUIRE(term.generation == WRITE_GENERATION && this->shard.namespaceId == this->db.object.namespaceId &&
        limit && this->access.check && this->access.registered && this->access.placement);
    auto placement = this->access.placement();
    count = placement.shardCount;
    KJ_REQUIRE(count && shardOf(this->db.object.objectId, count) == this->shard.number);
    live();
  }
  KJ_DISALLOW_COPY_AND_MOVE(PartnerPublication);

  kj::Promise<void> ensureHint(AlarmHint hint) {
    KJ_REQUIRE(!db.number && hint.commit && hint == due(hint.commit), "wrong partner alarm hint");
    auto through = hint.commit;
    ready.reset();
    live();
    co_await access.check();
    live();
    co_await hints.createOnce(std::move(hint));
    live();
    ready = through;
  }

  kj::Promise<void> createSmallLog(FileKey file, std::string bytes) {
    const auto& range = file.file;
    KJ_REQUIRE(file.database == db && range.kind == File::SMALL_LOG && range.term == term &&
        range.start && range.end >= range.start && !range.previousCut && !bytes.empty() &&
        bytes.size() <= limit, "invalid partner publication");
    auto name = key(file);
    // A split batch needs its own proved due-now hint for each end.
    KJ_REQUIRE(db.number || std::exchange(ready, std::nullopt) == range.end,
        "missing partner alarm hint");
    live();
    co_await access.check();
    live();
    // The preliminary facet check can predate admission to a queued
    // namespace or marker read. The exact permanent mark must be the
    // final bucket operation before this conditional create.
    if (db.number) {
      bool deleted = co_await facetMarkerPresent(objects, key(FacetKey{db, true}));
      live();
      KJ_REQUIRE(!deleted, "partner facet deleted before publication");
    }
    CreateResult result;
    bool uncertain = false;
    try {
      result = co_await objects.createOnce(name, std::move(bytes));
    } catch (const kj::Exception& e) {
      if (!isWriteOutcomeUnknown(e)) throw;
      uncertain = true;
    }
    live();
    if (result.created) co_return;
    requireStorage(uncertain || result.status == 409 || result.status == 412,
        "partner create rejected");
    // A conflict can still be in flight. A different batching or codec
    // can produce different bytes at this immutable name (§4.3).
    auto found = co_await objects.headObject(name);
    live();
    requireStorage(found && found->key == name && found->size && ObjectStore::strongETag(found->etag),
        "partner create not established");
  }

private:
  Objects& objects;
  HintStore& hints;
  Database db;
  Shard shard;
  Term term;
  uint64_t limit;
  Access access;
  uint32_t count;
  std::optional<uint64_t> ready;

  AlarmHint due(uint64_t through) const { return {shard, db.object.objectId, term, through, 0}; }
  void live() const {
    auto now = access.placement();
    KJ_REQUIRE(access.registered() && now.status == PartnerNamespace::REGISTERED && now.shardCount == count &&
        !hints.namespaceDeleted(shard.namespaceId), "partner publication revoked");
  }
};

}  // namespace coworkerd::data
