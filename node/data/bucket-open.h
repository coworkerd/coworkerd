#pragma once

#include "facet-marker.h"
#include "state/bucket-marker.h"
#include "lazy-open.h"
#include "upload-pruning.h"
#include "object-store.h"

#include <kj/debug.h>
#include <kj/filesystem.h>

#include <algorithm>
#include <functional>
#include <map>
#include <memory>
#include <string_view>
#include <utility>
#include <vector>

namespace coworkerd::data {

// File worker only. The caller holds the exclusive eviction slot after
// draining the image, RECORD and publication jobs. Use the exact names
// written by CachedPosition::run and ::cursor. No directory sweep.
inline void evictDatabaseReceipts(const kj::Directory& stack, const Database& db,
    const std::function<bool()>& exclusive) {
  auto name = databasePrefix(db);
  std::replace(name.begin(), name.end(), '/', '-');
  for (auto suffix: {"position", "wal-cursor"}) {
    KJ_REQUIRE(exclusive(), "stale database eviction");
    stack.tryRemove(kj::Path({kj::str(name.c_str(), suffix)}));
  }
  stack.sync();
}

// An in-memory obligation for one uninterrupted acquisition. It outlives
// individual writers, their local images and the term of a partner set.
// The registry alone cannot reconstruct it after an uncertain marker
// reply, since the mark may have landed and hidden that registration.
struct FacetBatch {
  Database parent;
  std::optional<std::string> name;  // explicit delete, otherwise deleteAll
  std::vector<Database> remaining;
  bool awaitingClear = false;
  std::shared_ptr<void> pin = {};
  std::optional<Database> sealed = {};  // first-open deletion, recheck its mark on resume
  bool discovered = false;
};

// One instance per shard on the holder's event loop. Both foreground
// and cold opens borrow it. Losing the lease or releasing the shard
// invalidates outstanding adapters even before another owner appears.
class ShardOpenings {
public:
  ShardOpenings(Shard shard, uint32_t count, Term acquired)
      : shard(std::move(shard)), count(count) { acquire(acquired); }
  KJ_DISALLOW_COPY_AND_MOVE(ShardOpenings);

  void release() {
    active = false;
    slots.clear();
    batches.clear();
  }
  void acquire(Term next) {
    KJ_REQUIRE(!active && validTerm(next) && next > current, "invalid acquisition");
    current = first = next;
    active = true;
  }
  void partnersChanged(Term old, Term next) {
    KJ_REQUIRE(active && current == old && validTerm(next) && next > old);
    current = next;
  }
  bool owns(const Database& db, Term epoch) const {
    return active && current == epoch && db.object.namespaceId == shard.namespaceId &&
        shardOf(db.object.objectId, count) == shard.number;
  }
  FacetOwnership facet(const Database& db, Term epoch) {
    KJ_REQUIRE(db.number && owns(db, epoch), "foreign facet or stale owner");
    return {first, slots[{db.object.objectId, db.number}].deletion};
  }

  std::shared_ptr<FacetBatch> pendingFacets(const Object& object, Term term) const {
    KJ_REQUIRE(owns({object, 0}, term));
    auto it = batches.find(object.objectId);
    return it == batches.end() ? nullptr : it->second;
  }
  void holdFacets(std::shared_ptr<FacetBatch> batch, Term term) {
    auto& object = batch->parent.object;
    KJ_REQUIRE(!pendingFacets(object, term));
    batches.emplace(object.objectId, std::move(batch));
  }
  void deleting(const std::shared_ptr<FacetBatch>& batch, Term term) {
    auto& object = batch->parent.object;
    KJ_REQUIRE(pendingFacets(object, term) == batch);
    for (auto& db: batch->remaining) {
      KJ_REQUIRE(db.object == object && db.number);
      facet(db, term).deletion = FacetIntentKey{db, term};
    }
    batch->awaitingClear = false;
  }
  void completed(const std::shared_ptr<FacetBatch>& batch, Term term) {
    auto& object = batch->parent.object;
    KJ_REQUIRE(pendingFacets(object, term) == batch && batch->remaining.empty());
    batch->pin.reset();
    batches.erase(object.objectId);
  }

  // The database can be evicted while the first conditional create is
  // still in flight. Retain the exact intent on the shard until answered.
  void remember(const FileKey& intent, Term grant) {
    (void)data::key(intent);
    const auto& db = intent.database;
    const auto& cut = intent.file;
    KJ_REQUIRE(cut.kind == File::CUT && owns(db, grant));
    auto& slot = slots[{db.object.objectId, db.number}];
    // A partner change renews authority to send the very same name.
    // Only an intact slot can authorize a name from an earlier grant.
    KJ_REQUIRE(!slot.deletion && !slot.cut &&
        (slot.pending ? *slot.pending == cut : cut.term == grant), "competing cut intent");
    slot.pending = cut;
  }
  std::optional<File> pendingCut(const Database& db, Term epoch) const {
    KJ_REQUIRE(owns(db, epoch));
    auto it = slots.find({db.object.objectId, db.number});
    if (it == slots.end() || it->second.deletion) return {};
    return it->second.pending;
  }

  // Called by LocalDatabase::acknowledgeCut only upon verification of
  // the exact create or its listed key. Never infer an answer from the
  // oldest remaining cut or a replacement snapshot.
  void answered(const FileKey& key, Term grant) {
    (void)data::key(key);
    const auto& db = key.database;
    const auto& cut = key.file;
    KJ_REQUIRE(cut.kind == File::CUT && owns(db, grant), "unrelated cut reply");
    auto& slot = slots[{db.object.objectId, db.number}];
    KJ_REQUIRE(!slot.deletion && (!slot.cut || *slot.cut == cut), "contradictory cut reply");
    KJ_REQUIRE((slot.pending ? *slot.pending == cut : cut.term == grant), "wrong cut answer");
    slot.cut = cut;
    slot.pending.reset();
  }
  std::optional<File> answeredCut(const Database& db) const {
    if (!owns(db, current)) return {};
    auto it = slots.find({db.object.objectId, db.number});
    if (it == slots.end() || it->second.deletion) return {};
    return it->second.cut;
  }
  // LOG keeps a separate holder for each installed stream. Import only
  // an already answered cut into the root's tree, including a cut retained
  // across a change of partners on this owner.
  void attachFacet(const ShardOpenings& stream, const Database& db, Term term) {
    KJ_REQUIRE(db.number && shard == stream.shard && count == stream.count &&
        owns(db, term) && stream.owns(db, term));
    auto cut = stream.answeredCut(db);
    auto& slot = slots[{db.object.objectId, db.number}];
    KJ_REQUIRE(cut.has_value() && !slot.pending && !slot.deletion && (!slot.cut || slot.cut == cut),
        "unanswered or contradictory facet cut");
    slot.cut = cut;
  }
  bool cutAnswered(const Database& db, Term requested) const {
    auto cut = answeredCut(db);
    return cut && (requested == current || requested == cut->term);
  }

private:
  struct Slot {
    std::optional<FacetIntentKey> deletion;
    std::optional<File> cut, pending;
  };
  Shard shard;
  uint32_t count;
  Term first{}, current{};
  bool active = false;
  std::map<std::pair<std::string, uint32_t>, Slot> slots;
  std::map<std::string, std::shared_ptr<FacetBatch>> batches;
};

// docs/durable-data-format.md §§2, 3, 6.5. Bind one lazy open to its
// database and original term. The store and local database outlive it.
// The cut's name carries the whole decision. Its body is the same verified
// state::formatOnlyBody used for the other immutable markers.
struct OpenInputs {
  ListingSpace listing;
  std::function<kj::Promise<std::optional<ltx::Metadata>>(
      FileKey, ListedObject, const ltx::Codec&, ltx::Page)> read;
  std::function<kj::Promise<void>(FileKey, bool after)> cut = {};
  std::function<void(size_t)> planned = {};
  std::function<void(const ObjectListingPage&, bool first)> listed = {};
};

template <typename Objects, typename Progress = ListingProgress>
class BucketOpenStore final: public OpenStore, public FacetOpenStore {
public:
  // Bound to this shard. Read its latest term from the bucket on each call.
  using CheckLatest = std::function<kj::Promise<bool>(Term)>;
  BucketOpenStore(Objects& objects, LocalDatabase& local, Database database, Term term,
      const state::Bucket& expected, CheckLatest checkLatest, ShardOpenings& openings,
      std::optional<OpenInputs> inputs = {})
      : objects(objects), local(local), database(std::move(database)), term(term),
        formatBody(state::formatOnlyBody(expected.format)), checkLatest(std::move(checkLatest)),
        openings(openings), inputs(std::move(inputs)) {}

  void planned(size_t files) override {
    if (inputs && inputs->planned) inputs->planned(files);
  }
  ListingSpace listingSpace() const override {
    checkLive();
    KJ_REQUIRE(inputs.has_value() && !inputs->listing.tenantId.empty(), "missing open scratch account");
    return inputs->listing;
  }
  kj::Promise<std::optional<ltx::Metadata>> read(FileKey file, ListedObject item,
      const ltx::Codec& codec, ltx::Page page) override {
    checkScope(file.database);
    KJ_REQUIRE(inputs.has_value() && inputs->read && file.file.term <= term &&
        file.file.kind != File::CUT && key(file) == item.key);
    auto result = co_await inputs->read(std::move(file), std::move(item), codec,
        [this, page = std::move(page)](uint32_t n, std::string_view bytes) {
      checkLive();
      page(n, bytes);
    });
    checkLive();
    co_return result;
  }

  // Before a first cut choice, including a size lookup. A sent cut follows
  // the normal exact-name retry path. Only a numbered database is a facet.
  kj::Promise<FacetOpening> beforeFirstCut() override {
    checkLive();
    KJ_REQUIRE(!local.sentCut(term) && !openings.pendingCut(database, term) &&
        !openings.answeredCut(database), "cut already chosen");
    if (database.number == 0) co_return FacetOpening::MAY_CHOOSE_CUT;
    auto result = co_await resolveFacetBeforeCut(*this, database, term);
    checkLive();
    co_return result;
  }

  FacetOwnership facetOwnership(const Database& scope) override {
    checkScope(scope);
    return openings.facet(scope, term);
  }

  bool leaseValid(Term expected) const override {
    if (expected != term || !openings.owns(database, term) || !local.openAndLeased(term)) return false;
    // A pending or answered cut bypasses beforeFirstCut(). The same
    // fence must also stop such a reopen, including a cold size read.
    auto batch = openings.pendingFacets(database.object, term);
    return !batch || !std::ranges::binary_search(batch->remaining, database.number, {}, &Database::number);
  }

  kj::Promise<bool> latest(Term expected) override {
    KJ_REQUIRE(leaseValid(expected) && bool(checkLatest), "missing facet authority");
    auto result = co_await checkLatest(expected);
    checkLive();
    co_return result;
  }

  kj::Promise<ObjectListingPage> listFacetIntents(Database scope, std::string continuation) override {
    checkScope(scope);
    KJ_REQUIRE(scope.number != 0, "root has no facet requests");
    auto page = co_await objects.listPage(facetIntentPrefix(scope), 1000, continuation);
    checkLive();
    // The first-cut gate checks full keys, grouping and progress across pages.
    co_return page;
  }

  kj::Promise<CreateResult> markFacetIntent(FacetIntentKey request) override {
    checkIntent(request);
    auto result = co_await objects.createOnce(key(request), formatBody);
    checkLive();
    co_return result;
  }

  kj::Promise<bool> facetIntentPresent(FacetIntentKey request) override {
    checkIntent(request);
    auto present = co_await facetMarkerPresent(objects, key(request));
    checkLive();
    co_return present;
  }

  kj::Promise<CreateResult> markFacetDeleted(FacetKey mark) override {
    checkScope(mark.database);
    KJ_REQUIRE(database.number != 0 && mark.deleted, "invalid deletion marker");
    auto result = co_await objects.createOnce(key(mark), formatBody);
    checkLive();
    co_return result;
  }

  kj::Promise<ObjectListingPage> list(Database scope, std::string continuation) override {
    checkScope(scope);
    // An open starts at the beginning. Retain the guard between page
    // calls and discard it on cancellation, failure or a complete rescan.
    KJ_REQUIRE(!listing, "concurrent scans of one open");
    listing = true;
    bool more = false;
    KJ_DEFER({
      listing = false;
      if (!more) scan.reset();
    });
    if (continuation.empty()) scan.emplace();
    else requireStorage(scan.has_value() && cursor == continuation, "unexpected database cursor");
    auto prefix = databasePrefix(scope);
    auto page = co_await objects.listPage(prefix, 1000, continuation);
    checkLive();
    scan->advance(page.nextToken);
    requireStorage(page.commonPrefixes.empty(), "incomplete database listing");
    // Keep full keys and their own page metadata. Unknown names must
    // never count as evidence of a cut, even on a page with no other keys.
    std::erase_if(page.objects, [&](const ListedObject& item) {
      requireStorage(item.key.starts_with(prefix), "key outside database listing");
      return !parseFileName(std::string_view(item.key).substr(prefix.size())).has_value();
    });
    if (inputs && inputs->listed) inputs->listed(page, continuation.empty());
    cursor = page.nextToken;
    more = !cursor.empty();
    co_return page;
  }

  kj::Promise<bool> facetDeleted(FacetKey mark) override {
    checkScope(mark.database);
    KJ_REQUIRE(mark.deleted, "expected a facet deletion mark");
    auto deleted = co_await facetMarkerPresent(objects, key(mark));
    checkLive();
    co_return deleted;
  }

  kj::Promise<CreateResult> createCutOnce(FileKey cut) override {
    checkScope(cut.database);
    KJ_REQUIRE(!database.number || !facetOwnership(database).deletion, "deletion already chosen");
    KJ_REQUIRE(local.sentCut(term) == cut.file, "cut differs from the recorded intent");
    // Only lazy open can decide to retry. Preserve 409, 412 and unknown
    // outcomes so it can look for this exact name under a live lease.
    openings.remember(cut, term);
    if (inputs && inputs->cut) {
      co_await inputs->cut(cut, false);
      checkLive();
      if (database.number) {
        KJ_REQUIRE(!co_await facetDeleted({database, true}), "deleted before cut dispatch");
      }
      KJ_REQUIRE(co_await latest(term), "lost grant before cut dispatch");
    }
    auto result = co_await objects.createOnce(key(cut), formatBody);
    checkLive();
    if (inputs && inputs->cut) co_await inputs->cut(cut, true);
    checkLive();
    co_return result;
  }

private:
  Objects& objects;
  LocalDatabase& local;
  Database database;
  Term term;
  std::string formatBody, cursor;
  CheckLatest checkLatest;
  ShardOpenings& openings;
  std::optional<OpenInputs> inputs;
  std::optional<Progress> scan;
  bool listing = false;

  void checkIntent(const FacetIntentKey& request) const {
    checkScope(request.database);
    KJ_REQUIRE(database.number != 0 && request.term == term, "unrelated facet request");
  }

  void checkLive() const { KJ_REQUIRE(leaseValid(term), "database open lost its term"); }
  void checkScope(const Database& scope) const {
    KJ_REQUIRE(scope == database, "unrelated database");
    checkLive();
  }
};

}  // namespace coworkerd::data
