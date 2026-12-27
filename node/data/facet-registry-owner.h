#pragma once

#include "bucket-open.h"
#include "facet-registry.h"
#include "object-size.h"

namespace coworkerd::data {

// The child can recycle its local slots. Each attachment gets an
// independent identity, even on reopening the very same database.
struct FacetHandle {
  Database database;
  Term term;
  uint32_t local, parent;
  std::optional<FacetName> binding;
};
using FacetRef = std::shared_ptr<const FacetHandle>;

struct FacetHooks {
  std::function<bool()> live;
  std::function<kj::Promise<bool>(Term)> latest;
  // Run the normal first-open gate with the exact binding. Return only
  // after the cut is answered, the image installed and the writer ready.
  std::function<kj::Promise<void>(FacetRef)> open;
  // Close admission and stop the selected writers. Drain or reconcile
  // their old OwnerWrites before returning. Throw if any cannot stop.
  // Report each irreversible detach in the same turn, leaves first,
  // even if a later stop fails or the waiter goes away.
  using Detached = std::function<void(const Database&)>;
  std::function<kj::Promise<void>(std::span<const Database>, Detached)> stop;
  // After a permanent mark, persist any terminal owner settlement and
  // schedule ordinary directory cleanup. Retrying this must be safe.
  std::function<kj::Promise<void>(Database)> settle;

  void requireComplete() const {
    KJ_REQUIRE(bool(live) && latest && open && stop && settle, "incomplete facet owner hooks");
  }
};

enum class ClearResult { REFUSED, CONFIRMED, UNKNOWN };

// One tree per object on the owner's loop. Keep this tree and its
// dependencies alive through each call. All opens and mutations pass
// through it. The root is already attached. A writer checks current()
// before admitting work, including calls on a previously given handle.
//
// Serialize registry operations here, including sibling opens while a
// lookup or stop is waiting. Overlap fails for retry. Established writers
// outside the fenced subtree keep running. Reuse a live binding only on
// the same slot. Evict it before moving it or recycling that slot. Finish
// the single saved batch (reconciling an unknown clear first) before a
// new mutation or another first open needs to settle a deletion.
template <class Objects>
class FacetTree {
public:
  using Clear = std::function<kj::Promise<ClearResult>()>;

  FacetTree(Objects& objects, Object object, Term term, const state::Bucket& bucket,
      ShardOpenings& holder, ObjectSize& sizes, FacetHooks hooks)
      : objects(objects), object(std::move(object)), term(term), holder(holder), sizes(sizes),
        hooks(std::move(hooks)), registry(objects, this->object, bucket, [this] { return live(); },
            [this]() -> kj::Promise<void> {
              KJ_REQUIRE(co_await this->hooks.latest(this->term), "facet owner superseded before a new name");
            }),
        body(state::formatOnlyBody(bucket.format)) {
    this->hooks.requireComplete();
    KJ_REQUIRE(live());
    handles.emplace(0, std::make_shared<FacetHandle>(FacetHandle{{this->object, 0}, term, 0, 0, {}}));
    if (auto batch = holder.pendingFacets(this->object, term); batch && !batch->awaitingClear) {
      for (auto& db: batch->remaining) sizes.deleting(db);
    }
  }
  KJ_DISALLOW_COPY_AND_MOVE(FacetTree);

  FacetRef root() const { return handles.at(0); }

  bool current(const FacetRef& handle) const { return live() && attached(handle); }

  // Whether the handle is still in this opening's tree, whatever the lease
  // says. Enough for its writer's messages, not to change the registry.
  bool attached(const FacetRef& handle) const {
    if (!handle || !holder.owns({object, 0}, term)) return false;
    auto it = handles.find(handle->local);
    if (it == handles.end() || it->second != handle) return false;
    while (it->first) {
      auto& child = *it->second;
      if (closing && child.binding->parent == closing->parent.number &&
          (!closing->name || *closing->name == child.binding->name)) return false;
      if (!holder.answeredCut(child.database)) return false;
      it = handles.find(child.parent);
      if (it == handles.end() || it->second->database.number != child.binding->parent) return false;
    }
    return true;
  }

  kj::Promise<FacetRef> bind(FacetRef parent, uint32_t local, std::string name, FacetAccess access,
      FacetRef installed = {}) {
    KJ_REQUIRE(!busy && current(parent) && local, "inactive facet parent or slot");
    busy = true;
    KJ_DEFER(busy = false);
    FacetName wanted{parent->database.number, std::move(name)};
    if (auto it = handles.find(local); it != handles.end()) {
      KJ_REQUIRE(it->second->binding == wanted && current(it->second), "local facet slot in use");
      co_return it->second;
    }
    KJ_REQUIRE(!holder.pendingFacets(object, term), "facet deletion is still pending");
    // An uncertain registry create can still have landed. Invalidate
    // before dispatch as well as after any concurrent accounting walk.
    if (access == FacetAccess::CREATE) sizes.bindingChanged();
    bool opened = false;
    KJ_DEFER(if (access == FacetAccess::CREATE && !opened) sizes.bindingChanged());
    auto db = co_await registry.resolve(wanted, access);
    KJ_REQUIRE(current(parent));
    if (!db) co_return nullptr;
    for (auto& [slot, active]: handles) {
      KJ_REQUIRE(active->database != *db, "database already attached to another slot");
    }
    auto handle = std::move(installed);
    if (handle) {
      KJ_REQUIRE(access == FacetAccess::LOOKUP && handle->database == *db && handle->term == term &&
          handle->local == local && handle->parent == parent->local && handle->binding == wanted,
          "unrelated installed facet");
    } else {
      handle = std::make_shared<FacetHandle>(FacetHandle{*db, term, local, parent->local, wanted});
    }
    sizes.bindingChanged();
    std::optional<kj::Exception> failure;
    try {
      co_await hooks.open(handle);
    } catch (kj::Exception& e) {
      failure.emplace(kj::mv(e));
    }
    if (failure) {
      // A successor may have just sealed an earlier owner's request
      // instead of answering a first cut. No handle escaped this open.
      if (live() && holder.facet(*db, term).deletion) co_await credit(*db, wanted);
      kj::throwRecoverableException(kj::mv(*failure));
      co_return nullptr;
    }
    KJ_REQUIRE(current(parent) && holder.answeredCut(*db).has_value(), "unanswered facet open");
    handles.emplace(local, handle);
    opened = true;
    co_return handle;
  }

  // A cold sibling's first-open gate can complete a deletion outside
  // bind(). Recheck its exact mark before crediting a closed image.
  kj::Promise<void> reclaim(Database db) {
    KJ_REQUIRE(!busy && live() && db.object == object && db.number, "foreign facet settlement");
    for (auto& [slot, active]: handles) KJ_REQUIRE(active->database != db, "facet still attached");
    busy = true;
    KJ_DEFER(busy = false);
    if (auto pending = holder.pendingFacets(object, term)) {
      KJ_REQUIRE(pending->sealed == db, "different settlement pending");
      co_await finish(std::move(pending));
    } else {
      co_await credit(std::move(db), {});
    }
  }

  // The caller has drained and evicted this local writer. A parent
  // cannot be rebound underneath a still-attached child.
  void evict(const FacetRef& handle) {
    KJ_REQUIRE(!busy && current(handle) && handle->local);
    for (auto& [slot, child]: handles) KJ_REQUIRE(child->parent != handle->local);
    handles.erase(handle->local);
    sizes.invalidate();
  }

  kj::Promise<void> remove(FacetRef parent, std::string name) {
    return erase(std::move(parent), std::move(name), {});
  }

  // Even an empty database can have stored descendants. Settle them
  // before proposing the ordinary write, outside its confirmation budget.
  kj::Promise<void> clear(FacetRef selected, Clear write) {
    KJ_REQUIRE(bool(write));
    return erase(std::move(selected), {}, std::move(write));
  }

  // Capture the original operation inside the write callback. On lost
  // delivery only reconciliation of that very transaction can resolve
  // the hold. A stale answer must never settle the next clear.
  using Attempt = std::shared_ptr<const FacetBatch>;
  // The child needs a preflight answer before it can submit the ordinary
  // WAL proposal. Keep exactly this hold until that proposal settles.
  kj::Promise<Attempt> beginClear(FacetRef selected) {
    co_await erase(std::move(selected), {}, {});
    auto attempt = clearing();
    KJ_REQUIRE(bool(attempt), "missing clear hold");
    co_return attempt;
  }

  Attempt clearing() const {
    auto batch = holder.pendingFacets(object, term);
    return batch && batch->awaitingClear ? batch : nullptr;
  }
  kj::Promise<void> reconcile(Attempt attempt, ClearResult outcome) {
    KJ_REQUIRE(!busy && live() && attempt && clearing() == attempt, "stale clear outcome");
    busy = true;
    KJ_DEFER(busy = false);
    resolveClear(holder.pendingFacets(object, term), outcome);
    co_return;
  }

  // Also available to the owner after eviction or a change of partners.
  kj::Promise<void> resume() {
    KJ_REQUIRE(!busy && live());
    busy = true;
    KJ_DEFER(busy = false);
    if (auto batch = holder.pendingFacets(object, term)) co_await finish(std::move(batch));
  }

private:
  Objects& objects;
  Object object;
  Term term;
  ShardOpenings& holder;
  ObjectSize& sizes;
  FacetHooks hooks;
  FacetRegistry<Objects> registry;
  std::string body;
  std::map<uint32_t, FacetRef> handles;
  bool busy = false;
  std::shared_ptr<FacetBatch> closing;

  bool live() const { return holder.owns({object, 0}, term) && hooks.live(); }
  void check() const { KJ_REQUIRE(live(), "facet tree lost its term"); }

  kj::Promise<void> credit(Database db, std::optional<FacetName> binding) {
    auto batch = std::make_shared<FacetBatch>(FacetBatch{db, {}, {db}});
    // First open has already closed this number. Save the decision
    // before even trying to pin a possibly unverified inventory.
    if (binding) {
      batch->parent.number = binding->parent;
      batch->name = std::move(binding->name);
    } else {
      // An external cold credit must prove the mark before adoption.
      batch->pin = sizes.pinDeletion();
      auto marked = co_await facetMarkerPresent(objects, key(FacetKey{db, true}));
      check();
      KJ_REQUIRE(marked, "permanent deletion not confirmed");
    }
    batch->sealed = db;
    holder.holdFacets(batch, term);
    startDeletion(batch);
    co_await finish(std::move(batch));
  }

  kj::Promise<void> stop(const std::vector<Database>& victims) {
    if (victims.empty()) co_return;
    auto selected = [&](const Database& db) {
      return db.object == object && std::ranges::binary_search(victims, db.number, {}, &Database::number);
    };
    co_await hooks.stop(victims, [&](const Database& db) {
      KJ_REQUIRE(selected(db), "unrelated writer detached");
      std::erase_if(handles, [&](auto& entry) { return entry.second->database == db; });
      sizes.invalidate();
    });
    check();
    for (auto& [slot, handle]: handles) KJ_REQUIRE(!selected(handle->database), "writer still attached");
  }

  kj::Promise<void> erase(FacetRef parent, std::optional<std::string> name, Clear write) {
    KJ_REQUIRE(!busy && current(parent), "inactive facet mutation");
    busy = true;
    KJ_DEFER({
      closing.reset();
      busy = false;
    });
    if (auto pending = holder.pendingFacets(object, term)) {
      bool same = pending->parent == parent->database && pending->name == name;
      co_await finish(std::move(pending));
      if (same && name) co_return;  // Never resolve a replacement by name on retry.
    }
    closing = std::make_shared<FacetBatch>(FacetBatch{parent->database, name, {}});
    closing->pin = sizes.pinDeletion();
    auto& victims = closing->remaining;
    auto selected = parent->database;
    if (name) {
      FacetName wanted{selected.number, *name};
      // A name that an earlier owner sent can land after the first read.
      registry.refresh();
      auto found = co_await registry.resolve(wanted, FacetAccess::LOOKUP);
      check();
      if (!found) {
        victims = co_await registry.descendants(selected.number, name);
        if (victims.empty()) co_return;
      } else {
        victims = co_await registry.descendants(found->number);
        victims.insert(victims.begin(), *found);
      }
    } else {
      victims = co_await registry.descendants(selected.number);
    }
    check();
    co_await stop(victims);
    check();
    holder.holdFacets(closing, term);
    startDeletion(closing);
    if (name) {
      co_await finish(closing);
      co_return;
    }

    // Complete the requests and marks while the tree is closed. This
    // also lets the writer recheck the surviving inventory before WAL
    // admission. Refusing the parent write cannot undo these deletions.
    co_await settle(closing);
    check();
    closing->awaitingClear = true;
    if (!write) co_return;  // Only reconciliation can release this ticket.
    auto result = co_await write();
    check();
    resolveClear(closing, result);
    KJ_REQUIRE(result == ClearResult::CONFIRMED, "database clear refused");
  }

  void resolveClear(const std::shared_ptr<FacetBatch>& batch, ClearResult result) {
    KJ_REQUIRE(result != ClearResult::UNKNOWN, "database clear needs reconciliation");
    holder.completed(batch, term);
  }

  void startDeletion(const std::shared_ptr<FacetBatch>& batch) {
    holder.deleting(batch, term);
    for (auto& db: batch->remaining) sizes.deleting(db);
  }

  kj::Promise<void> finish(std::shared_ptr<FacetBatch> batch) {
    co_await settle(batch);
    holder.completed(batch, term);
  }

  kj::Promise<void> settle(std::shared_ptr<FacetBatch> batch) {
    KJ_REQUIRE(!batch->awaitingClear, "database clear needs reconciliation");
    if (batch->sealed && !batch->discovered) {
      // Keep this exact batch closed if verification has to finish
      // first. Every resume retries the pin before any settlement.
      if (!batch->pin) batch->pin = sizes.pinDeletion();
      // A successor can seal the requested parent before its children.
      // Retain that exact number even if discovery or settlement fails.
      auto marked = co_await facetMarkerPresent(objects, key(FacetKey{*batch->sealed, true}));
      check();
      auto children = co_await registry.descendants(batch->sealed->number, {}, marked);
      check();
      co_await stop(children);
      check();
      batch->remaining.insert(batch->remaining.end(), children.begin(), children.end());
      holder.deleting(batch, term);
      for (auto& child: children) sizes.deleting(child);
      // If the first seal failed before landing, include this number
      // in the normal request and latest-term checks too.
      if (!marked) batch->sealed.reset();
      batch->discovered = true;
    }
    auto current = [this] { return live(); };
    // Durable §2.1. No permanent mark until every request is confirmed.
    for (auto& db: batch->remaining) {
      if (batch->sealed == db) continue;
      co_await confirmFacetMarker(objects, key(FacetIntentKey{db, term}), body, current);
      check();
    }
    while (!batch->remaining.empty()) {
      auto db = batch->remaining.back();
      if (batch->sealed != db) {
        KJ_REQUIRE(co_await hooks.latest(term), "facet owner superseded after request");
        check();
        co_await confirmFacetMarker(objects, key(FacetKey{db, true}), body, current);
        check();
      }
      co_await hooks.settle(db);
      check();
      sizes.deleted(db, true, true);
      registry.deleted(db);
      batch->remaining.pop_back();
    }
  }
};

}  // namespace coworkerd::data
