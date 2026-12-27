#pragma once

#include "bucket-open.h"
#include "bucket-history.h"

namespace coworkerd::data {

// Observations belong to one database, process and attempt. The test
// transport can suspend this operation at a real I/O boundary. No listener,
// endpoint or test control is installed by the node.
struct OpenEvent {
  std::string operation;
  std::string name = {}, validator = {};
  uint64_t offset = 0, size = 0, through = 0;
  uint64_t preChecksum = 0, postChecksum = 0;
  uint32_t pageSize = 0;
};
using OpenObserve = std::function<kj::Promise<void>(OpenEvent)>;

// Borrow the shard holder and the node's checked bucket on its event loop.
// The caller serializes first opens for this database. A retry borrows the
// original LocalDatabase cut intent even if the first request was cancelled.
class OpenBoundary {
public:
  using Check = std::function<kj::Promise<void>()>;
  OpenBoundary(Database db, Term term, ShardOpenings& holder, LocalDatabase& local,
      Check marker, OpenObserve observe = {})
      : db(std::move(db)), term(term), holder(holder), local(local),
        marker(std::move(marker)), observe(std::move(observe)) {}

  // The grant and the bucket must both be live after every suspended check.
  void live() const {
    KJ_REQUIRE(holder.owns(db, term) && local.openAndLeased(term), "open lost its grant");
  }
  kj::Promise<void> emit(OpenEvent event) const {
    live();
    if (observe) co_await observe(std::move(event));
    live();
  }

  struct Directory {
    std::vector<ListedObject> objects;
    ReadPlan plan;
  };

  // Both ordinary service and cold size accounting go through this gate.
  // Nothing from the provisional listing is handed to the image reader.
  template <class Store>
  kj::Promise<Directory> select(Store& store) {
    co_await emit({"first-open"});
    co_await marker();
    live();
    auto pending = local.sentCut(term);
    auto answered = holder.answeredCut(db);
    if (auto retained = holder.pendingCut(db, term)) {
      KJ_REQUIRE(!pending || *pending == *retained, "changed cut after eviction");
      if (!pending) local.rememberCut(*retained);
      pending = retained;
    }
    KJ_REQUIRE(!pending || !answered || *pending == *answered, "local cut disagrees with holder");
    if (!pending && !answered) {
      auto decision = co_await store.beforeFirstCut();
      KJ_REQUIRE(decision == FacetOpening::MAY_CHOOSE_CUT, "facet deleted before first cut");
    }
    co_await checkAuthority(store);
    if (!answered) {
      if (pending) {
        KJ_REQUIRE(pending->kind == File::CUT &&
            (pending->term == term || holder.pendingCut(db, term) == pending));
      }
      auto before = co_await capture(store, pending);
      if (!before.plan.cutChain.empty() && before.plan.cutChain.front().term == (pending ? pending->term : term)) {
        auto listed = before.plan.cutChain.front();
        co_await checkAuthority(store);
        if (!pending) local.rememberCut(listed);
        pending = listed;
        acknowledge(*pending);
        co_await emit({"cut-answer", key(FileKey{db, *pending}), {}, 0, 0, pending->start});
        co_await checkAuthority(store);
        co_return before;
      }
      if (!pending) {
        requireStorage(before.plan.through != UINT64_MAX, "database position exhausted");
        auto next = before.plan.through + 1;
        File cut{File::CUT, next, next, term};
        for (const auto& predecessor: before.plan.cutChain) {
          if (predecessor.start < next) {
            cut.previousCut = predecessor.term;
            break;
          }
        }
        holder.remember({db, cut}, term);
        local.rememberCut(cut);
        pending = cut;
      }
    }
    if (!answered) {
      KJ_REQUIRE(pending.has_value());
      auto name = key(FileKey{db, *pending});
      co_await emit({"cut-before", name, {}, 0, 0, pending->start});
      co_await checkAuthority(store, true);
      auto result = co_await store.createCutOnce({db, *pending});
      co_await emit({"cut-after", name, {}, 0, 0, pending->start});
      // A conflict is not an answer. Resolve it by the exact key below.
      requireStorage(result.created || result.status == 409 || result.status == 412,
          "uncertain cut creation");
    }
    auto after = co_await capture(store);
    auto required = answered ? *answered : *pending;
    // A retained cut can have been pruned on a later open. Never infer
    // another answer from an older visible head.
    requireStorage(covers(after.plan, required, answered.has_value()),
        "selected history lacks the exact opening cut");
    co_await checkAuthority(store);
    if (!answered) {
      acknowledge(required);
      co_await emit({"cut-answer", key(FileKey{db, required}), {}, 0, 0, required.start});
    }
    co_return after;
  }

  // Even a successful GET cannot advance an expired or replaced opener.
  static kj::Promise<std::string> readPinned(const Database&, ObjectStore&, const ListedObject&,
      uint64_t offset, uint64_t size);
  kj::Promise<std::string> range(ObjectStore& objects, const ListedObject& item,
      uint64_t offset, uint64_t size) const;
  // Only release the original request after the complete held history
  // has been verified, saved and delivered to the uploader.
  template <class Store>
  kj::Promise<void> serve(Store& store, const VerifiedHistory& image,
      std::function<bool()> admitted = {}, std::function<void()> publish = {}) const {
    auto cut = holder.answeredCut(db);
    const auto& plan = image.plan();
    KJ_REQUIRE(image.database() == db && cut && holder.cutAnswered(db, term), "unproved opening image");
    KJ_REQUIRE(covers(plan, *cut, true), "verified history lacks the opening cut");
    co_await emit({"serve", {}, {}, 0, 0, plan.through});
    co_await checkAuthority(store);
    KJ_REQUIRE(!admitted || admitted(), "database admission revoked");
    if (publish) publish();
    local.serve();
  }

private:
  Database db;
  Term term;
  ShardOpenings& holder;
  LocalDatabase& local;
  Check marker;
  OpenObserve observe;

  template <class Store>
  kj::Promise<void> checkAuthority(Store& store, bool writing = false) const {
    live();
    if (db.number) {
      auto deleted = co_await store.facetDeleted({db, true});
      KJ_REQUIRE(!deleted, "permanently deleted facet");
    }
    auto current = co_await (writing ? store.latest(term) : store.serves(term));
    KJ_REQUIRE(current, "open term superseded");
    live();
  }
  bool covers(const ReadPlan& plan, const File& cut, bool answered) const {
    if (!plan.cutChain.empty() && plan.cutChain.front().term >= cut.term)
      return plan.cutChain.front() == cut;
    return answered && plan.snapshot && snapshotCoversCut(*plan.snapshot, cut, term);
  }
  void acknowledge(const File& cut) {
    live();
    local.acknowledgeCut(cut);
    holder.answered({db, cut}, term);
  }
  kj::Promise<Directory> capture(OpenStore& store, std::optional<File> pending = {});
};

}  // namespace coworkerd::data
