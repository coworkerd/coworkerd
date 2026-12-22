#pragma once

#include "departure.h"
#include "owner-registration.h"

namespace coworkerd::data {

// The encoder can suspend between reading a record and dispatching a
// conditional PUT. Authorize that PUT after encoding and the hint, at
// the only write boundary this old-term adapter exposes.
class RetainedPut final: public UploadStore {
public:
  RetainedPut(UploadStore& store, ObjectStore& objects, const Handover::Stream& target,
      std::function<bool()> live, PublicationSend send, std::function<kj::Promise<void>(FileKey)> afterPut = {})
      : store(store), objects(objects), target(target), live(std::move(live)),
        send(std::move(send)), afterPut(std::move(afterPut)) {}

  kj::Promise<void> verifyFacet(const Database& db, const ReadPlan& plan, uint64_t format) {
    KJ_REQUIRE(live() && db == target.database && db.number && (plan.snapshot || !plan.cutChain.empty()));
    auto boundary = plan.cutChain.empty() ? plan.snapshot->term : plan.cutChain.front().term;
    if (plan.snapshot) boundary = std::max(boundary, plan.snapshot->term);
    KJ_REQUIRE(boundary <= target.term);
    auto current = [&] { KJ_REQUIRE(live()); };
    KJ_REQUIRE(!(co_await pendingFacetRequest(objects, db, boundary, current)), "unresolved facet request");

    // Each immutable number names exactly one parent and name. Follow
    // that path only, never a replacement that reused a deleted name.
    for (auto at = db; at.number;) {
      auto response = co_await objects.get(key(FacetKey{at, false}));
      KJ_REQUIRE(live() && response.status == 200, "missing retained facet registration");
      auto entry = decodeFacet(response.bytes, format);
      KJ_REQUIRE(entry.has_value() && entry->parent < at.number, "invalid retained facet registration");
      KJ_REQUIRE(!(co_await facetMarkerPresent(objects, key(FacetKey{at, true}))), "facet was deleted");
      current();
      at.number = entry->parent;
    }
  }

  kj::Promise<CreateResult> createSmallLog(FileKey file, std::string bytes) override {
    check(file);
    CreateResult result;
    co_await send([&]() -> kj::Promise<void> {
      check(file);
      if (file.database.number) {
        // Authorization may itself suspend for bucket reads.
        auto mark = key(FacetKey{file.database, true});
        KJ_REQUIRE(!(co_await facetMarkerPresent(objects, std::move(mark))), "facet was deleted");
        check(file);
      }
      result = co_await store.createSmallLog(file, std::move(bytes));
    });
    if (result.created && afterPut) co_await afterPut(file);
    co_return result;
  }
  kj::Promise<std::optional<ListedObject>> probe(FileKey file) override {
    check(file);
    return store.probe(std::move(file));
  }

  kj::Promise<ObjectListingPage> list(Database, std::string) override { KJ_UNREACHABLE; }
  kj::Promise<std::optional<ListedObject>> replacement(FileKey) override { KJ_UNREACHABLE; }
  kj::Promise<std::string> range(FileKey, uint64_t, uint64_t, std::string) override { KJ_UNREACHABLE; }
  kj::Promise<std::string> begin(FileKey) override { KJ_UNREACHABLE; }
  kj::Promise<std::string> part(FileKey, std::string, uint32_t, std::string) override { KJ_UNREACHABLE; }
  kj::Promise<void> complete(FileKey, std::string, std::vector<std::string> etags) override { KJ_UNREACHABLE; }
  kj::Promise<bool> abort(FileKey, std::string) override { KJ_UNREACHABLE; }
  kj::Promise<MultipartCandidates> multipart(Database, std::string,
      std::string) override { KJ_UNREACHABLE; }
  kj::Promise<void> remove(FileKey) override { KJ_UNREACHABLE; }
  kj::Promise<CreateResult> markFacetIntent(FacetIntentKey) override { KJ_UNREACHABLE; }
  kj::Promise<bool> facetIntentPresent(FacetIntentKey) override { KJ_UNREACHABLE; }
  kj::Promise<void> removeFacetIntent(FacetIntentKey) override { KJ_UNREACHABLE; }
  kj::Promise<CreateResult> markFacetDeleted(FacetKey) override { KJ_UNREACHABLE; }
  kj::Promise<bool> facetDeleted(FacetKey) override { KJ_UNREACHABLE; }
  kj::Promise<void> removeFacetObject(Database, std::string) override { KJ_UNREACHABLE; }

private:
  void check(const FileKey& file) const {
    KJ_REQUIRE(live() && file.database == target.database && file.file.term == target.term &&
        file.file.kind == File::SMALL_LOG && file.file.start && file.file.start <= file.file.end &&
        file.file.end <= target.through, "outside retained database");
  }
  UploadStore& store;
  ObjectStore& objects;
  const Handover::Stream& target;
  std::function<bool()> live;
  PublicationSend send;
  std::function<kj::Promise<void>(FileKey)> afterPut;
};

}  // namespace coworkerd::data
