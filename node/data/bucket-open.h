#pragma once

#include "state/bucket-marker.h"
#include "lazy-open.h"

#include <kj/debug.h>

#include <string_view>
#include <utility>
#include <vector>

namespace coworkerd { class ListingProgress; }

namespace coworkerd::data {

// docs/durable-data-format.md §§2, 3, 6.5. Bind one lazy open to its
// database and original term. The store and local database outlive it.
// The cut's name carries the whole decision. Its body is the same verified
// state::formatOnlyBody used for the other immutable markers.
template <typename Objects, typename Progress = ListingProgress>
class BucketOpenStore final: public OpenStore {
public:
  BucketOpenStore(Objects& objects, LocalDatabase& local, Database database, Term term,
      const state::Bucket& expected)
      : objects(objects), local(local), database(std::move(database)), term(term),
        formatBody(state::formatOnlyBody(expected.format)) {}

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
    cursor = page.nextToken;
    more = !cursor.empty();
    co_return page;
  }

  kj::Promise<bool> facetDeleted(FacetKey mark) override {
    checkScope(mark.database);
    KJ_REQUIRE(mark.deleted, "expected a facet deletion mark");
    auto deleted = co_await objects.exists(key(mark));
    checkLive();
    co_return deleted;
  }

  kj::Promise<CreateResult> createCutOnce(FileKey cut) override {
    checkScope(cut.database);
    KJ_REQUIRE(cut.file.kind == File::CUT && cut.file.term == term, "unrelated cut");
    KJ_REQUIRE(local.sentCut(term) == cut.file, "cut differs from the recorded intent");
    // Only lazy open can decide to retry. Preserve 409, 412 and unknown
    // outcomes so it can look for this exact name under a live lease.
    auto result = co_await objects.createOnce(key(cut), formatBody);
    checkLive();
    co_return result;
  }

private:
  Objects& objects;
  LocalDatabase& local;
  Database database;
  Term term;
  std::string formatBody, cursor;
  std::optional<Progress> scan;
  bool listing = false;

  void checkLive() const { KJ_REQUIRE(local.openAndLeased(term), "database open lost its term"); }
  void checkScope(const Database& scope) const {
    KJ_REQUIRE(scope == database, "unrelated database");
    checkLive();
  }
};

}  // namespace coworkerd::data
