#pragma once

#include "lazy-open.h"

#include <kj/debug.h>

#include <string_view>
#include <utility>
#include <vector>

namespace coworkerd::data {

// docs/durable-data-format.md §§2, 3, 6.5. Bind one lazy open to its
// database and original term. The store and local database outlive it.
// The cut's name carries the whole decision. Its body is the same verified
// state::formatOnlyBody used for the other immutable markers.
template <typename Objects>
class BucketOpenStore final: public OpenStore {
public:
  BucketOpenStore(Objects& objects, LocalDatabase& local, Database database, Term term, std::string formatBody)
      : objects(objects), local(local), database(std::move(database)), term(term),
        formatBody(std::move(formatBody)) {}

  kj::Promise<ObjectListingPage> list(Database scope, std::string continuation) override {
    checkScope(scope);
    auto prefix = databasePrefix(scope);
    auto page = co_await objects.listPage(prefix, 1000, continuation);
    checkLive();
    requireStorage(page.commonPrefixes.empty(), "incomplete database listing");
    requireStorage(page.nextToken.empty() || page.nextToken != continuation, "stalled database listing");
    // Keep full keys and their own page metadata. Unknown names must
    // never count as evidence of a cut, even on a page with no other keys.
    std::erase_if(page.objects, [&](const ListedObject& item) {
      requireStorage(item.key.starts_with(prefix), "key outside database listing");
      return !parseFileName(std::string_view(item.key).substr(prefix.size())).has_value();
    });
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
  std::string formatBody;

  void checkLive() const { KJ_REQUIRE(local.openAndLeased(term), "database open lost its term"); }
  void checkScope(const Database& scope) const {
    KJ_REQUIRE(scope == database, "unrelated database");
    checkLive();
  }
};

}  // namespace coworkerd::data
