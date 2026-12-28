#pragma once

#include "facet-marker.h"
#include "state/bucket-marker.h"
#include "keys.h"
#include "object-store.h"

#include <kj/debug.h>

#include <functional>
#include <map>
#include <set>
#include <string_view>
#include <utility>
#include <vector>

namespace coworkerd::data {

// docs/durable-data-format.md §2. The key supplies the database number.
// A child keeps its parent's bucket number even if a local slot is reused.
struct FacetName {
  uint32_t parent;
  std::string name;
  bool operator==(const FacetName&) const = default;
};
std::string encodeFacet(const FacetName&, uint64_t format);
std::optional<FacetName> decodeFacet(std::string_view, uint64_t format);

enum class FacetAccess { LOOKUP, CREATE };

// Bind to one object and the original owner's live term. The caller checks
// the namespace and serializes changes to this object's local facet tree.
// This is only a mapping. A deletion request leaves the name occupied.
// Lazy open must settle requests before the first cut, and a pending
// deletion keeps admission closed until the permanent mark is confirmed.
template <typename Objects, typename Progress = ListingProgress>
class FacetRegistry {
public:
  // `beforeCreate`: asks the bucket for the owner's place before a new name.
  FacetRegistry(Objects& objects, Object object, const state::Bucket& expected, std::function<bool()> live,
      std::function<kj::Promise<void>()> beforeCreate = {})
      : objects(objects), object(std::move(object)), format(expected.format), live(std::move(live)),
        beforeCreate(std::move(beforeCreate)) {}

  // Size preparation uses the same paged registry walk. A deletion
  // request alone does not remove a number. First open still has to
  // resolve that request and verify an answered cut for each cold entry.
  kj::Promise<std::vector<Database>> unmarked() {
    auto scan = co_await list();
    checkLive();
    std::vector<Database> result;
    result.reserve(scan.parents.size());
    for (auto& entry: scan.parents) result.push_back({object, entry.first});
    co_return result;
  }

  // Parents are always allocated before their children. Build the
  // transitive closure in number order, including cold databases with
  // no local handle. Completing in reverse order leaves a live path to
  // each unfinished child if a pass stops between permanent marks.
  kj::Promise<std::vector<Database>> descendants(uint32_t parent,
      std::optional<std::string> missingName = {}, bool sealed = false) {
    auto scan = co_await list();
    std::set<uint32_t> below;
    if (!missingName) below.insert(parent);
    std::map<uint32_t, uint32_t> bridges;
    std::vector<Database> result;
    for (auto& [number, ancestor]: scan.parents) {
      auto entry = decodeFacet(co_await read(number), format);
      requireStorage(entry.has_value() && entry->parent < number, "invalid facet registration");
      ancestor = entry->parent;
      // An opener can settle a parent's older request first. Its
      // registration remains permanent. Follow only missing links
      // needed by unmarked descendants, memoizing the live ancestor.
      auto at = ancestor;
      std::vector<uint32_t> path;
      while (at && !below.contains(at) && !scan.parents.contains(at)) {
        if (auto known = bridges.find(at); known != bridges.end()) {
          at = known->second;
          break;
        }
        auto link = decodeFacet(co_await read(at), format);
        requireStorage(link.has_value() && link->parent < at, "invalid deleted facet registration");
        // Retrying a delete by name after the parent mark landed can
        // still find unmarked children through its original registration.
        if (missingName && link->parent == parent && link->name == *missingName) {
          auto mark = key(FacetKey{{object, at}, true});
          requireStorage(co_await facetMarkerPresent(objects, std::move(mark)), "missing parent mark");
          checkLive();
          below.insert(at);
          break;
        }
        path.push_back(at);
        at = link->parent;
      }
      for (auto n: path) bridges.emplace(n, at);
      if (below.contains(at)) {
        below.insert(number);
        result.push_back({object, number});
      }
    }
    // A first-open settlement has already verified the exact mark.
    if (!sealed) co_await checkPath(scan, parent);
    checkLive();
    co_return result;
  }

  // Only the owner of the object adds a name or takes one away. It reads
  // them once in its term and keeps them. Each number is checked once for
  // the permanent mark of an earlier owner that landed late.
  kj::Promise<std::optional<Database>> resolve(FacetName wanted, FacetAccess access) {
    if (!known) {
      auto scan = co_await list();
      std::map<uint32_t, FacetName> names;
      for (auto& [number, parent]: scan.parents) {
        auto entry = decodeFacet(co_await read(number), format);
        requireStorage(entry.has_value() && entry->parent < number, "invalid facet registration");
        parent = entry->parent;
        for (auto& [_, other]: names) requireStorage(other != *entry, "duplicate active facet");
        names.emplace(number, std::move(*entry));
      }
      known.emplace(Known{std::move(scan), std::move(names)});
    }
    checkLive();
    std::optional<Database> match;
    for (auto& [number, name]: known->names) if (name == wanted) match = Database{object, number};
    auto& scan = known->scan;
    auto named = match ? match->number : wanted.parent;
    if (named && !known->checked.contains(named)) {
      co_await checkPath(scan, named);
      checkLive();
      known->checked.insert(named);
    }
    if (match || access == FacetAccess::LOOKUP) co_return match;

    KJ_REQUIRE(scan.highest != UINT32_MAX, "no unused facet number");
    Database next{object, scan.highest + 1};
    auto bytes = encodeFacet(wanted, format);
    auto path = key(FacetKey{next, false});
    if (beforeCreate) co_await beforeCreate();
    checkLive();
    // Whatever becomes of this request, look again unless it is certain.
    auto before = std::move(*known);
    known.reset();
    bool created = false;
    try {
      created = (co_await objects.createOnce(std::move(path), bytes)).created;
    } catch (const kj::Exception& e) {
      if (!isWriteOutcomeUnknown(e)) throw;
    }
    checkLive();
    // A conflicting or still pending create needs a fresh scan. Never
    // choose another number on the strength of an ambiguous reply.
    if (!created) requireStorage(co_await read(next.number) == bytes, "different facet won creation");
    before.scan.highest = next.number;
    before.scan.parents.emplace(next.number, wanted.parent);
    before.names.emplace(next.number, std::move(wanted));
    co_await checkPath(before.scan, next.number);
    checkLive();
    before.checked.insert(next.number);
    known = std::move(before);
    co_return next;
  }

  // Read the names again at the next use.
  void refresh() { known.reset(); }

  // The permanent mark of this number is confirmed. Never use it again.
  void deleted(const Database& db) {
    if (!known) return;
    known->scan.parents.erase(db.number);
    known->names.erase(db.number);
    known->checked.erase(db.number);
  }

private:
  struct Scan {
    uint32_t highest = 0;
    std::map<uint32_t, uint32_t> parents;
  };
  struct Known {
    Scan scan;
    std::map<uint32_t, FacetName> names;
    std::set<uint32_t> checked = {};
  };
  std::optional<Known> known;
  Objects& objects;
  Object object;
  uint64_t format;
  std::function<bool()> live;
  std::function<kj::Promise<void>()> beforeCreate;

  void checkLive() const { KJ_REQUIRE(live(), "facet owner lost its term"); }

  kj::Promise<Scan> list() {
    auto prefix = facetsPrefix(object);
    Scan scan;
    Progress progress;
    std::string token;
    do {
      checkLive();
      auto page = co_await objects.listPage(prefix, 1000, token);
      checkLive();
      progress.advance(page.nextToken);
      requireStorage(page.commonPrefixes.empty(), "incomplete facet listing");
      for (const auto& item: page.objects) {
        requireStorage(item.key.starts_with(prefix), "unrelated facet listing");
        auto parsed = parseKey(item.key);
        auto facet = parsed ? std::get_if<FacetKey>(&*parsed) : nullptr;
        if (!facet) continue;
        // Ordered keys place the mark after its entry, possibly on the
        // next page. Retain only live numbers and the allocation floor.
        auto number = facet->database.number;
        requireStorage(number > scan.highest || (number == scan.highest && facet->deleted),
            "unordered facet listing");
        scan.highest = number;
        if (facet->deleted) scan.parents.erase(number);
        else scan.parents.emplace(number, 0);
      }
      token = std::move(page.nextToken);
    } while (!token.empty());
    co_return scan;
  }

  kj::Promise<std::string> read(uint32_t number) {
    checkLive();
    auto path = key(FacetKey{{object, number}, false});
    auto response = co_await objects.get(std::move(path));
    checkLive();
    requireStorage(response.status == 200, "cannot read facet registration");
    co_return std::move(response.bytes);
  }

  // A deletion can land during the listing, the create or its read-back.
  // A recreated parent has a different number and cannot stand in for it.
  kj::Promise<void> checkPath(const Scan& scan, uint32_t number) {
    while (number) {
      auto it = scan.parents.find(number);
      KJ_REQUIRE(it != scan.parents.end(), "missing or deleted parent facet");
      checkLive();
      auto path = key(FacetKey{{object, number}, true});
      auto marked = co_await facetMarkerPresent(objects, std::move(path));
      checkLive();
      KJ_REQUIRE(!marked, "facet was deleted");
      number = it->second;
    }
  }
};

}  // namespace coworkerd::data
