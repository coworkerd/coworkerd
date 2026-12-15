#pragma once

#include "facet-marker.h"
#include "bucket-history.h"
#include "ltx.h"
#include "object-store.h"

#include <kj/debug.h>

#include <algorithm>
#include <map>

namespace coworkerd::data::test {

// Isolated fixture only. Run on the reader's own event loop. Keep the
// actual keys (including unknown names), page clocks and staged image for
// comparison with SQL. No owner state or client receipt selects a file.
struct Replay {
  std::vector<ListedObject> listing;
  VerifiedHistory history;
  uint32_t pageSize;
  std::vector<std::string> pages;
};

template <class Objects, class Progress = ListingProgress>
Replay replayDatabase(Objects& objects, const Database& db, const ltx::Codec& codec,
    const ltx::Checksums& sums, kj::WaitScope& wait) {
  auto checkFacet = [&] {
    KJ_REQUIRE(!db.number || !facetMarkerPresent(objects, key(FacetKey{db, true})).wait(wait), "deleted facet");
  };
  auto prefix = databasePrefix(db);
  auto capture = [&] {
    Progress progress;
    std::vector<ListedObject> items;
    std::string cursor;
    do {
      auto page = objects.listPage(prefix, 1000, cursor).wait(wait);
      progress.advance(page.nextToken);
      KJ_REQUIRE(page.commonPrefixes.empty(), "partial history listing");
      for (auto& item: page.objects) {
        KJ_REQUIRE(item.key.starts_with(prefix), "another database in listing");
        item.pageDateUnixMs = page.dateUnixMs;
        items.push_back(std::move(item));
      }
      cursor = std::move(page.nextToken);
    } while (!cursor.empty());
    return items;
  };
  checkFacet();
  auto first = capture();
  auto listing = capture();
  KJ_REQUIRE(std::ranges::equal(first, listing, {}, &ListedObject::key, &ListedObject::key),
      "unstable history, restart both scans");

  uint32_t pageSize = 0;
  std::vector<std::string> pages;
  auto apply = [&](const FileKey& id, const ListedObject& item) {
    auto read = [&](uint64_t offset, uint64_t size) {
      auto part = objects.getRange(item.key, offset, size, item.etag).wait(wait);
      KJ_REQUIRE(part.status == 206 && part.etag == item.etag && part.bytes.size() == size,
          "changed object, discard the staged image");
      return std::move(part.bytes);
    };
    std::map<uint32_t, std::string> changes;
    auto metadata = codec.read(item.size, read, [&](uint32_t page, std::string_view bytes) {
      changes.insert_or_assign(page, bytes);
    });
    const auto& h = metadata.header;
    KJ_REQUIRE(h.first == id.file.start && h.last == id.file.end && h.pageSize, "LTX identity mismatch");
    // A file at a new page size must replace every non-lock page (§8).
    // Keep the chain's pre-checksum even though no old page can survive.
    if (pageSize != h.pageSize) pages.clear();
    pageSize = h.pageSize;
    auto lock = 0x40000000u / pageSize + 1;
    KJ_REQUIRE(h.pageCount <= pages.size() + changes.size() + 1, "missing page images");
    pages.resize(h.pageCount);
    for (auto& [number, bytes]: changes) {
      KJ_REQUIRE(number && number <= h.pageCount && number != lock && bytes.size() == pageSize);
      pages[number - 1] = std::move(bytes);
    }
    std::vector<uint64_t> checksums(pages.size());
    for (size_t i = 0; i < pages.size(); ++i) {
      if (i + 1 == lock) {
        pages[i].assign(pageSize, 0);
      } else {
        KJ_REQUIRE(pages[i].size() == pageSize, "missing page image");
        checksums[i] = sums.pageChecksum(i + 1, pages[i]);
      }
    }
    return AppliedFile{{true, h.preChecksum, metadata.trailer.postChecksum,
        sums.databaseChecksum(pageSize, checksums)}, pageSize, h.pageCount, changes.size()};
  };
  VerifiedHistory::Pin pin;
  if constexpr (requires { objects.headObject(std::string{}); }) {
    pin = [&](const std::string& name) { return objects.headObject(name).wait(wait); };
  }
  auto result = VerifiedHistory::resolve(db, listing, apply, pin);
  if (auto failure = std::get_if<ReadFailure>(&result); failure && failure->reason == ReadFailure::GAP) {
    auto fresh = capture();
    KJ_REQUIRE(std::ranges::equal(listing, fresh, {}, &ListedObject::key, &ListedObject::key),
        "changed history after gap, restart both scans");
    listing = std::move(fresh);
    result = VerifiedHistory::resolve(db, listing, apply, pin);
  }
  if (auto failure = std::get_if<ReadFailure>(&result)) {
    KJ_FAIL_REQUIRE("unverified history", static_cast<int>(failure->reason), failure->through);
  }
  checkFacet();
  return {std::move(listing), std::get<VerifiedHistory>(std::move(result)), pageSize, std::move(pages)};
}

template <class Objects>
Replay replayDatabase(Objects& objects, const Database& db, kj::WaitScope& wait) {
  return replayDatabase(objects, db, ltx::codec(), ltx::checksums(), wait);
}

}  // namespace coworkerd::data::test
