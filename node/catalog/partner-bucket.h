#pragma once

#include "../data/partner-log.h"
#include "../data/read-rules.h"
#include "object-store.h"

#include <kj/debug.h>

#include <bit>

namespace coworkerd::catalog {

// Three PartnerIO reads on one checked bucket. Share marks with every
// publication on this log loop, including publications under another term.
// The file reader pins the supplied strong validator on every range and
// streams the codec's pages back to this loop before resolving. Cancellation
// must detach the callback. No owner grant or cut is acquired here.
template <class Marks>
class PartnerBucket {
public:
  using Read = std::function<kj::Promise<std::optional<data::ltx::Metadata>>(
      data::FileKey, ListedObject, const data::ltx::Codec&, data::ltx::Page)>;

  PartnerBucket(Marks& marks, Read read): marks(marks), read(std::move(read)) {
    KJ_REQUIRE(bool(this->read), "missing partner file reader");
  }
  KJ_DISALLOW_COPY_AND_MOVE(PartnerBucket);

  kj::Promise<bool> facetDeleted(data::Database db) {
    KJ_REQUIRE(db.number, "expected a facet");
    co_return co_await marks.deleted(db);
  }

  // PartnerLog owns the cursor history and compares whole scans. Retain
  // unknown names for that comparison, even on a page without a known file.
  kj::Promise<data::PartnerListingPage> listDatabase(data::Database db, std::string cursor) {
    auto prefix = data::databasePrefix(db);
    auto page = co_await marks.objects.listPage(prefix, 1000, std::move(cursor));
    requireStorage(page.commonPrefixes.empty() && page.objects.size() <= 1000, "invalid database page");
    data::PartnerListingPage out{{}, std::move(page.nextToken)};
    for (auto& item: page.objects) {
      requireStorage(item.key.starts_with(prefix), "foreign partner database entry");
      item.key.erase(0, prefix.size());
      requireStorage(out.files.empty() || out.files.back().name < item.key, "unordered database page");
      out.files.push_back({std::move(item.key), std::move(item.etag), item.size});
    }
    co_return out;
  }

  kj::Promise<std::optional<data::PartnerImage>> verifyChain(
      data::PartnerPosition position, std::vector<std::string> names) {
    KJ_REQUIRE(position.through && position.term.generation && position.term.number,
        "missing partner predecessor");
    auto plan = select(names);
    // The entire agreed directory decides eligibility. Truncating it to
    // the requested end first could revive a file behind a later cut.
    Image image;
    if (plan.snapshot) {
      if (plan.snapshot->end > position.through && plan.snapshot->term != position.term)
        co_return std::nullopt;
      co_await apply(image, {position.database, *plan.snapshot});
    }
    for (const auto& log: plan.logs) {
      if (image.point.through >= position.through) break;
      if (log.end > position.through && log.term != position.term) co_return std::nullopt;
      co_await apply(image, {position.database, log});
    }
    if (image.point.through < position.through) co_return std::nullopt;
    co_return image.point;
  }

private:
  Marks& marks;
  Read read;

  static data::ReadPlan select(const std::vector<std::string>& names) {
    for (size_t i = 1; i < names.size(); ++i)
      requireStorage(names[i - 1] < names[i], "unordered partner listing");
    auto planner = data::newPlanner();
    enum Pass { BOUNDARIES, LOGS, ALL };
    auto feed = [&](Pass pass) {
      for (std::string_view name: names) {
        if (pass != ALL) {
          auto file = data::parseFileName(name);
          if (!file) continue;
          bool log = file->kind == data::File::SMALL_LOG || file->kind == data::File::MERGED_LOG;
          if (log != (pass == LOGS)) continue;
        }
        planner->add({&name, 1});
      }
    };
    feed(BOUNDARIES);
    planner->beginLogs();
    feed(LOGS);
    while (planner->repeat()) feed(ALL);
    auto plan = planner->finish();
    requireStorage(std::holds_alternative<data::ReadPlan>(plan), "cannot establish partner chain");
    return std::get<data::ReadPlan>(std::move(plan));
  }

  // Keep one checksum per page, never the page bytes. Only decoded pages
  // grow the vector. A size change needs every page of the new image.
  struct Image {
    data::PartnerImage point{};
    std::vector<uint64_t> sums;
  };

  kj::Promise<void> apply(Image& image, data::FileKey selected) {
    const auto& file = selected.file;
    auto name = data::key(selected);
    auto head = co_await marks.objects.headObject(name);
    requireStorage(head && head->key == name && head->size && ObjectStore::strongETag(head->etag),
        "cannot pin partner file");
    auto& sums = image.sums;
    uint64_t checksum = image.point.checksum;
    uint32_t width = 0, last = 0;
    auto page = [&](uint32_t number, std::string_view bytes) {
      if (!width) {
        requireStorage(bytes.size() >= 512 && bytes.size() <= 65536 && std::has_single_bit(bytes.size()),
            "invalid partner page size");
        width = bytes.size();
        if (image.point.pageSize != width || file.start == 1) {
          sums.clear();
          checksum = data::ltx::databaseChecksum(width, {});
        }
      }
      auto lock = 0x40000000u / width + 1;
      requireStorage(bytes.size() == width && number > last && number != lock, "invalid partner page");
      if (number > sums.size()) {
        if (sums.size() + 1 == lock) sums.push_back(0);
        requireStorage(number == sums.size() + 1, "missing partner page");
        sums.push_back(0);
      }
      uint64_t next = data::ltx::pageChecksum(number, bytes);
      checksum = data::ltx::replacePage(checksum, sums[number - 1], next);
      sums[number - 1] = next;
      last = number;
    };
    auto meta = co_await read(selected, std::move(*head), data::ltx::codec(), page);
    requireStorage(meta.has_value(), "changed partner file");
    const auto& h = meta->header;
    requireStorage(h.first == file.start && h.last == file.end && h.first - 1 <= image.point.through &&
        h.last > image.point.through && h.pageSize >= 512 && h.pageSize <= 65536 &&
        std::has_single_bit(h.pageSize) && (!width || h.pageSize == width) && last <= h.pageCount,
        "invalid partner file header");
    requireStorage(h.first - 1 != image.point.through || h.preChecksum == image.point.checksum,
        "wrong partner predecessor");
    auto lock = 0x40000000u / h.pageSize + 1;
    if (!h.pageCount) {
      checksum = data::ltx::databaseChecksum(h.pageSize, {});
    } else {
      requireStorage((width || h.pageSize == image.point.pageSize) &&
          (sums.size() >= h.pageCount || (h.pageCount == lock && sums.size() == lock - 1)),
          "incomplete partner image");
      for (size_t i = h.pageCount; i < sums.size(); ++i) {
        if (i + 1 != lock) checksum = data::ltx::replacePage(checksum, sums[i], 0);
      }
    }
    sums.resize(h.pageCount);
    requireStorage(checksum == meta->trailer.postChecksum, "wrong partner database checksum");
    image.point = {h.last, checksum, h.pageSize};
  }
};

}  // namespace coworkerd::catalog
