#pragma once

#include "object-store.h"
#include "read-rules.h"

#include <utility>

namespace coworkerd::data {

// Shared by lazy open, upload, retention and independent recovery. Every
// planner and coverage cursor belongs to one query.
const ReadRules& bucketReadRules();

// Evidence from a single complete, immutable capture of a database.
// The caller owns the capture in key order. On GAP start a fresh scan.
// A reader without a term first checks two consecutive complete scans.
// Apply stages pages under the supplied strong ETag and reports the
// checksum of the resulting image. Discard that image on any failure.
class VerifiedHistory {
public:
  using Apply = std::function<Verification(const FileKey&, const ListedObject&)>;
  static std::variant<VerifiedHistory, ReadFailure> resolve(
      Database, std::span<const ListedObject>, const Apply&);

  const Database& database() const { return db; }
  const ReadPlan& plan() const { return selected; }
  uint64_t checksum() const { return sum; }

private:
  VerifiedHistory(Database db, ReadPlan plan, uint64_t checksum)
      : db(std::move(db)), selected(std::move(plan)), sum(checksum) {}
  Database db;
  ReadPlan selected;
  uint64_t sum;
};

}  // namespace coworkerd::data
