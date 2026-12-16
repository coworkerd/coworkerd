#include "cached-position.h"

namespace {
using namespace coworkerd;
using namespace coworkerd::data;

const Database db{{std::string(64, 'a'), std::string(64, 'b')}, 0};
constexpr Term term{WRITE_GENERATION, 3};
const Member owner{"owner", 2};
const state::Bucket bucket{1, std::string(32, 'a')};

void replacedCursor() {
  auto dir = kj::newInMemoryDirectory(kj::systemPreciseCalendarClock());
  auto live = [] {};
  CachedPosition read{bucket, owner, term};
  auto save = read;
  auto select = [&](uint64_t n) {
    FileKey file{db, {File::SMALL_LOG, n, n, term}};
    save.save = LocalCheckpoint{{term, n, 42}, VerifiedEndpoint{file, "etag", 1500, 42, 4096, 5}};
  };
  select(1);
  save.run(*dir, db, "boot", live);
  select(2);
  WalCursor wal{{std::string(64, 'c'), 5, 2, 4096, 7, {2, 3}}, 42};
  read.cursor(*dir, db, "boot", live, wal);
  auto before = read.cursor(*dir, db, "boot", live);
  // The conditional read started with the original WAL. A backfill
  // arrived before it finished, with the same position and checksum.
  auto backfill = wal;
  backfill.tip.frames = 0;
  backfill.tip.end = {};
  read.cursor(*dir, db, "boot", live, backfill);
  KJ_REQUIRE(!save.run(*dir, db, "boot", live, before));
  KJ_REQUIRE(read.run(*dir, db, "boot", live)->position.through == 1);
  KJ_REQUIRE(save.run(*dir, db, "boot", live, backfill).has_value());
  KJ_REQUIRE(read.run(*dir, db, "boot", live)->position.through == 2 &&
      read.cursor(*dir, db, "boot", live) == backfill);
}
}  // namespace

int main() {
  replacedCursor();
}
