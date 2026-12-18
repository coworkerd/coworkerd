#include "cached-position.h"

#include <future>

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

// Pause at the final liveness check between comparing WAL 2 and
// committing logical 2. RECORD 3 must not pass the pending rename.
void concurrentReplacement() {
  auto dir = kj::newInMemoryDirectory(kj::systemPreciseCalendarClock());
  CachedPosition read{bucket, owner, term};
  auto save = read;
  FileKey file{db, {File::SMALL_LOG, 2, 2, term}};
  save.save = LocalCheckpoint{{term, 2, 42}, VerifiedEndpoint{file, "etag", 1500, 42, 4096, 5}};
  WalCursor wal{{std::string(64, 'c'), 5, 2, 4096, 7, {2, 3}}, 42};
  read.cursor(*dir, db, "boot", [] {}, wal);
  auto newer = wal;
  ++newer.tip.through;
  ++newer.checksum;
  std::future<bool> writer;
  unsigned checks = 0;
  auto pause = [&] {
    if (++checks != 4) return;  // run, cursor, readReceipt, then the rename.
    std::promise<void> started;
    auto ready = started.get_future();
    writer = std::async(std::launch::async, [&, signal = std::move(started)]() mutable {
      bool first = true;
      read.cursor(*dir, db, "boot", [&] {
        if (std::exchange(first, false)) signal.set_value();
      }, newer);
      auto installed = read.run(*dir, db, "boot", [] {});
      return installed && installed->position.through == 2;
    });
    ready.wait();
    writer.wait_for(std::chrono::milliseconds(50));
  };
  auto installed = save.run(*dir, db, "boot", pause, wal);
  KJ_REQUIRE(installed.has_value() && writer.valid() && writer.get(),
      "physical replacement passed the logical rename");
  KJ_REQUIRE(read.cursor(*dir, db, "boot", [] {}) == newer);
}
}  // namespace

int main() {
  replacedCursor();
  concurrentReplacement();
}
