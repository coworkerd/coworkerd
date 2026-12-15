#include "kernel-image.h"

#include <array>

namespace {
using namespace coworkerd::data;

struct Position {
  uint64_t through = 7;
  uint32_t pageSize = 512, frames = 2;
  std::array<unsigned char, 16> end{1,2,3,4, 5,6,7,8, 9,10,11,12, 13,14,15,16};
  uint32_t salt1 = 0x01020304, salt2 = 0x05060708;
  uint32_t checksum1 = 0x090a0b0c, checksum2 = 0x0d0e0f10;
};
struct Snapshot {
  uint64_t commit = 7;
  uint32_t count = 1, size = 512;
  uint64_t through() const { return commit; }
  uint32_t pageSize() const { return size; }
  uint32_t pageCount() const { return count; }
  void pages(auto visit) const {
    std::array<unsigned char, 512> bytes{};
    if (count) visit(1, bytes);
  }
};

void expect(bool ok) {
  if (!ok) throw std::logic_error("unverified WAL cursor");
}

void reject(auto run) {
  try { run(); } catch (const std::runtime_error&) { return; }
  throw std::logic_error("unverified reopen succeeded");
}
}  // namespace

int main() {
  Position saved, cursor;
  std::array pages{ltx::checksums().pageChecksum(1, std::string(512, 0))};
  auto sum = ltx::checksums().databaseChecksum(512, pages);
  expect(kernelChecksum(Snapshot{0, 0}) == 0);
  expect(kernelChecksum(Snapshot{7, 0}) == (1ull << 63));
  reject([] { kernelChecksum(Snapshot{0, 1}); });
  Snapshot image;
  bool exclusive = false, skip = false;
  unsigned reads = 0;
  auto run = [&] {
    return reopenKernelPrefix(saved, sum, [&](const Position& position, auto verify) {
      expect(&position == &saved);
      if (!skip) exclusive = verify(image);
      return 42;
    }, [&] {
      expect(exclusive);
      ++reads;
      return cursor;
    });
  };
  skip = true;
  reject(run);
  skip = false;
  ++image.commit;
  reject(run);
  --image.commit;
  image.size = 1024;
  reject(run);
  image.size = 512;
  ++sum;
  reject(run);
  --sum;
  expect(!reads);
  ++cursor.frames;
  reject(run);
  --cursor.frames;
  cursor.pageSize = 1024;
  reject(run);
  cursor.pageSize = saved.pageSize;
  for (auto field: {&Position::salt1, &Position::salt2, &Position::checksum1, &Position::checksum2}) {
    ++(cursor.*field);
    reject(run);
    --(cursor.*field);
  }
  auto [connection, prepared] = run();
  expect(connection == 42 && prepared.frames == saved.frames && reads == 7);
}
