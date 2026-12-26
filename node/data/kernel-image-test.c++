#include "kernel-image.h"

#include <array>

namespace {
using namespace coworkerd::data;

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
  if (!ok) throw std::logic_error("wrong image checksum");
}

void reject(auto run) {
  try { run(); } catch (const std::runtime_error&) { return; }
  throw std::logic_error("accepted pages before the first commit");
}

}  // namespace

int main() {
  std::array pages{ltx::checksums().pageChecksum(1, std::string(512, 0))};
  expect(kernelChecksum(Snapshot{}) == ltx::checksums().databaseChecksum(512, pages));
  expect(kernelChecksum(Snapshot{0, 0}) == 0);
  expect(kernelChecksum(Snapshot{7, 0}) == (1ull << 63));
  reject([] { kernelChecksum(Snapshot{0, 1}); });
}
