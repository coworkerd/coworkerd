#include "recovered-position.h"

#include <stdexcept>

namespace {
using namespace coworkerd::data;
constexpr uint64_t empty = uint64_t{1} << 63;
struct Checks final: ltx::Checksums {
  uint64_t databaseChecksum(uint32_t size, std::span<const uint64_t> pages) const override {
    if (size != 4096 || !pages.empty()) throw std::runtime_error("unexpected page set");
    return empty;
  }
  uint64_t pageChecksum(uint32_t, std::string_view) const override {
    throw std::runtime_error("unexpected page");
  }
  uint64_t replacePage(uint64_t, uint64_t, uint64_t) const override {
    throw std::runtime_error("unexpected replacement");
  }
};

void reject(Term endpoint, uint64_t through, uint64_t checksum, uint32_t count) {
  try {
    recoverPosition({endpoint, through, checksum}, 4096, count, Checks{});
  } catch (const std::invalid_argument&) {
    return;
  }
  throw std::runtime_error("accepted inconsistent recovery evidence");
}
}  // namespace

int main() {
  for (auto input : {RecoveredDatabase{0, 0, 4096, 0}, RecoveredDatabase{15, empty, 4096, 0},
           RecoveredDatabase{16, empty + 1, 8192, 2}}) {
    auto endpoint = input.through ? Term{1, 4} : Term{};
    auto result = recoverPosition({endpoint, input.through, input.checksum}, input.pageSize, input.pageCount, Checks{});
    if (result.through != input.through || result.checksum != input.checksum ||
        result.pageSize != input.pageSize || result.pageCount != input.pageCount) {
      throw std::runtime_error("owner would continue from another database position");
    }
  }
  reject({}, 0, empty, 0);
  reject({}, 0, 0, 1);
  reject({1, 4}, 0, 0, 0);
  reject({1, 0}, 15, empty, 0);
  reject({0, 4}, 15, empty, 0);
  reject({1, 4}, 15, 0, 0);
  reject({1, 4}, 15, empty + 1, 0);
}
