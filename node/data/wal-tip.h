#pragma once

#include <array>
#include <cstdint>
#include <optional>
#include <string>

namespace coworkerd::data {

// The logical database and owner come from the registered open. The
// storage id selects the same physical file within that binding. Never
// accept a filesystem path from the child.
struct WalTip {
  std::string storageId;
  uint64_t openId, through;
  uint32_t pageSize, frames;
  std::array<unsigned char, 16> end;
  bool operator==(const WalTip&) const = default;
};
// Only a validated, confirmed shipper delivery can advance this tip.
class WalDelivery {
public:
  const std::optional<WalTip>& last() const { return tip; }
  // The kernel asks before it folds the WAL into the main file: first with
  // the confirmed tip, then with no frames. Any other position is refused.
  bool recorded(const WalTip& at) {
    if (!tip) return false;
    auto expected = *tip;
    expected.openId = at.openId;
    if (!at.frames) {
      expected.frames = 0;
      expected.end = {};
    }
    if (expected != at) return false;
    tip = at;
    return true;
  }

private:
  friend class WriterFrames;
  std::optional<WalTip> tip;
};

}  // namespace coworkerd::data
