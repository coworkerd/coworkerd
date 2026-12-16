#pragma once

#include "partner-coverage.h"

#include <map>
#include <optional>
#include <span>
#include <string>
#include <tuple>

namespace coworkerd::data {

// LOG builds one value per sample. Supply each current or retained history
// once, with the shard count from its namespace registration. No references
// to writers, histories or registrations survive add().
class DataAccounting {
public:
  void add(const SizeHistory&, uint32_t shardCount);

  struct PendingWrites {
    uint64_t databases = 0;
    uint64_t heldBytes = 0;  // excess still recoverable after a shrink
  };
  PendingWrites pending(const Shard&, Term) const;

private:
  std::map<std::tuple<std::string, uint32_t, Term>, PendingWrites> byTerm;
};

// durableLog.data in node state. Independent samples can straddle a
// takeover. Never attribute a different term's pending writes to this
// OPEN. An unavailable LOG sample is distinct from an empty one.
std::string dataStateJson(std::span<const OpenDataState> open,
    std::span<const WaitingShard> waiting, const std::optional<DataAccounting>& accounting);

}  // namespace coworkerd::data
