#pragma once

#include "owner-log.h"
#include "partner-coverage.h"

#include <map>
#include <optional>
#include <span>
#include <string>
#include <tuple>
#include <vector>

namespace coworkerd::data {

// CONTROL passes only values across the mailbox. LOG joins its own
// sample against the exact shard and OPEN in these rows.
struct DataState {
  std::vector<OpenDataState> open;
  std::vector<WaitingShard> waiting;
  std::vector<Shard> damaged, exhausted;
  std::string partnerGrants;  // JSON
};

// LOG builds one value per sample. Supply each current or retained history
// once, with the shard count from its namespace registration. No references
// to writers, histories or registrations survive add().
class DataAccounting {
public:
  void add(const SizeHistory& history, uint32_t shardCount, const OwnerLog& log) {
    const auto& size = history.current();
    addRetained(history, shardCount, log.confirmedThrough(size.database, size.term));
  }

  void observeSmallLogs(const Database&, uint64_t count);
  struct Maximum {
    uint64_t count = 0;
    std::string database;
  };
  const Maximum& maxSmallLogs() const { return maximum; }

  // If the log is detached, retain its exact cumulative position with
  // the history. Never reconstruct it from a caller's reply.
  void addRetained(const SizeHistory&, uint32_t shardCount, uint64_t confirmedThrough);

  struct PendingWrites {
    uint64_t databases = 0;
    uint64_t heldBytes = 0;  // excess still recoverable after a shrink
    void include(uint64_t excess);
  };
  PendingWrites pending(const Shard&, Term) const;

private:
  Maximum maximum;
  std::map<std::tuple<std::string, uint32_t, Term>, PendingWrites> byTerm;
};

// durableLog.data in node state. Independent samples can straddle a
// takeover. Never attribute a different term's pending writes to this
// OPEN. An unavailable LOG sample is distinct from an empty one.
std::string dataStateJson(std::span<const OpenDataState> open,
    std::span<const WaitingShard> waiting, const std::optional<DataAccounting>& accounting,
    std::span<const Shard> damaged = {}, std::span<const Shard> exhausted = {});

}  // namespace coworkerd::data
