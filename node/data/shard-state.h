#pragma once

#include "terms.h"

#include <kj/async.h>

#include <cstdint>
#include <optional>
#include <string>
#include <vector>

// docs/durable-data-format.md §6.3 and docs/bucket-format.md §12. A waiting
// shard refuses requests with its own error and reports its missing partners.
// Permanent loss may sacrifice confirmed data and needs an operator decision.
namespace coworkerd::data {

struct WaitingShard {
  Shard shard;
  uint64_t term;
  uint32_t required, received;
  std::vector<std::string> missing;
};
std::optional<WaitingShard> waiting(const TermRecord& previous, const Takeover&);
std::string waitingError(const WaitingShard&);
std::string waitingStatus(const WaitingShard&);

struct Retirement {
  std::string nodeId, reason, requestedBy;
  uint64_t unixMs;
};
class RetirementStore {
public:
  virtual ~RetirementStore() = default;
  // Simulate retries, a late member and interrupted cleanup. The immutable
  // record wins even if the member is still listed. Preserve hourly usage.
  virtual kj::Promise<Retirement> createOnce(Retirement) = 0;
  virtual kj::Promise<bool> retired(std::string nodeId) = 0;
  virtual kj::Promise<void> removeMembership(std::string nodeId) = 0;
  virtual kj::Promise<void> removeDurableUsage(std::string nodeId) = 0;
};

kj::Promise<Retirement> retireNode(RetirementStore&, Retirement);
kj::Promise<bool> mayRegister(RetirementStore&, std::string nodeId);

}  // namespace coworkerd::data
