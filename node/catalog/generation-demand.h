#pragma once

#include "runtime-consumers.h"

#include <algorithm>
#include <cmath>
#include <kj/common.h>

namespace coworkerd::catalog {

// One per process slot on CONTROL. Waits belong to the existing admitted
// calls and bounded trial requests. No queue of starts per Worker.
class GenerationDemand {
public:
  explicit GenerationDemand(uint32_t retryMs): gate(retryMs) {}

  // Recompute from the live maximum and this trial's prospective limit.
  // nullopt means the proposal can no longer authorize a generation.
  using Trial = std::function<std::optional<uint32_t>()>;
  class Wait {
  public:
    Wait(GenerationDemand& owner, double deadline, uint32_t required, Trial trial = {})
        : owner(owner), deadline(deadline), required(required), trial(std::move(trial)) {
      if (this->trial) owner.trials.insert(this);
      else ordinary = owner.ordinary.emplace(required, deadline);
    }
    ~Wait() {
      if (trial) owner.trials.erase(this);
      else owner.ordinary.erase(ordinary);
    }
    KJ_DISALLOW_COPY_AND_MOVE(Wait);

    // The pool has already checked every eligible generation. Pass the
    // intended slot again in case it now covers this call.
    Placement check(double now, uint32_t current, uint32_t published, bool rotating) const {
      if (!(now < deadline && deadline < double(UINT64_MAX))) return Placement::REFUSE;
      auto next = trial ? trial() : std::optional<uint32_t>(published);
      if (!next) return Placement::REFUSE;
      return owner.gate.check(uint64_t(now), uint64_t(std::ceil(deadline)), required,
          {&current, 1}, *next, rotating);
    }

  private:
    friend class GenerationDemand;
    GenerationDemand& owner;
    double deadline;
    uint32_t required;
    Trial trial;
    std::multimap<uint32_t, double>::iterator ordinary;
  };

  // A queued automatic rotation can outlive the admission, or the
  // publication that allowed it. Do not start it on stale demand.
  bool needed(double now, uint32_t current, uint32_t published) const {
    if (!current) return false;
    for (auto it = ordinary.upper_bound(current); it != ordinary.end(); ++it) {
      if (published && it->first > published) break;
      if (it->second > now) return true;
    }
    for (auto wait: trials) {
      if (wait->deadline <= now || wait->required <= current) continue;
      auto next = wait->trial();
      if (next && (!*next || *next >= wait->required)) return true;
    }
    return false;
  }

  // Each trial already includes the current published maximum. With
  // none left use only the running resident index. Ordinary requests
  // may retain older revisions and cannot contribute to a new cap.
  uint32_t spawnCap(double now, uint32_t published) const {
    std::optional<uint32_t> result;
    for (auto wait: trials) {
      if (wait->deadline <= now) continue;
      if (auto value = wait->trial()) result = std::max(result.value_or(0), *value);
    }
    return result.value_or(published);
  }

private:
  GenerationGate gate;
  std::multimap<uint32_t, double> ordinary;
  std::set<const Wait*> trials;
};

}  // namespace coworkerd::catalog
