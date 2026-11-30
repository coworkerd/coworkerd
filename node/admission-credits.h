#pragma once

#include "invocation-contract.h"

#include <kj/debug.h>
#include <cstdint>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>

namespace coworkerd {

// One owner on the current event loop. A dispatch may have several observers
// but owns exactly one reservation for its node and Worker credits
// and its execution count.
class AdmissionCredits {
  using Workers = std::map<std::string, uint32_t>;
  struct State {
    Workers workers;
    uint32_t roots = 0, nested = 0;
    uint32_t activeRoots = 0, activeNested = 0;
    bool stopped = false;
  };

public:
  KJ_DISALLOW_COPY_AND_MOVE(AdmissionCredits);
  AdmissionCredits() = default;

  class Reservation {
  public:
    Reservation(Reservation&& other) noexcept
        : owner(std::move(other.owner)), root(other.root) {
      if (!owner.expired()) admission = std::move(other.admission);
      other.admission.reset();
    }
    ~Reservation() { release(); }

    // A complete durable reply can return admission while its transport is still active.
    void returnAdmission() {
      auto active = owner.lock();
      if (active && !active->stopped) releaseAdmission(*active);
    }

    void release() {
      auto active = std::exchange(owner, {}).lock();
      if (!active || active->stopped) {
        admission.reset();
        return;
      }
      releaseAdmission(*active);
      auto& count = root ? active->activeRoots : active->activeNested;
      KJ_ASSERT(count > 0, "execution count underflow");
      --count;
    }

  private:
    friend class AdmissionCredits;
    Reservation(const std::shared_ptr<State>& owner, bool root, Workers::iterator worker)
        : owner(owner), root(root), admission(worker) {}

    void releaseAdmission(State& active) {
      auto charge = std::exchange(admission, std::nullopt);
      if (!charge) return;
      auto& count = root ? active.roots : active.nested;
      KJ_ASSERT(count > 0, "admission count underflow");
      --count;
      if (*charge != active.workers.end()) {
        KJ_ASSERT((*charge)->second > 0, "Worker admission count underflow");
        if (--(*charge)->second == 0) active.workers.erase(*charge);
      }
    }

    std::weak_ptr<State> owner;
    bool root;
    std::optional<Workers::iterator> admission;
  };

  Reservation reserve(bool root, const std::string* worker) {
    KJ_REQUIRE(!state->stopped, "admission owner has stopped");
    auto workerCount = worker ? state->workers.try_emplace(*worker, 0).first : state->workers.end();
    ++(root ? state->roots : state->nested);
    ++(root ? state->activeRoots : state->activeNested);
    if (workerCount != state->workers.end()) ++workerCount->second;
    return Reservation(state, root, workerCount);
  }

  void stop() { state->stopped = true; }
  uint32_t roots() const { return state->roots; }
  uint32_t nested() const { return state->nested; }
  uint32_t total() const { return roots() + nested(); }
  uint32_t activeRoots() const { return state->activeRoots; }
  uint32_t activeNested() const { return state->activeNested; }
  uint32_t activeTotal() const { return activeRoots() + activeNested(); }

  uint32_t worker(std::string const& name) const {
    auto found = state->workers.find(name);
    return found == state->workers.end() ? 0 : found->second;
  }

private:
  friend struct AdmissionCreditsTest;
  std::shared_ptr<State> state = std::make_shared<State>();
};

}  // namespace coworkerd
