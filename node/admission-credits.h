#pragma once

#include <kj/debug.h>
#include <cstdint>
#include <memory>
#include <utility>

namespace coworkerd {

// One owner on the current event loop. A dispatch may have several observers
// but owns exactly one reservation for its node admission and execution counts.
class AdmissionCredits {
  struct State {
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
      admission = std::exchange(other.admission, false);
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
        admission = false;
        return;
      }
      releaseAdmission(*active);
      auto& count = root ? active->activeRoots : active->activeNested;
      KJ_ASSERT(count > 0, "execution count underflow");
      --count;
    }

  private:
    friend class AdmissionCredits;
    Reservation(const std::shared_ptr<State>& owner, bool root)
        : owner(owner), root(root), admission(true) {}

    void releaseAdmission(State& active) {
      if (!std::exchange(admission, false)) return;
      auto& count = root ? active.roots : active.nested;
      KJ_ASSERT(count > 0, "admission count underflow");
      --count;
    }

    std::weak_ptr<State> owner;
    bool root;
    bool admission = false;
  };

  Reservation reserve(bool root) {
    KJ_REQUIRE(!state->stopped, "admission owner has stopped");
    ++(root ? state->roots : state->nested);
    ++(root ? state->activeRoots : state->activeNested);
    return Reservation(state, root);
  }

  void stop() { state->stopped = true; }
  uint32_t roots() const { return state->roots; }
  uint32_t nested() const { return state->nested; }
  uint32_t total() const { return roots() + nested(); }
  uint32_t activeRoots() const { return state->activeRoots; }
  uint32_t activeNested() const { return state->activeNested; }
  uint32_t activeTotal() const { return activeRoots() + activeNested(); }

private:
  friend struct AdmissionCreditsTest;
  std::shared_ptr<State> state = std::make_shared<State>();
};

}  // namespace coworkerd
