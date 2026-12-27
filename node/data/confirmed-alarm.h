#pragma once

#include "alarm-hints.h"

namespace coworkerd::data {

// LOG only, scoped to a physical SQLite open. The first report reads SQL
// after VERIFIED. Later reports describe confirmed changes, with no commit
// number. A setter is numbered at COMMITTED, before its frames can be
// confirmed. Never interpret an untagged write as a cancellation.
class ConfirmedAlarm {
public:
  void attach(uint64_t base) {
    *this = {};
    through = base;
  }

  void committed(uint64_t position, std::optional<uint64_t> setter) {
    if (!observed || position != through + 1) lost = true;
    through = position;
    if (setter) {
      // Merged callbacks need not report each intermediate state. Do
      // not guess which setter an eventual clear followed.
      if (pending) ambiguous = true;
      pending = alarm = setter;
      setAt = position;
      dirty = true;
    }
  }

  void reported(std::optional<uint64_t> due) {
    if (!observed) {
      observed = true;
      setAt = through;
      alarm = due;
    } else if (due) {
      if (pending != due) ambiguous = true;
      pending.reset();
    } else if (pending || through <= setAt) {
      ambiguous = true;
    } else {
      alarm = due;
    }
    dirty = true;
  }

  std::optional<AlarmState> candidate(uint64_t uploaded) const {
    if (!dirty || lost || through != uploaded) return {};
    // A setter itself, or the opening read, proves the time at its position,
    // whatever is reported about the ones before it.
    if (through == setAt) return AlarmState{through, alarm};
    // A clear may still be in flight after a setter, and says nothing about
    // which one it followed.
    if (ambiguous || pending || alarm) return {};
    return AlarmState{through, alarm};
  }
  void reconciled() { dirty = false; }

private:
  uint64_t through = 0, setAt = 0;
  bool observed = false, dirty = false, ambiguous = false, lost = false;
  std::optional<uint64_t> alarm, pending;
};

}  // namespace coworkerd::data
