#pragma once

#include "alarm-hints.h"
#include "cleanup-test-policy.h"

namespace coworkerd::data {

// LOG only, scoped to a physical SQLite open. The first report reads SQL
// after VERIFIED. Later reports describe confirmed changes, with no commit
// number. A setter is numbered at COMMITTED, before its frames can be
// confirmed. Never interpret an untagged write as a cancellation.
class ConfirmedAlarm {
public:
  // These observations only drive the comparison with old hints.
  // Publication ensures the new hint independently from the commit.
  static std::shared_ptr<ConfirmedAlarm> forCleanup() {
    return testAlarmCleanup() ? std::make_shared<ConfirmedAlarm>() : nullptr;
  }

  void attach(uint64_t base) {
    *this = {};
    through = base;
  }

  void committed(uint64_t position, std::optional<uint64_t> setter) {
    if (!observed || position != through + 1) ambiguous = true;
    through = position;
    if (setter) {
      // Merged callbacks need not report each intermediate state. Do
      // not guess which setter an eventual clear followed.
      if (pending) ambiguous = true;
      pending = setter;
      setAt = position;
    }
  }

  void reported(std::optional<uint64_t> due) {
    if (!observed) {
      observed = true;
      setAt = through;
    } else if (due) {
      if (pending != due) ambiguous = true;
      pending.reset();
    } else if (pending || through <= setAt) {
      ambiguous = true;
    }
    alarm = due;
    dirty = true;
  }

  std::optional<AlarmState> candidate(uint64_t uploaded) const {
    // A clear may still be in flight after a setter. Only the setter
    // itself (or the opening read) proves a positive time at that cut.
    if (!dirty || ambiguous || pending || through != uploaded || (alarm && through != setAt)) return {};
    return AlarmState{through, alarm};
  }
  void reconciled() { dirty = false; }

private:
  uint64_t through = 0, setAt = 0;
  bool observed = false, dirty = false, ambiguous = false;
  std::optional<uint64_t> alarm, pending;
};

}  // namespace coworkerd::data
