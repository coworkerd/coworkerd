#pragma once

#include <cstdlib>
#include <kj/debug.h>
#include <string_view>

namespace coworkerd::data {

// Prime this once at node startup. Both LOG and CONTROL use the same
// decision, including after an owner change.
inline bool testRecordCleanup() {
  static const bool enabled = [] {
    auto raw = std::getenv("COWORKERD_RECORD_CLEANUP_FOR_TEST");
    if (!raw || std::string_view(raw) == "0") return false;
    KJ_REQUIRE(std::string_view(raw) == "1", "invalid COWORKERD_RECORD_CLEANUP_FOR_TEST");
    return true;
  }();
  return enabled;
}

// Only the isolated removal fixture opts into bucket mutations.
inline bool testDeleteAlarmCandidates(const char* raw) {
  return raw && std::string_view(raw) == "1";
}

inline bool testDeleteAlarmCandidates() {
  static const bool enabled = testDeleteAlarmCandidates(std::getenv("COWORKERD_ALARM_CLEANUP_DELETE_FOR_TEST"));
  return enabled;
}

inline bool testAlarmCleanup() {
  return testRecordCleanup() || testDeleteAlarmCandidates();
}

}  // namespace coworkerd::data
