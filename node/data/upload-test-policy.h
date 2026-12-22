#pragma once

#include "uploader.h"
#include <charconv>
#include <cstdlib>
#include <kj/debug.h>

namespace coworkerd::data {

// Production only reports alarm cleanup. Only the isolated removal
// fixture opts into bucket mutations. Fail closed for any other value.
inline bool testDeleteAlarmCandidates(
    const char* raw = std::getenv("COWORKERD_ALARM_CLEANUP_DELETE_FOR_TEST")) {
  return raw && std::string_view(raw) == "1";
}

inline bool testUploadTipOnly(const char* raw = std::getenv("COWORKERD_UPLOAD_TIP_ONLY_FOR_TEST")) {
  if (!raw || std::string_view(raw) == "0") return false;
  KJ_REQUIRE(std::string_view(raw) == "1", "invalid COWORKERD_UPLOAD_TIP_ONLY_FOR_TEST");
  return true;
}

// Test-only milliseconds, count, bytes, bytes, milliseconds, milliseconds.
// Keep the deployment's encoded request limit and planning budget fixed.
inline std::optional<UploadPolicy> testUploadPolicy(
    const char* raw = std::getenv("COWORKERD_UPLOAD_POLICY_FOR_TEST")) {
  if (!raw) return {};
  std::string_view text(raw);
  UploadPolicy p{};
  for (auto field : {&p.intervalMs, &p.mergeCount, &p.mergeBytes, &p.snapshotFloorBytes,
                     &p.idleMs, &p.retentionMs}) {
    const auto last = field == &p.retentionMs;
    auto [end, error] = std::from_chars(text.data(), text.data() + text.size(), *field);
    auto remaining = size_t(text.data() + text.size() - end);
    KJ_REQUIRE(error == std::errc{} && (last ? !remaining : remaining && *end == ',' && *field),
        "invalid COWORKERD_UPLOAD_POLICY_FOR_TEST");
    if (!last) text.remove_prefix(text.size() - remaining + 1);
  }
  KJ_REQUIRE(p.intervalMs <= INT64_MAX / 1000000 && p.mergeCount >= 2,
      "invalid COWORKERD_UPLOAD_POLICY_FOR_TEST interval or merge count");
  return p;
}

}  // namespace coworkerd::data
