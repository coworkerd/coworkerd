#pragma once
#include <string>
#include <deque>
#include <mutex>
#include <algorithm>
#include <string_view>
namespace coworkerd::resident_http {
// Only CPU limit events enter this small cache. Successful requests never touch its lock.
inline std::mutex limitLock;
inline std::deque<std::string> limits;
inline void recordLimit(const std::string& id) {
  std::lock_guard lock(limitLock);
  if (limits.size() >= 4096) limits.pop_front();
  limits.push_back(id);
}
inline bool takeLimit(const std::string& id) {
  std::lock_guard lock(limitLock);
  auto it = std::find(limits.begin(), limits.end(), id);
  if (it == limits.end()) return false;
  limits.erase(it);
  return true;
}
}  // namespace coworkerd::resident_http
