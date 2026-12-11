#pragma once

#include <mutex>
#include <string>
#include <utility>

namespace coworkerd {

// Membership writes on CONTROL at epoch adoption. Native transports receive a
// const shared reader, not a callback into Membership or its mutable view. Each
// read is an owned value: an in-flight registration retains the epoch it sent
// and compares it with a fresh read when the reply arrives.
class ExecutionIncarnationPublication final {
public:
  std::string read() const {
    std::lock_guard lock(mutex);
    return incarnation;
  }
  void publish(std::string value) {
    std::lock_guard lock(mutex);
    incarnation.swap(value);
  }
  void clear() {
    std::lock_guard lock(mutex);
    incarnation.clear();
  }
private:
  mutable std::mutex mutex;
  std::string incarnation;
};

}  // namespace coworkerd
