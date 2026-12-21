#pragma once

#include <kj/io.h>
#include <cstdint>
#include <optional>
#include <string>
#include <utility>

namespace coworkerd {

// CONTROL only. A delayed signal cannot spend the arm on a new registration.
class RestartArm {
public:
  static constexpr unsigned LIFETIME_MS = 60000;
  bool armed(const std::string& epoch, double now) const {
    return !epoch.empty() && epoch == target && now < expires;
  }
  void arm(std::string epoch, double now) {
    target = std::move(epoch);
    expires = now + LIFETIME_MS;
  }
  bool consume(const std::string& epoch, double now, bool sigterm) {
    bool hit = sigterm && armed(epoch, now);
    target.clear();
    return hit;
  }
private:
  std::string target;
  double expires = 0;
};

// A local hint about the immediately preceding process. Its only use is
// to omit one identity wait. It grants neither a lease nor any shard.
struct StoppedEpoch {
  std::string cluster, node, instance;
  uint64_t epoch;
  std::string bytes(const std::string& boot) const;
};

// Kept outside the node event loop. Duplicates keep the original flock
// descriptions alive across teardown. The caller exits with the locks held.
struct RestartExit {
  kj::AutoCloseFd root, identity, usage;
  std::string record;
  double deadline = 0;

  void publish() const;
  static bool consume(int root, const std::string& expected);
};

}  // namespace coworkerd
