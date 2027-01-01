#pragma once

#include "state/fresh-bucket.h"

#include <kj/debug.h>

namespace coworkerd::control {

// Bind the process to this bucket. Nodes learn of changes from the shared
// sequence. Control-plane addresses are configured by the operator.
template <typename Objects>
class ControlAdmission final {
public:
  ControlAdmission(Objects& objects, state::MemberFeatures local)
      : markers(objects), local(std::move(local)) {
    KJ_REQUIRE(this->local.role == state::MemberFeatures::CONTROL_PLANE, "expected a control plane");
    for (const auto& feature: this->local.known) (void)state::key(state::FeatureKey{feature});
  }
  KJ_DISALLOW_COPY_AND_MOVE(ControlAdmission);

  bool active() const { return admitted && !stopped; }
  bool isStopped() const { return stopped; }
  void stop() { stopped = true; }
  const state::MemberFeatures& member() const {
    KJ_REQUIRE(active(), "control plane not admitted");
    return local;
  }
  state::Bucket bucket() const { return {state::integration::FORMAT, member().clusterId}; }

  kj::Promise<void> bind() {
    KJ_REQUIRE(!admitted && !stopped && !busy, "control admission unavailable");
    busy = true;
    KJ_DEFER(busy = false);
    try {
      auto error = co_await state::checkBucket(markers, state::integration::FORMAT,
          std::nullopt, state::Access::READ, local);
      KJ_REQUIRE(!error && !stopped, "cannot join control bucket");
      local.clusterId = *markers.localClusterId();
      admitted = true;
    } catch (const kj::Exception& error) {
      if (!isStorageFailure(error)) stop();
      throw;
    }
  }

private:
  state::integration::SetupStore<Objects> markers;
  state::MemberFeatures local;
  bool busy = false, stopped = false, admitted = false;
};

}  // namespace coworkerd::control
