#pragma once

#include "../membership.h"
#include "epoch-publisher.h"

#include <filesystem>

namespace coworkerd::catalog {

// The data plane may consult the directory on CONTROL while membership
// is alive. This view cannot prepare an epoch. It does not grant a lease.
// Cancel its reads before destroying membership and its object client.
struct NodeAdmission {
  Membership::EpochAdmission membership;
  std::shared_ptr<state::NodeDirectory> directory;
  std::function<kj::AutoCloseFd()> keepIdentityLock;
};

// Install on CONTROL after NodeBucket has verified and flushed cluster-id.
// The departure store and admission authority outlive Membership. The
// authority must exclude prior unsettled publications (even after a crash)
// before granting a new attempt. owns() is the synchronous process fence,
// valid through service, independent of the shorter publication window.
// Losing ownership is permanent. stop() requests shutdown without reentry.
NodeAdmission nodeAdmission(std::filesystem::path directory,
    state::Bucket expected, state::MemberFeatures local, std::string instance,
    data::VoluntaryDepartureStore& departures, RegistrationWindow<ObjectStore>& window,
    std::function<bool()> owns, std::function<void()> stop, std::string boot = {});

}  // namespace coworkerd::catalog
