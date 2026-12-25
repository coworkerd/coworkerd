#pragma once

#include "bucket-members.h"
#include "data-hooks.h"
#include "../control-rounds.h"

#include <memory>
#include <set>

namespace coworkerd::data {
struct PublicationHooks;
namespace test {

// Only the component binary observes CONTROL between listing and dispatch
// or advances a child-side retirement between two pins.
inline thread_local BucketMembers::Observe observeListing;
inline thread_local std::function<void(const Database&)> beforeFacetDrain;

// What a case of the listener fixture can turn on one of its nodes, on CONTROL.
struct ListenerControls {
  std::set<std::string> peers;
  bool draining = false, catalogRunning = true;
  std::shared_ptr<ControlRounds> rounds = {};
  std::function<void()> deleteNamespace = {}, noticeTenant = {}, editTenant = {}, unloadTenant = {};
  // Whether a takeover of this node would count the node as retired.
  std::function<kj::Promise<bool>(std::shared_ptr<NodeControl>, std::string)> retirementCounts = {};
};

// Installed on the port's own LOG thread before startup.
using PublicationFault = void (*)(PublicationHooks&);
inline thread_local PublicationFault publicationFault = nullptr;

}  // namespace test
}  // namespace coworkerd::data
