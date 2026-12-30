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
// CONTROL has taken over what the open database of a former term left, and has not installed it yet.
inline thread_local std::function<kj::Promise<void>(const Database&)> keptAdopted;
inline thread_local std::function<void(const Database&)> beforeFacetDrain;

// What a case of the listener fixture can turn on one of its nodes, on CONTROL.
struct ListenerControls {
  std::set<std::string> peers;
  bool draining = false, catalogRunning = true;
  double clock = 0;
  std::shared_ptr<ControlRounds> rounds = {};
  void at(double ms) {
    clock = ms;
    for (auto kind: ControlRounds::KINDS) rounds->applied(rounds->begin(kind));
  }
  std::function<void()> deleteNamespace = {}, noticeTenant = {}, editTenant = {}, unloadTenant = {};
  // A read of the shard's terms by this node, as for a takeover.
  std::function<kj::Promise<void>(std::shared_ptr<NodeControl>)> readTerms = {};
  // Closes the node's admission of appends for good. Needs `identity`.
  std::function<kj::Promise<void>()> leave = {};
  std::string identity = {};  // a directory for the departure's own state
};

// Installed on the port's own LOG thread before startup.
using PublicationFault = void (*)(PublicationHooks&);
inline thread_local PublicationFault publicationFault = nullptr;

}  // namespace test
}  // namespace coworkerd::data
