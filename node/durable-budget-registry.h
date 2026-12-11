#pragma once

#include "durable-parent-control.h"

namespace coworkerd {

// Capabilities stay on CONTROL; the parent command queue contains owned values.
struct DurableBudgetRegistry {
  std::shared_ptr<DurableParentControl> control = std::make_shared<DurableParentControl>();
  std::map<uint64_t, capnp::Capability::Client> tokens;
  void finish(uint64_t ticket) { control->finish(ticket); tokens.erase(ticket); }
  void returned(uint64_t ticket) { control->returned(ticket); tokens.erase(ticket); }
  void disconnect() { control->disconnect(); tokens.clear(); }
  bool requestExecutionDrain() { return control->requestExecutionDrain(); }
};

}  // namespace coworkerd
