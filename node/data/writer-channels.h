#pragma once

#include "shard-routes.h"
#include "../durable-log-port.h"
#include "../process-pool.h"

namespace coworkerd::data {

// The pool already owns the child end of this socket. The node end
// goes directly to the log thread in the successful spawn turn.
inline ProcessPool::DurableChannel writerChannels(DurableLogPort& port) {
  port.useWriterChannels();
  return {
    .ended = [&port](const std::string& channel) { return port.processEnded(channel); },
    .drain = [&port](const std::string& channel) { return port.drainChannel(channel); },
    .spawned = [&port](const std::string& channel, uint64_t generation, uint32_t pid, kj::OwnFd fd) {
      port.writerStarted(channel, generation, pid, kj::mv(fd));
    },
    .current = [&port](const std::string& processId, uint64_t generation) {
      return port.writerCurrent(processId, generation);
    },
    .lost = [&port](const std::string& processId, uint64_t generation) {
      return port.writerLost(processId, generation);
    }
  };
}

// Called on CONTROL after catalog startup and before starting the
// log or spawning a durable process. The catalog and scratch pool
// outlive the port. Use the same catalog for each fresh marker check,
// namespace resolution and admitted member lookup.
template <typename LiveCatalog>
ProcessPool::DurableChannel bindWriterChannels(DurableShards& shards, DurableLogPort& port,
    AlarmSchedule& alarms, state::Bucket expected, LiveCatalog& catalog, NodeRecovery recovery,
    RouteInputs routes) {
  DataHooks hooks{std::move(expected),
      [&catalog] { return catalog.checkMarker(); }, catalog.dispatch(), catalog.tenants(), recovery,
      [&catalog](const state::NodeRegistration& member) { return catalog.admittedNode(member); },
      std::make_shared<const RouteInputs>(std::move(routes)),
      catalog.controlRounds(), [&catalog] { return catalog.running(); }};
  hooks.requireComplete();
  bindDataHooks(shards, port, alarms, std::move(hooks));
  return writerChannels(port);
}

}  // namespace coworkerd::data
