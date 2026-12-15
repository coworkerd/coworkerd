#pragma once

#include "control-peers.h"

namespace coworkerd {
class DurableShards;
class DurableLogPort;
class AlarmSchedule;
namespace catalog { class NamespaceDispatch; class TenantAccess; }

namespace data {

class NodeGrant;
struct OpenedShard;

// Install once on CONTROL before the port starts. XW owns the shared
// marker store, dispatch and tenant catalog until the port has stopped.
struct DataHooks {
  state::Bucket expected;
  std::function<kj::Promise<void>()> checkMarker;
  catalog::NamespaceDispatch& dispatch;
  catalog::TenantAccess& tenants;
};

struct NodeControl {
  ControlPeers peers;
  catalog::NamespaceDispatch& dispatch;
  catalog::TenantAccess& tenants;
  AlarmSchedule& alarms;
  DurableLogPort& port;
  bool rotate(uint64_t epoch);
  void ended(uint64_t epoch);
  void releaseOpenings();
  std::map<std::pair<std::string, uint32_t>, std::shared_ptr<OpenedShard>> openings = {};
};

void bindDataHooks(DurableShards&, DurableLogPort&, AlarmSchedule&, DataHooks);

}  // namespace data
}  // namespace coworkerd
