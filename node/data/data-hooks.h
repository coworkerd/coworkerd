#pragma once

#include "control-peers.h"

namespace coworkerd {
class DurableShards;
class DurableLogPort;
class AlarmSchedule;
namespace catalog { class NamespaceDispatch; class TenantAccess; }

namespace data {

class NodeGrant;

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
};

void bindDataHooks(DurableShards&, DurableLogPort&, AlarmSchedule&, DataHooks);

}  // namespace data
}  // namespace coworkerd
