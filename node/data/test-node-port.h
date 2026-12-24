#pragma once

#include "bucket-members.h"
#include "node-partners.h"
#include "owner-delivery.h"
#include "../durable-log.h"

namespace coworkerd::data {
class WriterHost;
struct FacetHooks;
struct ObjectSizeHooks;
struct PublicationHooks;
namespace test {

// Only the component binary observes CONTROL between listing and dispatch
// or advances a child-side retirement between two pins.
inline thread_local BucketMembers::Observe observeListing;
inline thread_local std::function<void(const Database&)> beforeFacetDrain;

// CONTROL selects one omission before constructing the port. LOG
// gets its own copy before even the log's constructor asks for hooks.
struct StartupFault {
  void (*data)(DataHooks&) = nullptr;
  void (*schedule)(PartnerSchedule<>::Hooks&) = nullptr;
  void (*log)(DurableLog::Hooks&) = nullptr;
  void (*host)(WriterHost&) = nullptr;
  void (*accounting)(ObjectSizeHooks&) = nullptr;
  void (*facet)(FacetHooks&) = nullptr;
  void (*delivery)(OwnerDelivery::Hooks&) = nullptr;
  void (*publication)(PublicationHooks&) = nullptr;
};
inline thread_local StartupFault startupFault;

}  // namespace test
}  // namespace coworkerd::data
