#pragma once

#include "bucket-members.h"

namespace coworkerd::data {
struct PublicationHooks;
namespace test {

// Only the component binary observes CONTROL between listing and dispatch
// or advances a child-side retirement between two pins.
inline thread_local BucketMembers::Observe observeListing;
inline thread_local std::function<void(const Database&)> beforeFacetDrain;

}  // namespace test
}  // namespace coworkerd::data
