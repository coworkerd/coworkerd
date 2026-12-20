#pragma once

#include "bucket-members.h"
#include "state/bucket-marker.h"
#include "state/keys.h"

namespace coworkerd::data {

// Enumerate only namespace and shard directories. A directory is a reason
// to read the registered term, never proof of a live owner or of an OPEN.
template <class Store, class Live, class Visit>
kj::Promise<void> visitShardGroups(Store& store, Live live, Visit visit) {
  ListingProgress roots(ListingProgress::Scope::INCREMENTAL);
  std::string cursor;
  do {
    auto page = co_await store.listPage(std::string(DATA_PREFIX), 1000, cursor, "/");
    if (!live()) co_return;
    roots.advance(page.nextToken);
    for (auto& group: page.commonPrefixes) {
      auto ns = state::parseDataPrefix(group);
      if (!ns) continue;
      ListingProgress shards(ListingProgress::Scope::INCREMENTAL);
      auto prefix = shardsPrefix(*ns);
      std::string token;
      do {
        auto children = co_await store.listPage(prefix, 1000, token, "/");
        if (!live()) co_return;
        shards.advance(children.nextToken);
        std::vector<Shard> batch;
        for (auto& name: children.commonPrefixes) {
          if (auto shard = parseShardPrefix(name); shard && shard->namespaceId == *ns)
            batch.push_back(std::move(*shard));
        }
        if (!batch.empty()) co_await visit(std::move(batch));
        if (!live()) co_return;
        token = std::move(children.nextToken);
      } while (!token.empty());
    }
    cursor = std::move(page.nextToken);
  } while (!cursor.empty());
}

struct RouteInputs {
  kj::Duration finishTimeout;
  PartnerPolicy policy = {};
  // Isolated fixture only. The bucket remains the source of all marks.
  std::function<kj::Promise<void>(const ObjectListing&)> observeListing = {};
  // Same recorded registrations and recovered departure intent as startup.
  std::shared_ptr<state::NodeDirectory> directory = {};
  std::shared_ptr<VoluntaryDepartureController> departure = {};
  std::function<kj::Promise<void>()> refreshMembers = {};
  // Isolated fixture only. Advance a child-side retirement between pins.
  std::function<void(const Database&)> beforeFacetDrain = {};
};

}  // namespace coworkerd::data
