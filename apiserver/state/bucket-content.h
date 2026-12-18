#pragma once

#include "tenant-store.h"

#include <set>
#include <stdexcept>
#include <utility>

namespace coworkerd::control {

template <typename Storage>
kj::Promise<bool> contentReferences(Storage& storage, const state::Manifest& view, const state::CodeKey& candidate) {
  requireStorage(candidate.tenantId == view.tenantId, "foreign inventory candidate");
  // Retain only names while checking this revision. A missing or corrupt
  // branch cannot establish that a deferred candidate is unreferenced.
  state::ManifestContentGraph graph;
  auto pending = graph.references(view);
  std::set<std::string> seen;
  while (!pending.empty()) {
    auto ref = std::move(pending.back());
    pending.pop_back();
    auto name = state::key(ref);
    requireStorage(ref.tenantId == view.tenantId && ObjectStore::stateKey(name, false),
        "invalid tenant content key");
    if (!seen.insert(std::move(name)).second) continue;
    auto stored = co_await storage.fetch(ref);
    requireStorage(stored && stored->content.key == ref, "missing or mismatched tenant content");
    auto& object = stored->content;
    if (ref.kind == state::CodeKey::DEFINITION)
      requireStorage(state::matchesDefinition(view, object), "wrong tenant definition");
    // The graph verifies the digest even for terminal modules and assets.
    try {
      for (auto& child: graph.references(object)) pending.push_back(std::move(child));
    } catch (const std::invalid_argument&) {
      failStorage("corrupt tenant content");
    }
  }
  co_return seen.contains(state::key(candidate));
}

}  // namespace coworkerd::control
