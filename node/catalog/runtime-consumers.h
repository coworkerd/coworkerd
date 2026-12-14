#pragma once

#include "dependencies.h"

#include <functional>
#include <optional>
#include <string>
#include <variant>

namespace coworkerd::catalog {

// The accepting loop, direct ingress and assets share the prepared request.
// The hostname check precedes even cached selection. Only nullopt delegates
// to the catalog, which expects the original authority and path.
std::string runtimeHostname(std::string authority);
struct RuntimeRoute {
  Tenant source;
  std::string worker;
};
using RouteLookup = std::function<kj::Promise<Lookup>(std::string, std::string)>;
using RuntimeSelection = std::variant<RuntimeRoute, LookupError>;
kj::Promise<RuntimeSelection> selectRuntimeRoute(std::string authority, std::string path,
    std::string defaultHost, std::optional<Lookup> checked, RouteLookup lookup);

// Construct only after successful policy resolution. Pass by value to
// forwarding and content callbacks. A later admission gets its own pair.
class RuntimeRequest {
public:
  RuntimeRequest(RuntimeRoute selected, RequestTenants resolved);
  const RequestTenants& views() const { return pair; }
  const std::string& worker() const { return name; }
  const state::Worker& definition() const { return pair.source->manifest.workers.at(name); }

private:
  RequestTenants pair;
  std::string name;
};

}  // namespace coworkerd::catalog
