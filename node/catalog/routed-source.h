#pragma once

#include "tenant-catalog.h"

#include <utility>

namespace coworkerd::catalog {

// The catalog supplies its already verified candidates. The request keeps
// the winning snapshot alive through dispatch, even across invalidation.
class RoutedSource: public CatalogSource {
public:
  RoutedSource(std::string defaultHost, bool pathRouting)
      : defaultHost(std::move(defaultHost)), pathRouting(pathRouting) {}

  Tenant selectRoute(std::string_view hostname, std::string_view path,
      std::span<const Tenant> candidates) const final;
  std::optional<std::string> selectWorker(std::string_view hostname, std::string_view path,
      const Tenant& selected) const;

private:
  const std::string defaultHost;
  const bool pathRouting;
};

}  // namespace coworkerd::catalog
