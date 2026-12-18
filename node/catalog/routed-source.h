#pragma once

#include "tenant-catalog.h"

#include <utility>

namespace coworkerd::catalog {

// The catalog supplies its already verified candidates. The request keeps
// the winning snapshot alive through dispatch, even across invalidation.
class RoutedSource: public CatalogSource {
public:
  // control.pathRouting applies only to route submissions and activations.
  explicit RoutedSource(std::string defaultHost): defaultHost(std::move(defaultHost)) {}

  Tenant selectRoute(std::string_view hostname, std::string_view path,
      std::span<const Tenant> candidates) const final;
  std::optional<std::string> selectWorker(std::string_view hostname, std::string_view path,
      const Tenant& selected) const;

private:
  const std::string defaultHost;
};

}  // namespace coworkerd::catalog
