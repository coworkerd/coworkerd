#pragma once

#include "ltx.h"

#include <functional>
#include <stdexcept>
#include <utility>

namespace coworkerd::data {

// The borrowed snapshot belongs to the writer's event loop. The fork
// supplies one read transaction across the checksum and encoding passes.
template <class Snapshot>
ltx::Pages kernelPages(const Snapshot& snapshot) {
  return [&snapshot](const ltx::Page& visit) {
    snapshot.pages([&](uint32_t number, auto bytes) {
      visit(number, {reinterpret_cast<const char*>(bytes.begin()), bytes.size()});
    });
  };
}

template <class Snapshot>
uint64_t kernelChecksum(const Snapshot& snapshot) {
  if (!snapshot.through()) {
    if (snapshot.pageCount()) throw std::runtime_error("nonempty image before first commit");
    return 0;
  }
  auto pages = kernelPages(snapshot);
  auto sidecar = ltx::buildSidecar(snapshot.pageSize(), snapshot.pageCount(), pages);
  return ltx::checksums().databaseChecksum(snapshot.pageSize(), sidecar.checksums);
}

}  // namespace coworkerd::data
