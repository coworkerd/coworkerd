#pragma once

#include "ltx.h"

#include <array>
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

// Caller holds the exclusive open after matching the recorded position
// against bucket history. Only the kernel can remove a tail or clear its
// fence. Failure retires this connection and the caller must rebuild.
template <class Position, class Open, class ReadCursor>
auto reopenKernelPrefix(const Position& saved, uint64_t checksum, Open open, ReadCursor readCursor) {
  bool verified = false;
  auto connection = open(saved, [&](const auto& snapshot) {
    verified = snapshot.through() == saved.through && snapshot.pageSize() == saved.pageSize &&
        kernelChecksum(snapshot) == checksum;
    return verified;
  });
  if (!verified) throw std::runtime_error("kernel skipped image verification");
  // Sampling before open could put the shipper beyond the published end.
  auto prepared = readCursor();
  if (prepared.frames != saved.frames || (prepared.frames && prepared.pageSize != saved.pageSize))
    throw std::runtime_error("WAL cursor differs from the verified prefix");
  if (prepared.frames) {
    // A WAL recycled at the same length is a different position. The
    // cursor has to carry the salts and both running checksums from K1.
    auto word = [&](size_t offset) {
      uint32_t n = 0;
      for (size_t i = 0; i < 4; ++i) n = (n << 8) | saved.end[offset + i];
      return n;
    };
    if (prepared.salt1 != word(0) || prepared.salt2 != word(4) ||
        prepared.checksum1 != word(8) || prepared.checksum2 != word(12))
      throw std::runtime_error("different WAL at the verified position");
  }
  return std::pair{std::move(connection), std::move(prepared)};
}

}  // namespace coworkerd::data
