#pragma once

#include "keys.h"

#include <kj/async.h>

#include <cstdint>
#include <map>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

// docs/bucket-format.md §§4, 6.1, 7.1. Each new writer instance starts
// its own sequence. Cursors and entries are hints and may disappear.
namespace coworkerd::state {

using Cursor = std::map<std::string, uint64_t>;  // writer -> last consumed
struct Change {
  std::map<std::string, uint64_t> revisions;
  std::vector<std::string> deletedNamespaces, claimedHostnames;
};
std::string encodeChange(const Change&);
std::optional<Change> decodeChange(std::string_view);
struct Changes {
  Cursor through;
  std::vector<Change> entries;
  bool recheckLoaded;
};

// A fake loses entries, adds writers while a load is pending and expires
// history. Discover writers periodically by paged listing. Read entries by
// exact name. Report the cursor only after applying the corresponding changes.
class ChangeStore {
public:
  virtual ~ChangeStore() = default;
  virtual kj::Promise<bool> createOnce(ChangeKey, Change) = 0;
  virtual kj::Promise<std::optional<Change>> read(ChangeKey) = 0;
  virtual kj::Promise<Cursor> heads() = 0;
  // Discover new writers and expired prefixes in the background. Read a
  // newly discovered writer from its first retained entry, inclusively.
  virtual kj::Promise<Cursor> firstKept() = 0;
};

kj::Promise<void> appendChange(ChangeStore&, ChangeKey, Change);
// Start at the heads without replay. Capture the cursor before the first
// read of a tenant. Count in-flight loads as loaded. On a gap, recheck
// all loaded tenants and resume at the new heads. A periodic recheck also
// covers a missing last entry. Invalidate both hostname hits and misses.
kj::Promise<Cursor> startAtHeads(ChangeStore&);
kj::Promise<Changes> advance(ChangeStore&, Cursor, uint32_t maxEntries);

}  // namespace coworkerd::state
