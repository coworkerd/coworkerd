#pragma once

#include "terms.h"

#include <kj/debug.h>
#include <kj/filesystem.h>

#include <algorithm>

namespace coworkerd::data {

// State 0 binds the next conditional PUT even when its reply was lost.
// The first database preparation changes it irreversibly to state 1.
struct OwnerReceipt {
  TermRecord term;
  bool proposed;
  bool operator==(const OwnerReceipt&) const = default;
};

inline std::string receiptName(const Shard& shard, uint64_t number) {
  auto name = key(TermKey{shard, number, TermKey::TERM});
  std::replace(name.begin(), name.end(), '/', '-');
  return name + ".holder";
}

inline std::vector<OwnerReceipt> readOwnerReceipts(const kj::Directory& directory, uint64_t format,
    const std::optional<Shard>& shard = {}) {
  std::string prefix;
  if (shard) {
    prefix = termsPrefix(*shard);
    std::replace(prefix.begin(), prefix.end(), '/', '-');
  }
  std::vector<OwnerReceipt> result;
  for (const auto& entry: directory.listNames()) {
    std::string_view name(entry.begin(), entry.size());
    if (!name.ends_with(".holder") || !name.starts_with(prefix)) continue;
    auto body = directory.openFile(kj::Path({entry}))->readAllText();
    std::string_view bytes(body.begin(), body.size());
    KJ_REQUIRE(bytes.size() > 1 && (bytes.front() == '0' || bytes.front() == '1'), "invalid owner receipt");
    auto term = decodeTerm(bytes.substr(1), format);
    KJ_REQUIRE(term.has_value() && term->partners.empty() && !term->confirmations &&
        (!shard || term->shard == *shard) && receiptName(term->shard, term->number) == name &&
        encodeTerm(*term, format) == bytes.substr(1), "inconsistent owner receipt");
    result.push_back({std::move(*term), bytes.front() == '0'});
  }
  return result;
}

}  // namespace coworkerd::data
