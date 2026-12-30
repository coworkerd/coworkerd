#pragma once

#include "terms.h"

#include <kj/debug.h>
#include <kj/filesystem.h>

#include <algorithm>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <vector>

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

// The names of the receipts on this disk. The directory also holds a journal
// for each database and term, tens of thousands after some time, and every
// opening of a shard asks for its receipts. So the file worker lists it once
// and keeps the names from then on. Only its jobs add or remove one.
class OwnerReceiptNames {
public:
  // Before the file is created. A name without a file is passed over.
  void add(std::string name) { if (names) names->insert(std::move(name)); }
  void remove(const std::string& name) { if (names) names->erase(name); }
  // Whoever removes files by another way.
  void forget() { names.reset(); }

  std::vector<std::string> in(const kj::Directory& directory, const std::string& prefix) {
    if (!names) {
      std::set<std::string> found;
      for (const auto& entry: directory.listNames()) {
        std::string_view name(entry.begin(), entry.size());
        if (name.ends_with(".holder")) found.emplace(name);
      }
      names = std::move(found);
    }
    std::vector<std::string> result;
    for (auto it = names->lower_bound(prefix); it != names->end() && it->starts_with(prefix); ++it)
      result.push_back(*it);
    return result;
  }

private:
  std::optional<std::set<std::string>> names;
};

inline std::vector<OwnerReceipt> readOwnerReceipts(const kj::Directory& directory, uint64_t format,
    const std::optional<Shard>& shard, OwnerReceiptNames& names) {
  std::string prefix;
  if (shard) {
    prefix = termsPrefix(*shard);
    std::replace(prefix.begin(), prefix.end(), '/', '-');
  }
  std::vector<OwnerReceipt> result;
  for (const auto& name: names.in(directory, prefix)) {
    auto file = directory.tryOpenFile(kj::Path::parse(name.c_str()));
    if (file == kj::none) continue;
    auto body = KJ_ASSERT_NONNULL(file)->readAllText();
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
