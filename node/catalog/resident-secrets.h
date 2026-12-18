#pragma once

#include "state/manifest.h"

#include <kj/debug.h>
#include <map>
#include <set>

namespace coworkerd::catalog {

// CONTROL only. Record authenticated openings for the exact installed
// seals. No lookup or key operation for an unrelated Worker. The shared
// log dictionary separately retains admissions and process generations.
class ResidentSecrets {
public:
  ResidentSecrets() = default;
  KJ_DISALLOW_COPY_AND_MOVE(ResidentSecrets);

  using Values = std::map<std::string, std::set<std::string>>;
  const Values& current() const { return values; }
  uint64_t revision() const { return sequence; }

  std::vector<std::string> redactions() const {
    std::vector<std::string> result;
    for (const auto& [id, row]: values) result.insert(result.end(), row.begin(), row.end());
    return result;
  }

  void opened(const state::Manifest& installed, const state::SecretIdentity& identity,
      const state::SealedSecret& sealed, const std::string& value) {
    if (identity.tenantId != installed.tenantId || value.empty()) return;
    Name name{identity.worker, identity.name};
    auto current = find(installed, name);
    if (!current || *current != sealed) return;

    auto& row = names[identity.tenantId];
    if (auto known = row.find(name); known != row.end()) {
      const bool same = *known->second == value;
      KJ_REQUIRE(same, "inconsistent secret opening");
      return;
    }
    auto [it, added] = values[identity.tenantId].insert(value);
    row.emplace(std::move(name), &*it);
    if (added) ++sequence;
  }

  // Unrelated edits need no reopening. A rotation can reuse the
  // timestamp, and two names can contain the same value.
  void replaced(const state::Manifest& old, const state::Manifest& next) {
    KJ_REQUIRE(old.tenantId == next.tenantId, "changed tenant on publication");
    auto found = names.find(old.tenantId);
    if (found == names.end()) return;
    std::set<const std::string*> keep;
    std::erase_if(found->second, [&](const auto& entry) {
      auto before = find(old, entry.first);
      auto after = find(next, entry.first);
      if (!before || !after || *before != *after) return true;
      keep.insert(entry.second);
      return false;
    });
    if (keep.empty()) return forget(old.tenantId);
    auto& row = values.at(old.tenantId);
    if (std::erase_if(row, [&](const auto& value) { return !keep.contains(&value); })) ++sequence;
  }

  void forget(const std::string& id) {
    names.erase(id);
    if (values.erase(id)) ++sequence;
  }

private:
  using Name = std::pair<std::string, std::string>;
  static const state::SealedSecret* find(const state::Manifest& manifest, const Name& name) {
    auto worker = manifest.workers.find(name.first);
    if (worker == manifest.workers.end()) return nullptr;
    auto secret = worker->second.secrets.find(name.second);
    return secret == worker->second.secrets.end() ? nullptr : &secret->second;
  }

  uint64_t sequence = 0;
  Values values;
  // Pointers address stable set elements. Release the names before
  // deleting a value, and keep at most one copy per resident tenant.
  std::map<std::string, std::map<Name, const std::string*>> names;
};

}  // namespace coworkerd::catalog
