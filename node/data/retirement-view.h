#pragma once

#include <memory>
#include <set>
#include <string>

namespace coworkerd::data {

// One per node on CONTROL, shared by all attempts and their short-lived
// stores. Only verified permanent records enter the set. A late absence
// cannot undo another reader's observation, even across re-registration.
class RetirementView {
public:
  bool seen(const std::string& id) const { return retired->contains(id); }

  bool observe(const std::string& id, bool verified) const {
    if (verified) retired->insert(id);
    return seen(id);
  }

private:
  std::shared_ptr<std::set<std::string>> retired = std::make_shared<std::set<std::string>>();
};

}  // namespace coworkerd::data
