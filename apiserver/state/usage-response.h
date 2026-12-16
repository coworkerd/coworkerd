#pragma once

#include "../control.h"

#include <map>
#include <set>

namespace coworkerd::control {

enum class UsageView { RANGE, TOTAL };

kj::Promise<ApiAnswer> readUsage(ObjectStore& storage, UsageCache& cache, std::optional<std::string> tenant,
    uint64_t from, uint64_t to, UsageView view);

// Embed the exact JSON value from the TOTAL view. JsonValue numbers are doubles.
std::string tenantUsageField(ApiAnswer day);

// One result per HTTP request. Only reconciled, retained counts reach
// add(). A retained contribution without evidence supplies just a mark.
class UsageResponse {
public:
  // A proven sum outside the counter range fails the entire request,
  // including a tenant GET that tolerates unreadable usage history.
  static constexpr kj::Exception::DetailTypeId COUNTER_OVERFLOW_DETAIL = 0x636f776b2d73756dull;

  UsageResponse(std::optional<std::string> tenant, uint64_t from, uint64_t to,
      std::set<std::string> nodes);
  void add(const NodeUsageHour&);
  void unproven(const std::string& hour, const std::string& tenant);
  void bound(const std::string& node, const std::string& firstRetained);
  bool includes(const std::string& hour) const { return first <= hour && hour <= last; }
  bool checked(const std::string& node) const { return observed.contains(node); }
  ApiAnswer finish(UsageView view = UsageView::RANGE) const;

private:
  struct Sum {
    UsageCounts counts;
    uint64_t rows = 0;
    std::set<std::string> nodes;
    bool incomplete = false;
  };
  std::optional<std::string> tenant;
  uint64_t from, to;
  std::string first, last, greatestBound;
  std::set<std::string> nodes, observed;
  std::map<std::pair<std::string, std::string>, Sum> hours;
  bool inRange(const std::string& hour, const std::string& name) const;
};

}  // namespace coworkerd::control
