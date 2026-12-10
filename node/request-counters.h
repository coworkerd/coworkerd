#pragma once

#include "support.h"

#include <deque>
#include <map>
#include <ostream>
#include <sstream>
#include <string>

namespace coworkerd {

// Control-owned counters. One batch occupies one window entry, regardless of its count.
class RequestCounters {
public:
  using Totals = std::map<std::string, uint64_t>;
  void prune(double now) {
    while (!events.empty() && events.front().when <= now - 60000) events.pop_front();
  }
  void observe(const std::string& category, const std::string& target, const std::string& code,
      double now, uint64_t count = 1) {
    if (count == 0) return;
    prune(now);
    auto key = category + "|" + target + "|" + code;
    total[key] += count;
    events.push_back({now, std::move(key), count});
  }
  void refuse(std::ostream& log, const std::string& node, const std::string& source,
      const std::string& code, double now, uint64_t observedAtUnixMs, uint64_t count = 1) {
    if (count == 0) return;
    observe("refusal", source, code, now, count);
    log << "[refusal-count] {\"nodeId\":\"" << jsonEscape(node)
        << "\",\"source\":\"" << jsonEscape(source) << "\",\"code\":\"" << jsonEscape(code)
        << "\",\"count\":" << count << ",\"observedAtUnixMs\":" << observedAtUnixMs << "}" << std::endl;
  }
  const Totals& totals() const { return total; }
  Totals window(double now) const {
    Totals result;
    for (const auto& event : events) if (event.when > now - 60000) result[event.key] += event.count;
    return result;
  }
  size_t eventCount() const { return events.size(); }
  uint64_t eventKeyBytes() const {
    uint64_t bytes = 0;
    for (const auto& event : events) bytes += event.key.size();
    return bytes;
  }
  std::string json(double now) const {
    std::ostringstream out;
    auto write = [&](const Totals& values) {
      out << '{'; size_t index = 0;
      for (const auto& [key, count] : values) {
        if (index++) out << ',';
        out << '"' << jsonEscape(key) << "\":" << count;
      }
      out << '}';
    };
    out << "{\"windowMs\":60000,\"total\":"; write(total);
    out << ",\"window60s\":"; write(window(now)); out << '}';
    return out.str();
  }
private:
  struct Event { double when; std::string key; uint64_t count; };
  Totals total;
  std::deque<Event> events;
};

}  // namespace coworkerd
