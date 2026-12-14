#include "deployment-progress.h"

#include <algorithm>
#include <array>
#include <iostream>
#include <stdexcept>

namespace {
using namespace coworkerd;
using namespace coworkerd::catalog;
using state::Changes;
constexpr auto A = "aaaaaaaaaaaaaaaa";
constexpr auto B = "bbbbbbbbbbbbbbbb";

void check(bool ok, const char* reason) {
  if (!ok) throw std::runtime_error(reason);
}

Changes change(std::string writer, uint64_t sequence, std::string id, uint64_t revision) {
  Changes page{};
  page.through[writer] = sequence;
  page.entries.emplace_back().revisions[id] = revision;
  return page;
}

ProgressSummary report(const DeploymentProgress& node) {
  return node.summary(10, 4096, {3, "digest"}).value();
}

void deliveries() {
  DeploymentProgress node({{A, 2}});
  auto before = node.batchVersion();
  check(!node.apply(before, std::nullopt) && node.batchVersion() == before, "incomplete page");
  check(node.apply(before, change(B, 1, "cold", 8)).value().empty(), "cold read");
  check(node.planVersion() == 0 && !node.trialReady("cold", 8), "progress is not a plan");
  check(report(node).took({A, 2}, "cold") && report(node).took({B, 1}, "cold"), "independent writers");
  check(!report(node).took({B, 2}, "cold"), "position short");
  check(!node.apply(before, change(A, 4, "a", 9)), "late page");
  check(!node.apply(node.batchVersion(), change(A, 1, "a", 9)), "cursor regression");
  auto first = node.begin("a");
  auto reads = node.apply(node.batchVersion(), change(A, 3, "a", 9)).value();
  check(reads.size() == 1 && !node.finish(first, 8), "first load overtaken");
  check(!node.finish(reads.front(), std::nullopt), "failed refresh");
  check(!node.finish(reads.front(), 9), "duplicate completion");
  check(!report(node).took({A, 3}, "a") && report(node).took({A, 3}, "b"), "pending is tenant scoped");
  check(!node.finish(node.begin("a"), 8), "required revision survives failure");
  check(node.finish(node.begin("a"), 9), "retry");
  check(node.trialReady("a", 9) && !node.trialReady("a", 10), "tenant revision");
  auto plan = node.planVersion();
  auto positions = node.through();
  node.localChange();
  check(node.planVersion() != plan && node.through() == positions, "local invalidation");
  auto old = node.begin("a");
  node.evict("a");
  auto next = node.begin("a");
  check(!node.finish(old, 11) && node.finish(next, 10), "eviction and reload");
  check(!node.finish(node.begin("a"), 9), "no rollback");
  Changes gap{};
  gap.recheckLoaded = true;
  gap.through[B] = 4;
  auto recovery = node.apply(node.batchVersion(), gap, state::Cursor{{B, 15}}).value();
  check(recovery.size() == 1 && node.through() == state::Cursor{{B, 4}}, "discovery is not progress");
  check(!report(node).took({B, 4}, "a") && !node.trialReady("a", 9), "pending across gap");
  check(node.finish(recovery.front(), 10) && report(node).took({B, 4}, "a"), "gap repaired");
}
}  // namespace

int main() {
  try {
    deliveries();
  } catch (const std::exception& e) {
    std::cerr << "progress failed: " << e.what() << '\n';
    return 1;
  }
}
