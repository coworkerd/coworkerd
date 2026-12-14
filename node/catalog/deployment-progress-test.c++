#include "deployment-progress.h"

#include "json.h"

#include <capnp/message.h>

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
  check(!node.apply(before, std::nullopt) && node.batchVersion() == before &&
      node.through() == state::Cursor{{A, 2}} && !report(node).took({A, 3}, "cold"),
      "incomplete page cannot advance the writer");
  check(node.apply(before, change(B, 1, "cold", 8)).value().empty(), "cold read");
  check(node.planVersion() == 0 && !node.trialReady("cold", 8), "progress is not a plan");
  check(report(node).took({A, 2}, "cold") && report(node).took({B, 1}, "cold"), "independent writers");
  check(!report(node).took({B, 2}, "cold"), "position short");
  check(!node.apply(before, change(A, 4, "a", 9)), "late page");
  auto version = node.batchVersion();
  check(!node.apply(version, change(A, 1, "a", 9)), "cursor regression");
  check(node.through() == state::Cursor{{A, 2}, {B, 1}} && node.batchVersion() == version &&
      report(node).took({A, 2}, "a"), "regression changed progress");
  auto first = node.begin("a");
  auto initialPlan = node.planVersion();
  auto reads = node.apply(node.batchVersion(), change(A, 3, "a", 9)).value();
  check(node.planVersion() == initialPlan, "scheduling invalidated a plan");
  check(reads.size() == 1 && !node.finish(first, 8), "first load overtaken");
  check(!node.finish(reads.front(), std::nullopt) && node.planVersion() == initialPlan,
      "failed first load invalidated a plan");
  check(!node.finish(reads.front(), 9), "duplicate completion");
  check(report(node).took({A, 3}, "a") && report(node).loadedTenants == 0, "abandoned first load");
  auto retry = node.begin("a");
  check(node.planVersion() == initialPlan && node.finish(retry, 9) &&
      node.planVersion() != initialPlan, "first installation must invalidate");
  check(node.trialReady("a", 9) && !node.trialReady("a", 10), "tenant revision");
  auto plan = node.planVersion();
  check(plan != 0 && node.through() == state::Cursor{{A, 3}, {B, 1}},
      "installation invalidates without changing positions");
  check(node.finish(node.begin("a"), 9) && node.planVersion() == plan, "unchanged recheck");
  auto positions = node.through();
  node.localChange();
  check(node.planVersion() != plan && node.through() == positions, "local invalidation");
  auto old = node.begin("a");
  plan = node.planVersion();
  node.evict("a");
  check(node.planVersion() != plan && !node.trialReady("a", 9), "eviction invalidates");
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

void failedLoads() {
  DeploymentProgress node({{A, 1}});
  check(node.finish(node.begin("a"), 9), "warm a");
  for (auto id : {"b", "c"}) check(!node.finish(node.begin(id), std::nullopt), "timeout");
  auto one = node.summary(1, 4096, {}).value();
  check(one.loadedTenants == 1 && one.pending.empty() && !one.pendingCut &&
      one.took({A, 1}, "a"), "abandoned loads blocked resident");
  Changes gap{};
  gap.recheckLoaded = true;
  auto reads = node.apply(node.batchVersion(), gap).value();
  check(reads.size() == 1 && reads.front().tenant == "a", "gap retried abandoned loads");
  check(node.finish(reads.front(), 9), "recheck");
  auto plan = node.planVersion();
  auto next = node.apply(node.batchVersion(), change(A, 2, "a", 10)).value().at(0);
  check(node.planVersion() == plan, "scheduled refresh invalidated");
  check(!node.finish(next, std::nullopt) && node.planVersion() == plan, "failed refresh invalidated");
  check(!report(node).took({A, 2}, "a") && report(node).took({A, 2}, "b") &&
      !node.trialReady("a", 9), "resident not pending");
  check(!node.finish(node.begin("a"), 9), "lost pending requirement");
  auto retry = node.begin("a");
  check(node.planVersion() == plan && node.finish(retry, 10) && node.planVersion() != plan &&
      report(node).took({A, 2}, "a"), "refresh installation");
}

void discovery() {
  DeploymentProgress node({{A, 9}, {B, 2}});
  auto page = change(A, 10, "cold", 3);
  page.through[B] = 2;  // unchanged input cursor, no read of B
  check(node.apply(node.batchVersion(), page, state::Cursor{}).value().empty(), "late append");
  check(node.through() == state::Cursor{{A, 10}} && report(node).took({A, 10}, "cold"),
      "discovery erased newer evidence or retained retired writer");
  auto captured = node.batchVersion();
  check(node.apply(captured, Changes{}, state::Cursor{}).has_value() && node.through().empty(),
      "retire writer");
  check(!node.apply(captured, page) && node.through().empty(), "late reply after retirement");
}

void coalescing() {
  for (bool highFirst : {false, true}) {
    DeploymentProgress node;
    check(node.finish(node.begin("a"), 3), "initial");
    auto page = change(A, 1, "a", highFirst ? 9 : 5);
    page.through[B] = 1;
    page.entries.push_back(change(B, 1, "a", highFirst ? 5 : 9).entries.front());
    auto reads = node.apply(node.batchVersion(), page).value();
    check(reads.size() == 1 && !node.finish(reads.front(), 8), "one read at highest revision");
    for (auto writer : {A, B}) check(!report(node).took({writer, 1}, "a"), "both writers pending");
    check(node.finish(node.begin("a"), 9), "caught up");
    for (auto writer : {A, B}) check(report(node).took({writer, 1}, "a"), "both writers confirmed");
    check(!node.apply(node.batchVersion(), std::nullopt, state::Cursor{}) &&
        node.through().size() == 2, "incomplete discovery");
  }
}

void overlapping() {
  DeploymentProgress node;
  auto first = node.begin("a");
  check(node.finish(first, 9) && !node.finish(first, 10), "successful ticket reused");
  check(node.finish(node.begin("b"), 3) && node.trialReady("a", 8) &&
      !node.trialReady("b", 8), "trial isolation");
  for (int i = 0; i < 2; ++i) check(!node.finish(node.begin("a"), 8), "rollback installed");
  check(node.finish(node.begin("a"), 9), "restore a");
  auto old = node.begin("a");
  auto next = node.begin("a");
  check(!node.finish(old, 10) && !node.finish(next, std::nullopt) &&
      !node.trialReady("a", 9), "superseded ticket accepted");
  auto gap = change(A, 1, "a", 11);
  gap.recheckLoaded = true;
  auto reads = node.apply(node.batchVersion(), gap).value();
  check(reads.size() == 2 && reads[0].tenant == "a" && reads[1].tenant == "b",
      "gap missed resident");
  check(!node.finish(reads[0], std::nullopt) && node.finish(reads[1], 3), "gap outcomes");
  auto low = node.apply(node.batchVersion(), change(B, 1, "a", 5)).value().at(0);
  check(!node.finish(low, 10) && node.finish(node.begin("a"), 11), "lower batch replaced requirement");
}

void membership() {
  DeploymentProgress node({{A, 7}});
  auto fresh = report(node);
  const state::ChangeKey key{A, 7};
  std::vector<MemberProgress> members{
    {"at-limit", false, 10, fresh}, {"draining", true, 1, fresh},
    {"stale", false, 11, fresh}, {"missing", false, 0, {}},
    {"unknown-age", false, {}, fresh}, {"behind", false, 0, report(DeploymentProgress{})}};
  auto decide = [&](bool complete, bool timeout) {
    return deploymentWait(key, "a", members, complete, 10, timeout);
  };
  auto waiting = decide(true, false);
  check(!waiting.confirmed && waiting.keepWaiting, "wait for members");
  auto end = decide(true, true);
  check(!end.confirmed && !end.keepWaiting && end.unconfirmed == std::vector<std::string>{
      "draining", "stale", "missing", "unknown-age", "behind"}, "timeout names");
  members.resize(1);
  check(!decide(false, false).confirmed, "partial membership");
  check(decide(true, false).confirmed && !decide(true, false).keepWaiting, "current membership only");
  node.begin("a");
  members.push_back({"joining", false, 0, report(node)});
  check(!decide(true, false).confirmed, "pending member joined");
  members.clear();
  check(!decide(true, true).confirmed, "missing membership");
}

void verifyJson(const ProgressSummary& summary, bool cut) {
  auto bytes = summary.json();
  capnp::MallocMessageBuilder message;
  auto root = message.initRoot<capnp::JsonValue>();
  capnp::JsonCodec().decodeRaw(kj::arrayPtr(bytes.data(), bytes.size()), root);
  auto data = root.asReader();
  auto through = json::field(data, "through");
  auto pending = json::field(data, "pending").getArray();
  check(json::text(data, "coverage") == "loaded" && json::field(data, "tenants").getNumber() == 2 &&
      json::field(data, "writersCut").getBoolean() == cut &&
      !json::field(data, "pendingCut").getBoolean(), "serialized counts and flags");
  check(pending.size() == 2 && pending[0].getString() == "a" &&
      pending[1].getString() == "b", "serialized pending names");
  check(through.getObject().size() == (cut ? 1u : 2u) && json::integer(through, A) == UINT64_MAX &&
      (cut || json::integer(through, B) == 1), "serialized writer positions");
  if (!cut) {
    check(json::field(data, "workers").getNumber() == 5 && json::text(data, "digest") == "a\"b",
        "serialized loaded stats");
  }
}

void ceiling() {
  constexpr size_t ceiling = 256 * 1024;
  // A 16-character writer and a one-digit position use 23 bytes with
  // the separator. Widen positions until the complete report fits exactly.
  state::Cursor writers;
  auto available = ceiling - ProgressSummary{}.json().size() + 1;
  for (size_t i = 0; i < available / 23; ++i) {
    auto id = std::to_string(i);
    writers.emplace(std::string(16 - id.size(), '0') + id, 1);
  }
  auto row = writers.begin();
  for (size_t extra = available % 23; extra; --extra) (row++)->second = 10;
  auto exact = DeploymentProgress(writers).summary(0, ceiling + 1, {}).value();
  check(!exact.writersCut && exact.json().size() == ceiling, "exact 256 KiB fit");
  row->second = 10;
  auto over = DeploymentProgress(writers).summary(0, ceiling + 1, {}).value();
  check(over.writersCut && over.through.size() + 1 == writers.size() &&
      over.json().size() <= ceiling, "one byte over 256 KiB");
}

void bounds() {
  DeploymentProgress node({{A, UINT64_MAX}, {B, 1}});
  node.begin("a");
  auto none = node.summary(0, 4096, {}).value();
  check(none.pendingCut && none.pending.empty() && !none.took({B, 1}, "other"), "zero pending slots");
  node.begin("b");
  const LoadedStats stats{5, "a\"b"};
  auto full = node.summary(2, 4096, stats).value();
  verifyJson(full, false);
  check(full.json().find("\"coverage\":\"loaded\"") != std::string::npos &&
      full.json().find("\"workers\":5") != std::string::npos && full.loadedTenants == 2 &&
      full.json().find("a\\\"b") != std::string::npos, "local stats and escaped digest");
  check(!full.pendingCut && full.took({A, UINT64_MAX}, "other"), "complete pending list");
  auto cut = node.summary(1, 4096, stats).value();
  check(cut.pendingCut && cut.pending.size() == 1 && !cut.took({B, 1}, "other"), "cut fails closed");
  check(cut.json().find("\"pendingCut\":true") != std::string::npos, "visible truncation");
  bool sawWriterCut = false, sawPendingCut = false, decodedCut = false;
  for (size_t bytes = 0; bytes <= full.json().size(); ++bytes) {
    auto item = node.summary(2, bytes, stats);
    if (!item) continue;
    check(item->json().size() <= bytes, "whole summary budget");
    if (item->pending.size() < 2) {
      sawPendingCut = true;
      check(item->pendingCut, "pending byte cut");
    }
    if (item->through.size() == 1 && !decodedCut) {
      verifyJson(*item, true);
      decodedCut = true;
    }
    if (!item->through.contains(B)) {
      sawWriterCut = true;
      check(item->writersCut && !item->took({B, 1}, "other"), "omitted writer");
    }
  }
  check(decodedCut && sawWriterCut && sawPendingCut && !node.summary(2, 0, stats), "envelope");
  check(!node.summary(2, 1000000, {1, std::string(300000, 'x')})->local, "node summary maximum");
  check(node.summary(2, full.json().size(), stats)->json() == full.json(), "exact fit");
}

// The first read of a was issued on the east node before the six events.
// West has only b. A new writer changes a. A gap on the old writer forces
// both nodes to recheck their own residents. Compare with an independent
// record of which changes and completions have happened after every step.
void orders() {
  enum Event { LOAD, EVICT, RESTART, GAP, FAILURE, LATE };
  std::array events{LOAD, EVICT, RESTART, GAP, FAILURE, LATE};
  size_t count = 0;
  do {
    ++count;
    DeploymentProgress east({{A, 1}}), west({{A, 1}});
    auto old = east.begin("a");
    check(west.finish(west.begin("b"), 1), "warm west");
    bool resident = true, pending = true, original = true, restarted = false, gap = false;
    bool installed = false;
    for (auto event : events) {
      switch (event) {
        case LOAD:
          check(east.finish(east.begin("a"), 7), "fresh load");
          resident = installed = true;
          pending = false;
          original = false;
          break;
        case EVICT:
          east.evict("a");
          resident = installed = pending = original = false;
          break;
        case RESTART: {
          auto page = change(B, 1, "a", 6);
          check(east.apply(east.batchVersion(), page).value().size() == size_t(resident), "east refresh");
          check(west.apply(west.batchVersion(), page).value().empty(), "west cold");
          restarted = true;
          pending = resident;
          original = false;
          break;
        }
        case GAP: {
          Changes page{};
          page.recheckLoaded = true;
          page.through[A] = 3;
          check(east.apply(east.batchVersion(), page).value().size() == size_t(resident), "east gap");
          check(west.apply(west.batchVersion(), page).value().size() == 1, "west gap");
          gap = true;
          pending = resident;
          original = false;
          break;
        }
        case FAILURE:
          if (resident) {
            check(!east.finish(east.begin("a"), std::nullopt), "failure");
            pending = resident = installed;
            original = false;
          }
          break;
        case LATE:
          check(east.finish(old, 1) == original, "late completion");
          if (original) {
            pending = false;
            installed = true;
          }
          break;
      }
      auto e = report(east), w = report(west);
      check(e.took({B, 1}, "a") == (restarted && !pending), "east new writer");
      check(w.took({B, 1}, "a") == restarted, "west new writer");
      check(e.took({A, 1}, "a") == !pending, "east old writer");
      check(w.took({A, 1}, "b") == !gap, "west old writer");
      check(e.took({A, 3}, "b") == gap && w.took({A, 3}, "a") == gap, "gap cursor");
    }
  } while (std::next_permutation(events.begin(), events.end()));
  check(count == 720, "complete schedules");
}
}  // namespace

int main() {
  try {
    deliveries();
    failedLoads();
    discovery();
    overlapping();
    coalescing();
    membership();
    bounds();
    orders();
    ceiling();
  } catch (const std::exception& e) {
    std::cerr << "progress failed: " << e.what() << '\n';
    return 1;
  }
}
