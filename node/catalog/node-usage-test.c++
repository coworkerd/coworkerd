#include "node-usage.h"
#include "state/fresh-bucket.h"

#include <map>
#include <stdexcept>

namespace {
using namespace coworkerd;
using namespace coworkerd::catalog;
using namespace coworkerd::state;

void check(bool ok, const char* reason) {
  if (!ok) throw std::runtime_error(reason);
}

template <typename T>
void rejected(kj::WaitScope& wait, kj::Promise<T> promise) {
  try { promise.wait(wait); }
  catch (const kj::Exception& error) {
    if (isStorageFailure(error)) return;
    throw;
  }
  throw std::runtime_error("expected storage failure");
}

const std::string hour = "2026-02-03T05", next = "2026-02-03T06";
const auto now = usageHourStartMs(hour) + 1800000;
const std::string legacy = key(HourlyUsageKey{"n", hour});
const UsageRowKey first{"n", "x", hour, 1}, second{"n", "x", hour, 2};
const UsageProofKey proof{"n", "x", hour};

struct Store {
  Bucket expected = newBucket(integration::FORMAT);
  std::map<std::string, std::string> data;
  std::vector<std::string> listed, gets, deletes;
  std::map<std::string, UsageCounts> totals;
  std::string excluded, fail, stopAt, missing;
  bool active = true, empty = false, settled = false, failDelete = false;
  kj::Promise<void>* oldWrites = nullptr;
  kj::Promise<void>* delayedDelete = nullptr;

  const Bucket& bucket() const { return expected; }
  bool held(const std::string& owner) const { return owner == "n" && active && settled; }
  kj::Promise<void> excludePrior(std::string node) {
    check(node == "n", "wrong writer");
    if (oldWrites) co_await *oldWrites;
    settled = true;
  }
  kj::Promise<void> excludeBefore(std::string owner, std::string target) {
    check(held(owner), "seal outside fence");
    excluded = target;
    co_return;
  }
  bool confirmsEmpty(const UsageProofKey& id) const { return held(id.nodeId) && empty && !totals.contains(key(id)); }
  std::optional<UsageCounts> acknowledged(const UsageProofKey& id) const {
    auto it = totals.find(key(id));
    if (it == totals.end()) return {};
    return it->second;
  }
  kj::Promise<ObjectListingPage> listPage(std::string prefix, uint32_t limit,
      std::string token, std::string delimiter = {}) {
    check(delimiter.empty() && limit, "unexpected discovery for local seed");
    listed.push_back(prefix);
    if (stopAt == prefix) active = false;
    if (fail == prefix) failStorage("incomplete listing");
    ObjectListingPage page;
    for (const auto& [name, body]: data) {
      if (!name.starts_with(prefix) || name <= token) continue;
      if (!page.objects.empty()) {
        page.nextToken = page.objects.back().key;
        break;
      }
      page.objects.push_back({name});
    }
    co_return page;
  }
  kj::Promise<ObjectResponse> get(std::string name) {
    gets.push_back(name);
    if (name == fail) co_return ObjectResponse{503, {}};
    if (name == missing || !data.contains(name)) co_return ObjectResponse{404, "<Error><Code>NoSuchKey</Code></Error>"};
    co_return ObjectResponse{200, data.at(name)};
  }
  kj::Promise<CreateResult> createOnce(std::string name, std::string bytes) {
    check(held("n"), "unfenced write");
    if (name.starts_with(usageRetentionPrefix("n")))
      check(!excluded.empty() && key(UsageRetentionKey{"n", excluded}) == name, "marker before exclusion");
    bool created = data.emplace(name, bytes).second;
    co_return CreateResult{created, created ? 200u : 412u};
  }
  kj::Promise<ObjectResponse> remove(std::string name) {
    check(held("n"), "unfenced delete");
    deletes.push_back(name);
    if (delayedDelete) co_await *std::exchange(delayedDelete, nullptr);
    if (failDelete) co_return ObjectResponse{503, {}};
    data.erase(name);
    co_return ObjectResponse{204, {}};
  }
};

using Usage = NodeUsage<Store, Store>;

void baseline(kj::WaitScope& wait) {
  // Uppercase applies a full legacy PUT. Lowercase delivers its reply.
  for (std::string order: {"AaBb", "ABab", "ABba", "BbAa", "BAba", "BAab"}) {
    Store s;
    auto old = kj::newPromiseAndFulfiller<void>();
    s.oldWrites = &old.promise;
    auto opening = Usage::open(s, s, "n", now, 0);
    check(!opening.poll(wait) && s.listed.empty() && s.gets.empty(), "read before old writes settled");
    uint64_t last = 0;
    for (char step: order) {
      if (step == 'A' || step == 'B') {
        last = step == 'A' ? 5u : 7u;
        s.data[legacy] = nodeUsageHourJson({"n", hour, 1, {{"x", {last}}, {"y", {4}}}});
      } else if (step == 'b') {
        s.totals[key(proof)] = UsageCounts{7};
      }
      check(!opening.poll(wait) && s.gets.empty(), "reply order authorized a seed");
    }
    old.fulfiller->fulfill();
    auto node = opening.wait(wait);
    s.oldWrites = nullptr;
    auto& ledger = node->ledger();
    check(ledger.retentionHours() == 744, "zero retention did not select 31 days");
    auto original = s.data.at(legacy);
    ledger.charge("x", hour, {1});
    bool ok = flushUsageBatch(ledger, 1).wait(wait);
    check(ok == (last == 7) && s.data.contains(key(first)) == ok && s.data.at(legacy) == original &&
        decodeUsageRecord(proof, s.data.at(key(proof))).requests == 7, "last application replaced acknowledged evidence");
    check(!s.gets.empty() && s.gets.front() == legacy, "did not reread exact legacy hour");
    if (!ok) continue;
    check(decodeUsageRecord(first, s.data.at(key(first))).requests == 8, "wrong proven baseline");
    node.reset();
    s.totals.clear();
    s.fail = legacy;
    node = Usage::open(s, s, "n", now, 999).wait(wait);
    auto& after = node->ledger();
    after.charge("x", hour, {2});
    check(after.retentionHours() == 744 && flushUsageBatch(after, 1).wait(wait) &&
        !s.data.contains(key(first)) && decodeUsageRecord(second, s.data.at(key(second))).requests == 10 &&
        s.data.at(legacy) == original && s.data.contains(key(proof)), "restart did not continue the replacement");
  }
  Store s;
  s.data[legacy] = nodeUsageHourJson({"n", hour, 1, {{"x", {5}}}});
  auto node = Usage::open(s, s, "n", now, 1).wait(wait);
  node->ledger().charge("x", hour, {1});
  check(!flushUsageBatch(node->ledger(), 1).wait(wait) && !s.data.contains(key(first)), "unproven legacy accepted");
  s.data.clear();
  check(!flushUsageBatch(node->ledger(), 1).wait(wait) && !s.data.contains(key(first)), "unproven absence accepted");
  s.empty = true;
  s.data[key(proof)] = encodeUsageRecord(proof, {5});
  check(!flushUsageBatch(node->ledger(), 1).wait(wait) && !s.data.contains(key(first)), "ignored a surviving proof");
  s.data[legacy] = nodeUsageHourJson({"n", hour, 1, {{"x", {5}}}});
  s.totals[key(proof)] = {7};
  check(!flushUsageBatch(node->ledger(), 1).wait(wait) && !s.data.contains(key(first)), "ignored conflicting proof");
  s.data.clear();
  s.totals.clear();
  check(flushUsageBatch(node->ledger(), 1).wait(wait) && decodeUsageRecord(first, s.data.at(key(first))).requests == 1,
      "confirmed empty baseline did not recover");
}

void cancelledPut(kj::WaitScope& wait) {
  Store s;
  auto permit = kj::newPromiseAndFulfiller<void>();
  auto old = permit.promise.then([&] {
    s.data[legacy] = nodeUsageHourJson({"n", hour, 1, {{"x", {5}}, {"y", {4}}}});
  }).fork();
  auto outstanding = old.addBranch();
  {
    auto client = old.addBranch();
    check(!client.poll(wait), "old PUT did not block");
  }  // Client cancellation leaves the remote write outstanding.
  s.oldWrites = &outstanding;
  s.data[legacy] = nodeUsageHourJson({"n", hour, 2, {{"x", {7}}, {"y", {4}}}});
  s.data[key(proof)] = encodeUsageRecord(proof, {7});
  auto opening = Usage::open(s, s, "n", now, 1);
  check(!opening.poll(wait) && s.gets.empty(), "cancellation authorized a seed");
  permit.fulfiller->fulfill();
  auto node = opening.wait(wait);
  s.oldWrites = nullptr;
  node->ledger().charge("x", hour, {1});
  check(!flushUsageBatch(node->ledger(), 1).wait(wait) && !s.data.contains(key(first)) &&
      decodeNodeUsageHour(s.data.at(legacy)).tenants.at("y").requests == 4, "late stale PUT became a baseline");
  s.data[legacy] = nodeUsageHourJson({"n", hour, 2, {{"x", {7}}, {"y", {4}}}});
  check(flushUsageBatch(node->ledger(), 1).wait(wait) &&
      decodeUsageRecord(first, s.data.at(key(first))).requests == 8, "durable evidence lost across restart");
  s.data[key(second)] = encodeUsageRecord(second, {9});
  node->ledger().charge("x", hour, {1});
  UsageRowKey third{"n", "x", hour, 3};
  s.missing = key(second);
  check(!flushUsageBatch(node->ledger(), 1).wait(wait) && !s.data.contains(key(third)),
      "missing replacement authorized a seed");
  s.missing.clear();
  check(flushUsageBatch(node->ledger(), 1).wait(wait) &&
      decodeUsageRecord(third, s.data.at(key(third))).requests == 10, "skipped the later replacement page");
}

void sweep(kj::WaitScope& wait) {
  const auto later = now + 2 * 3600000;
  const auto seal = key(UsageRetentionKey{"n", next});
  const auto oldSeal = key(UsageRetentionKey{"n", hour});
  const auto kept = key(UsageRowKey{"n", "x", next, 1});
  const auto neighbor = key(UsageRowKey{"a", "x", hour, 1});
  Store s;
  s.data = {{legacy, ""}, {key(first), ""}, {key(second), ""}, {key(proof), ""}, {neighbor, ""},
      {key(HourlyUsageKey{"n", next}), ""}, {kept, ""}, {key(UsageProofKey{"n", "x", next}), ""}, {oldSeal, ""}};
  s.fail = usageRetentionPrefix("n");
  rejected(wait, Usage::open(s, s, "n", now, 1));
  s.fail.clear();
  auto node = Usage::open(s, s, "n", now, 1).wait(wait);
  s.fail = usageRetentionPrefix("n");
  rejected(wait, node->sweep(later, 1));
  check(s.deletes.empty(), "deleted on incomplete seal");
  s.fail.clear();
  auto deferred = kj::newPromiseAndFulfiller<void>();
  s.delayedDelete = &deferred.promise;
  auto pass = node->sweep(later, 1);
  check(!pass.poll(wait) && s.data.contains(seal) && s.excluded == next && s.deletes == std::vector{legacy},
      "cleanup started before confirmed bound");
  auto outstanding = kj::newPromiseAndFulfiller<void>();
  s.oldWrites = &outstanding.promise;
  auto reopen = Usage::open(s, s, "n", now, 744);
  check(!reopen.poll(wait), "restart ignored old delete");
  deferred.fulfiller->fulfill();
  pass.wait(wait);
  node.reset();
  outstanding.fulfiller->fulfill();
  node = reopen.wait(wait);
  s.oldWrites = nullptr;
  node->ledger().charge("x", hour, {3});
  check(!node->ledger().dirtyCount(), "restart reopened an expired hour");
  check(s.data.size() == 5 && s.data.contains(seal) && s.data.contains(kept) && s.data.contains(neighbor) &&
      s.data.contains(key(UsageProofKey{"n", "x", next})) && s.data.contains(key(HourlyUsageKey{"n", next})),
      "cleanup left an expired form or removed retained usage");
  s.data[key(first)] = "late";
  s.failDelete = true;
  rejected(wait, node->sweep(now, 1));
  s.failDelete = false;
  s.stopAt = usageRowsPrefix("n");
  rejected(wait, node->sweep(now, 1));
  check(s.data.contains(key(first)), "removed a row after losing the fence");
  s.stopAt.clear();
  s.active = true;
  node->sweep(now, 1).wait(wait);
  check(!s.data.contains(key(first)) && s.data.size() == 5, "failed to clean a late lower revision");
}
}  // namespace

int main() {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  baseline(wait);
  cancelledPut(wait);
  sweep(wait);
}
