#include "node-usage.h"
#include "state/fresh-bucket.h"

#include <algorithm>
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
const UsageRowKey first{"n", "x", hour, 1}, second{"n", "x", hour, 2};

struct Store {
  Bucket expected = newBucket(integration::FORMAT);
  std::map<std::string, std::string> data;
  std::vector<std::string> listed, gets, deletes;
  std::string excluded, fail, stopAt, missing;
  bool active = true, settled = false, failDelete = false;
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
  // One entry per page in byte order. With `directories`, as the bundled
  // store lists: up to `limit` entries, one directory at a time (`acme/`
  // before `acme-staging/`), and the client's order check on each page.
  bool directories = false;
  kj::Promise<ObjectListingPage> listPage(std::string prefix, uint32_t limit,
      std::string token, std::string delimiter = {}) {
    check((delimiter.empty() || delimiter == "/") && limit, "unexpected listing");
    listed.push_back(prefix);
    if (stopAt == prefix) active = false;
    if (fail == prefix) failStorage("incomplete listing");
    auto order = [&](std::string name) {
      if (directories) std::replace(name.begin(), name.end(), '/', '\x01');
      return name;
    };
    std::vector<std::string> names;
    for (const auto& [name, body]: data) {
      if (name.starts_with(prefix)) names.push_back(name);
    }
    std::sort(names.begin(), names.end(), [&](const auto& a, const auto& b) { return order(a) < order(b); });
    std::vector<std::string> entries;
    for (const auto& name: names) {
      auto slash = delimiter.empty() ? std::string::npos : name.find('/', prefix.size());
      auto entry = slash == std::string::npos ? name : name.substr(0, slash + 1);
      if ((token.empty() || order(token) < order(entry)) && (entries.empty() || entries.back() != entry))
        entries.push_back(std::move(entry));
    }
    ObjectListingPage page;
    const size_t size = directories ? limit : 1;
    if (entries.size() > size) {
      entries.resize(size);
      page.nextToken = entries.back();
    }
    for (auto& entry: entries) {
      if (!delimiter.empty() && entry.ends_with('/')) {
        page.commonPrefixes.push_back(std::move(entry));
      } else {
        requireStorage(page.objects.empty() || page.objects.back().key < entry, "invalid or unordered object page entry");
        page.objects.push_back({std::move(entry)});
      }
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

void firstRow(kj::WaitScope& wait) {
  Store s;
  auto node = Usage::open(s, s, "n", now, 0).wait(wait);
  auto& ledger = node->ledger();
  check(ledger.retentionHours() == 744, "zero retention did not select 31 days");
  ledger.charge("x", hour, {5, 6, 7, 8, 9});
  s.fail = usageRevisionsPrefix("n", "x", hour);
  check(!flushUsageBatch(ledger, 1).wait(wait) && s.data.empty(), "incomplete listing authorized a first row");
  s.fail.clear();
  s.stopAt = usageRevisionsPrefix("n", "x", hour);
  check(!flushUsageBatch(ledger, 1).wait(wait) && s.data.empty(), "lost fence authorized a first row");
  s.stopAt.clear();
  s.active = true;
  check(flushUsageBatch(ledger, 1).wait(wait) && s.gets.empty() && s.data.size() == 1 &&
      s.data.at(key(first)) == encodeUsageRecord(first, {5, 6, 7, 8, 9}), "wrong first row or extra read");
  for (const auto& prefix: s.listed)
    check(prefix == usageRetentionPrefix("n") || prefix == usageRevisionsPrefix("n", "x", hour),
        "first row waited on another listing");
  node.reset();
  node = Usage::open(s, s, "n", now, 999).wait(wait);
  node->ledger().charge("x", hour, {2});
  check(node->ledger().retentionHours() == 744 && flushUsageBatch(node->ledger(), 1).wait(wait) &&
      !s.data.contains(key(first)) && s.data.at(key(second)) == encodeUsageRecord(second, {7, 6, 7, 8, 9}),
      "restart did not continue the latest row");
}

void cancelledPut(kj::WaitScope& wait) {
  Store s;
  UsageRowKey neighbor{"n", "y", hour, 1};
  s.data[key(neighbor)] = encodeUsageRecord(neighbor, {4});
  auto permit = kj::newPromiseAndFulfiller<void>();
  auto old = permit.promise.then([&] {
    s.data[key(first)] = encodeUsageRecord(first, {7});
  }).fork();
  auto outstanding = old.addBranch();
  {
    auto client = old.addBranch();
    check(!client.poll(wait), "old PUT did not block");
  }  // Client cancellation leaves the remote write outstanding.
  s.oldWrites = &outstanding;
  auto opening = Usage::open(s, s, "n", now, 1);
  check(!opening.poll(wait) && s.listed.empty() && s.gets.empty(), "cancellation authorized a seed");
  permit.fulfiller->fulfill();
  auto node = opening.wait(wait);
  s.oldWrites = nullptr;
  node->ledger().charge("x", hour, {1});
  check(flushUsageBatch(node->ledger(), 1).wait(wait) && !s.data.contains(key(first)) &&
      decodeUsageRecord(second, s.data.at(key(second))).requests == 8 &&
      decodeUsageRecord(neighbor, s.data.at(key(neighbor))).requests == 4, "lost a late PUT or changed a peer");
  // A failed prune can leave a lower revision on the first page.
  s.data[key(first)] = encodeUsageRecord(first, {7});
  node->ledger().charge("x", hour, {1});
  UsageRowKey third{"n", "x", hour, 3};
  s.missing = key(second);
  check(!flushUsageBatch(node->ledger(), 1).wait(wait) && !s.data.contains(key(third)),
      "missing replacement authorized a seed");
  s.missing.clear();
  check(flushUsageBatch(node->ledger(), 1).wait(wait) &&
      decodeUsageRecord(third, s.data.at(key(third))).requests == 9, "skipped the later replacement page");
}

void sweep(kj::WaitScope& wait) {
  const auto later = now + 2 * 3600000;
  const auto seal = key(UsageRetentionKey{"n", next});
  const auto oldSeal = key(UsageRetentionKey{"n", hour});
  const auto kept = key(UsageRowKey{"n", "x", next, 1});
  const auto neighbor = key(UsageRowKey{"a", "x", hour, 1});
  Store s;
  s.data = {{key(first), ""}, {key(second), ""}, {neighbor, ""}, {kept, ""}, {oldSeal, ""}};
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
  check(!pass.poll(wait) && s.data.contains(seal) && s.excluded == next && s.deletes == std::vector{key(first)},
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
  check(s.data.size() == 3 && s.data.contains(seal) && s.data.contains(kept) && s.data.contains(neighbor),
      "cleanup left an expired revision or removed retained usage");
  for (const auto& prefix: s.listed)
    check(prefix == usageRetentionPrefix("n") || prefix == usageRowsPrefix("n") || prefix == usageRowsPrefix("n", "x"),
        "swept an unrelated prefix");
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
  check(!s.data.contains(key(first)) && s.data.size() == 3, "failed to clean a late lower revision");
}

// Decision 174: tenants `acme` and `acme-staging` on a store that lists
// directory by directory. One recursive page across both is out of order.
void tenantPrefixes(kj::WaitScope& wait) {
  const auto later = now + 2 * 3600000;
  Store s;
  s.directories = true;
  std::vector<UsageRowKey> expired, kept;
  for (auto tenant: {"acme", "acme-staging"}) {
    expired.push_back({"n", tenant, hour, 1});
    kept.push_back({"n", tenant, next, 1});
  }
  for (const auto& rows: {expired, kept})
    for (const auto& row: rows) s.data[key(row)] = "";
  auto node = Usage::open(s, s, "n", now, 1).wait(wait);
  node->sweep(later).wait(wait);
  for (const auto& row: expired) check(!s.data.contains(key(row)), "left an expired row of a tenant");
  for (const auto& row: kept) check(s.data.contains(key(row)), "removed a retained row of a tenant");
}
}  // namespace

int main() {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  firstRow(wait);
  cancelledPut(wait);
  sweep(wait);
  tenantPrefixes(wait);
}
