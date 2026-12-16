#include "usage-fence.h"
#include "state/fresh-bucket.h"
#include "support.h"

#include <cstdlib>
#include <unistd.h>
#include <fstream>
#include <stdexcept>

namespace {
using namespace coworkerd;
using namespace coworkerd::catalog;
using namespace coworkerd::state;
namespace fs = std::filesystem;

void check(bool ok, const char* why) {
  if (!ok) throw std::runtime_error(why);
}

template <typename Run>
void refuses(Run run, const char* why) {
  try { run(); }
  catch (const kj::Exception&) { return; }
  throw std::runtime_error(why);
}

const std::string hour = "2026-02-03T05", next = "2026-02-03T06";
const auto now = usageHourStartMs(hour) + 1800000;
const UsageProofKey proof{"n", "x", hour};
const UsageRowKey row{"n", "x", hour, 1};
const UsageRowKey secondRow{"n", "x", hour, 2};
const std::string legacy = key(HourlyUsageKey{"n", hour});
const std::string seal = key(UsageRetentionKey{"n", next});

// Keep the object store across restarts. Delaying the reply and applying
// the mutation are separate steps, including after caller cancellation.
struct Store {
  std::map<std::string, std::string> data;
  std::vector<std::string> mutations;
  size_t lists = 0;
  kj::Promise<void>* gate = nullptr;
  kj::Promise<void>* listing = nullptr;
  kj::Promise<void>* reading = nullptr;
  bool refused = false, failConfirmation = false;
  uint32_t retries = 0;
  std::string failedRead, missing;
  kj::Promise<void>* prune = nullptr;
  bool ambiguous = false, busy = false, replay = false;
  std::function<void()> inspect;

  kj::Promise<ObjectListingPage> listPage(std::string prefix, uint32_t limit,
      std::string token, std::string delimiter = {}) {
    ++lists;
    if (failConfirmation && prefix == usageRetentionPrefix("n") && data.contains(seal))
      failStorage("failed final retention listing");
    check(delimiter.empty() && limit > 0, "unexpected list");
    ObjectListingPage page;
    for (auto& [name, bytes]: data) {
      if (!name.starts_with(prefix) || name <= token) continue;
      if (page.objects.size() == limit) {
        page.nextToken = page.objects.back().key;
        break;
      }
      page.objects.push_back({name});
    }
    if (listing && prefix == usageRetentionPrefix("n")) co_await *std::exchange(listing, nullptr);
    co_return page;
  }

  kj::Promise<ObjectResponse> get(std::string name) {
    if (reading) co_await *std::exchange(reading, nullptr);
    if (name == failedRead) failStorage("failed fixture GET");
    if (!data.contains(name)) co_return ObjectResponse{404, "<Error><Code>NoSuchKey</Code></Error>"};
    co_return ObjectResponse{200, data.at(name)};
  }

  kj::Promise<CreateResult> createOnce(std::string name, std::string bytes) {
    mutations.push_back(name);
    if (inspect) inspect();
    if (gate) co_await *std::exchange(gate, nullptr);
    if (refused) failStorage("connection refused before PUT");
    if (busy) co_return CreateResult{false, 409};
    bool created = data.emplace(name, bytes).second;
    if (ambiguous) {
      auto error = storageFailure(kj::Exception::Type::FAILED, kj::str("lost PUT reply"));
      markWriteOutcomeUnknown(error);
      throw kj::mv(error);
    }
    co_return CreateResult{created, created ? 200u : 412u, 0, replay, retries};
  }

  kj::Promise<ObjectResponse> remove(std::string name) {
    mutations.push_back(name);
    if (inspect) inspect();
    if (gate) co_await *std::exchange(gate, nullptr);
    if (prune) co_await *std::exchange(prune, nullptr);
    if (!missing.empty()) co_return ObjectResponse{404, "<Error><Code>" + missing + "</Code></Error>"};
    data.erase(name);
    if (ambiguous) co_return ObjectResponse{503, {}};
    co_return ObjectResponse{204, {}};
  }
};

using Fence = UsageFence<Store>;
struct Fixture {
  fs::path dir;
  Store store;
  Bucket bucket = newBucket(integration::FORMAT);
  bool owns = true;

  Fixture() {
    auto tmp = (fs::temp_directory_path() / "usage-fence.XXXXXX").string();
    check(::mkdtemp(tmp.data()) != nullptr, "temporary directory");
    dir = tmp;
    std::ofstream(dir / "cluster-id") << bucket.clusterId;
  }
  ~Fixture() {
    std::error_code error;
    fs::remove_all(dir, error);
  }

  UsageAuthority<Store> authority() {
    return {[this](const Store& client, const Bucket& expected, const std::string& owner) {
      return owns && &client == &store && expected == bucket && owner == "n";
    }, {}, {}};
  }

  UsageAuthority<Store> fresh() {
    auto a = authority();
    a.provision = [this]() -> kj::Promise<UsageOrigin> {
      co_return UsageOrigin{bucket, "n", UsageOrigin::FRESH, {}};
    };
    return a;
  }

  Fence writer(UsageAuthority<Store> a) { return Fence(store, dir, bucket, "n", std::move(a)); }
  std::string journal() { return readFile(dir / "usage-writer"); }
};

void launcher(kj::WaitScope& wait) {
  Fixture f;
  auto owns = [&] { return f.owns; };
  refuses([&] {
    Fence owner(f.store, f.dir, f.bucket, "n", owns);
    owner.open(now, 1).wait(wait);
  }, "empty directory established fresh history");
  {
    Fence owner(f.store, f.dir, f.bucket, "n", owns, true);
    auto usage = owner.open(now, 1).wait(wait);
    f.store.inspect = [&] {
      check(fs::file_size(f.dir / "usage-writer.lock") == 64, "fresh grant not consumed before first PUT");
    };
    usage->ledger().charge("x", hour, {5});
    check(flushUsageBatch(usage->ledger(), 1).wait(wait), "fresh launcher blocked");
    f.store.inspect = {};
  }
  {
    Fence owner(f.store, f.dir, f.bucket, "n", owns);
    auto usage = owner.open(now, 1).wait(wait);
    usage->ledger().charge("x", hour, {2});
    check(flushUsageBatch(usage->ledger(), 1).wait(wait), "restart did not continue writer");
    UsageRowKey second{"n", "x", hour, 2};
    check(!f.store.data.contains(key(row)) && decodeUsageRecord(second, f.store.data.at(key(second))).requests == 7,
        "restart reset live usage");
    usage->sweep(now + 7200000, 1).wait(wait);
  }
  {
    Fence owner(f.store, f.dir, f.bucket, "n", owns, true);
    auto usage = owner.open(now, 744).wait(wait);
    check(!owner.confirmsEmpty(proof) && owner.confirmsEmpty({"n", "x", next}), "restart lost sealed boundary");
    usage->ledger().charge("x", hour, {1});
    check(!usage->ledger().dirtyCount(), "clock rollback reopened usage");
  }
  fs::remove(f.dir / "usage-writer");
  refuses([&] {
    Fence owner(f.store, f.dir, f.bucket, "n", owns, true);
    owner.open(now, 1).wait(wait);
  }, "second fresh grant reset a lost journal");
  check(!fs::exists(f.dir / "usage-writer"), "failed provisioning replaced a lost journal");
}

void admission(kj::WaitScope& wait) {
  Fixture f;
  refuses([&] { f.writer(f.authority()).open(now, 1).wait(wait); }, "missing origin treated as fresh");
  auto gate = kj::newPromiseAndFulfiller<void>();
  auto a = f.authority();
  a.provision = [&]() -> kj::Promise<UsageOrigin> {
    co_await gate.promise;
    co_return UsageOrigin{f.bucket, "n", UsageOrigin::FRESH, {}};
  };
  auto owner = f.writer(std::move(a));
  auto opening = owner.open(now, 1);
  check(!opening.poll(wait) && !owner.held("n") && !f.store.lists, "opened before prior exclusion");
  refuses([&] { auto contender = f.writer(f.fresh()); }, "two writers held one directory");
  f.owns = false;
  gate.fulfiller->fulfill();
  refuses([&] { opening.wait(wait); }, "lost provisioning authority");
  f.owns = true;
  check(!fs::exists(f.dir / "usage-writer") && !f.store.lists, "lost authority committed origin");
}

void binding(kj::WaitScope& wait) {
  Fixture f;
  auto bad = f.authority();
  bad.provision = [&]() -> kj::Promise<UsageOrigin> {
    co_return UsageOrigin{newBucket(integration::FORMAT), "n", UsageOrigin::FRESH, {}};
  };
  refuses([&] { f.writer(bad).open(now, 1).wait(wait); }, "foreign origin accepted");
  {
    auto owner = f.writer(f.fresh());
    owner.open(now, 1).wait(wait);
    check(owner.bucket() == f.bucket && !owner.held("other"), "wrong owner");
    refuses([&] { owner.open(now, 1).wait(wait); }, "two ledgers on a single writer");
    f.owns = false;
    check(!owner.held("n"), "ownership loss ignored");
    f.owns = true;
    check(!owner.held("n"), "lost writer revived");
  }
  refuses([&] { Fence other(f.store, f.dir, f.bucket, "other", f.authority()); }, "foreign node reused journal");
  refuses([&] { Fence other(f.store, f.dir, newBucket(integration::FORMAT), "n", f.authority()); },
      "foreign bucket reused directory");
  std::ofstream(f.dir / "usage-writer", std::ios::app) << "clean\n";
  refuses([&] { auto owner = f.writer(f.fresh()); }, "corrupt journal accepted");
}

void imported(kj::WaitScope& wait) {
  Fixture f;
  UsageCounts total{9007199254740993ull, 9007199254740995ull, 9007199254740997ull, 3.125, 7.25};
  UsageProofKey empty{"n", "empty", hour};
  {
    auto a = f.authority();
    a.provision = [&]() -> kj::Promise<UsageOrigin> {
      UsageOrigin result{f.bucket, "n", UsageOrigin::IMPORTED, {{proof, total}, {empty, {}}}};
      co_return result;
    };
    auto owner = f.writer(std::move(a));
    owner.open(now, 1).wait(wait);
  }
  auto owner = f.writer(f.authority());
  auto usage = owner.open(now, 1).wait(wait);
  auto got = owner.acknowledged(proof);
  check(got && encodeUsageRecord(proof, *got) == encodeUsageRecord(proof, total),
      "acknowledged counters did not survive restart");
  check(!owner.confirmsEmpty(proof) && owner.confirmsEmpty(empty) && !owner.acknowledged(empty),
      "confused acknowledged and empty evidence");
  for (UsageProofKey other: {UsageProofKey{"other", "x", hour}, {"n", "x", next}, {"n", "y", hour}}) {
    check(!owner.acknowledged(other) && !owner.confirmsEmpty(other), "borrowed another baseline");
  }
  check(f.store.mutations == std::vector{key(proof)}, "repeated or missing imported proof");
  f.store.mutations.clear();
  auto& ledger = usage->ledger();
  ledger.charge("y", hour, {1});
  check(!flushUsageBatch(ledger, 1).wait(wait) && f.store.mutations.empty(), "missing evidence seeded zero");
  ledger.charge("empty", hour, {1});
  flushUsageBatch(ledger, 2).wait(wait);
  check(f.store.data.contains(key(UsageRowKey{"n", "empty", hour, 1})), "confirmed empty tenant blocked");
}

void overwrite(kj::WaitScope& wait) {
  for (std::string order: {"AaBb", "ABab", "ABba", "BbAa", "BAab", "BAba"}) {
    Fixture f;
    auto a = f.authority();
    uint64_t last = 0, acknowledged = 0;
    unsigned delivered = 0;
    auto first = kj::newPromiseAndFulfiller<void>();
    auto second = kj::newPromiseAndFulfiller<void>();
    // The two legacy snapshots are cumulative. Acknowledging the earlier
    // snapshot late cannot withdraw the newer snapshot's extra two.
    auto receipt = [&](kj::Promise<void> reply, uint64_t cumulative) -> kj::Promise<void> {
      co_await reply;
      acknowledged = std::max(acknowledged, cumulative);
      ++delivered;
    };
    a.provision = [&]() -> kj::Promise<UsageOrigin> {
      co_await kj::joinPromises(kj::arr(receipt(kj::mv(first.promise), 5), receipt(kj::mv(second.promise), 7)));
      co_return UsageOrigin{f.bucket, "n", UsageOrigin::IMPORTED, {{proof, UsageCounts{acknowledged}}}};
    };
    {
      auto owner = f.writer(std::move(a));
      auto start = owner.open(now, 1);
      check(!start.poll(wait), "opened before either reply");
      unsigned replies = 0;
      for (auto step: order) {
        if (step == 'A' || step == 'B') {
          last = step == 'A' ? 5 : 7;
          f.store.data[legacy] = nodeUsageHourJson({"n", hour, 1, {{"x", {last}}}});
        } else {
          (step == 'a' ? first : second).fulfiller->fulfill();
          ++replies;
        }
        auto ready = start.poll(wait);
        check(delivered == replies && ready == (replies == 2) && owner.held("n") == ready &&
            (ready || (!f.store.lists && f.store.mutations.empty())), "legacy response admitted writer");
      }
      start.wait(wait);
    }
    auto owner = f.writer(f.authority());
    auto usage = owner.open(now, 1).wait(wait);
    usage->ledger().charge("x", hour, {1});
    auto ok = flushUsageBatch(usage->ledger(), 1).wait(wait);
    check(ok == (last == 7) && f.store.data.contains(key(row)) == ok &&
        decodeUsageRecord(proof, f.store.data.at(key(proof))).requests == 7,
        "last writer displaced acknowledged total");
    if (ok) check(decodeUsageRecord(row, f.store.data.at(key(row))).requests == 8, "baseline charged twice");
  }
}

kj::Promise<void> dispatch(Fence& owner, bool deleting) {
  if (deleting) co_await owner.remove(key(row));
  else co_await owner.createOnce(key(row), encodeUsageRecord(row, {3}));
}

void cancelled(kj::WaitScope& wait) {
  for (bool deleting: {false, true}) {
    Fixture f;
    auto& s = f.store;
    if (deleting) s.data[key(row)] = encodeUsageRecord(row, {5});
    {
      auto owner = f.writer(f.fresh());
      auto usage = owner.open(now, 1).wait(wait);
      auto gate = kj::newPromiseAndFulfiller<void>();
      (deleting ? s.prune : s.gate) = &gate.promise;
      usage->ledger().charge("x", hour, {deleting ? 2u : 3u});
      bool reserved = false;
      s.inspect = [&] {
        auto expected = std::string(deleting ? "\nDELETE\n" : "\nPUT\n") + key(row) + "\n";
        reserved = f.journal().ends_with(expected);
      };
      {
        auto attempt = flushUsageBatch(usage->ledger(), 1);
        check(!attempt.poll(wait) && s.mutations.size() == (deleting ? 2u : 1u), "missing delayed mutation");
        if (deleting) {
          check(s.mutations == std::vector{key(secondRow), key(row)} && s.data.contains(key(row)) &&
              decodeUsageRecord(secondRow, s.data.at(key(secondRow))).requests == 7, "pruned before successor");
        }
        check(reserved, "mutation dispatched before disk intent");
      }
      s.inspect = {};
      check(!owner.held("n"), "cancelled request released writer");
      refuses([&] { owner.excludeBefore("n", next).wait(wait); }, "cancelled mutation allowed seal");
    }
    const auto reads = s.lists;
    refuses([&] { f.writer(f.fresh()).open(now, 1).wait(wait); }, "restart forgot cancelled mutation");
    auto a = f.authority();
    a.exclude = [](UsageIntent intent) -> kj::Promise<UsageIntent> {
      intent.attempt += "wrong";
      co_return intent;
    };
    refuses([&] { f.writer(a).open(now, 1).wait(wait); }, "settled another attempt on same key");
    auto gate = kj::newPromiseAndFulfiller<void>();
    a.exclude = [&](UsageIntent intent) -> kj::Promise<UsageIntent> {
      check(intent.deleting == deleting && intent.key == key(row), "wrong pending operation");
      co_await gate.promise;
      co_return intent;
    };
    auto successor = f.writer(std::move(a));
    auto opening = successor.open(now, 1);
    check(!opening.poll(wait) && s.lists == reads, "read before previous mutation excluded");
    if (deleting) s.data.erase(key(row));
    else s.data[key(row)] = encodeUsageRecord(row, {3});
    gate.fulfiller->fulfill();
    auto usage = opening.wait(wait);
    check(successor.held("n") && f.journal().ends_with("clean\n"), "failed to retire exact attempt");
    usage->ledger().charge("x", hour, {1});
    check(flushUsageBatch(usage->ledger(), 1).wait(wait), "could not continue after exclusion");
    UsageRowKey written{"n", "x", hour, deleting ? 3u : 2u};
    check(decodeUsageRecord(written, s.data.at(key(written))).requests == (deleting ? 8u : 4u),
        "seeded before late mutation");
  }
}

void ambiguous(kj::WaitScope& wait) {
  for (auto kind: {"lost PUT", "failed DELETE", "conflict", "readback", "retried"}) {
    Fixture f;
    auto& s = f.store;
    s.busy = std::string_view(kind) == "conflict";
    s.replay = std::string_view(kind) == "readback";
    s.retries = std::string_view(kind) == "retried";
    s.ambiguous = !s.busy && !s.replay && !s.retries;
    if (std::string_view(kind) == "failed DELETE") s.data[key(secondRow)] = encodeUsageRecord(secondRow, {7});
    {
      auto owner = f.writer(f.fresh());
      owner.open(now, 1).wait(wait);
      refuses([&] { dispatch(owner, std::string_view(kind) == "failed DELETE").wait(wait); },
          "ambiguous result settled mutation");
      check(!owner.held("n") && !f.journal().ends_with("clean\n"), "unresolved request lost its reservation");
    }
    refuses([&] { f.writer(f.authority()).open(now, 1).wait(wait); }, "restart trusted transport or GET");
  }
}

void sealing(kj::WaitScope& wait) {
  for (bool deleting: {false, true}) {
    Fixture f;
    auto owner = f.writer(f.fresh());
    auto usage = owner.open(now, 1).wait(wait);
    auto gate = kj::newPromiseAndFulfiller<void>();
    f.store.gate = &gate.promise;
    if (deleting) f.store.data[key(secondRow)] = encodeUsageRecord(secondRow, {7});
    auto call = dispatch(owner, deleting);
    check(!call.poll(wait), "request finished before settlement");
    auto sweep = usage->sweep(now + 7200000);
    check(!sweep.poll(wait) && f.store.mutations.size() == 1, "sealed over outstanding request");
    refuses([&] { dispatch(owner, false).wait(wait); }, "overlapping mutation admitted");
    gate.fulfiller->fulfill();
    call.wait(wait);
    sweep.wait(wait);
    check(f.store.mutations.at(1) == seal && f.store.data.contains(seal) &&
        !f.store.data.contains(key(row)), "cleanup skipped confirmed seal");
    refuses([&] { dispatch(owner, false).wait(wait); }, "sealed hour reopened");
  }
}

void contradictions(kj::WaitScope& wait) {
  Fixture f;
  auto a = f.authority();
  a.provision = [&]() -> kj::Promise<UsageOrigin> {
    UsageOrigin result{f.bucket, "n", UsageOrigin::IMPORTED, {{proof, {}}, {proof, UsageCounts{7}}}};
    co_return result;
  };
  refuses([&] { f.writer(a).open(now, 1).wait(wait); }, "contradictory import accepted");
  check(!fs::exists(f.dir / "usage-writer"), "partial import published");
  a.provision = [&]() -> kj::Promise<UsageOrigin> {
    UsageOrigin result{f.bucket, "n", UsageOrigin::IMPORTED, {{proof, {}}}};
    co_return result;
  };
  auto owner = f.writer(a);
  auto usage = owner.open(now, 1).wait(wait);
  f.store.data[legacy] = nodeUsageHourJson({"n", hour, 2, {{"x", {7}}}});
  f.store.data[key(proof)] = encodeUsageRecord(proof, {7});
  usage->ledger().charge("x", hour, {1});
  check(!flushUsageBatch(usage->ledger(), 1).wait(wait) && !f.store.data.contains(key(row)),
      "legacy seed overrode explicit empty evidence");
}

void refusedCreate(kj::WaitScope& wait) {
  Fixture f;
  {
    auto owner = f.writer(f.fresh());
    auto usage = owner.open(now, 1).wait(wait);
    auto& ledger = usage->ledger();
    f.store.refused = true;
    ledger.charge("x", hour, {5});
    check(!flushUsageBatch(ledger, 1).wait(wait) && ledger.isDirty({"n", hour, "x"}) &&
        owner.held("n") && f.journal().ends_with("clean\n") && !f.store.data.contains(key(row)),
        "connection refusal stopped writer");
    f.store.refused = false;
    ledger.charge("y", hour, {3});
    check(ledger.flush({"n", hour, "y"}).wait(wait), "refusal blocked sibling");
    check(ledger.flush({"n", hour, "x"}).wait(wait) &&
        decodeUsageRecord(row, f.store.data.at(key(row))).requests == 5, "lost charge on retry");
  }
  auto reopened = f.writer(f.authority());
  reopened.open(now, 1).wait(wait);
  check(reopened.held("n"), "refusal blocked restart");
}

void retiredHistory(kj::WaitScope& wait) {
  Fixture f;
  f.store.data[legacy] = nodeUsageHourJson({"n", hour, 2, {{"x", {7}}}});
  auto a = f.authority();
  a.provision = [&]() -> kj::Promise<UsageOrigin> {
    co_return UsageOrigin{f.bucket, "n", UsageOrigin::IMPORTED, {{proof, UsageCounts{7}}}};
  };
  f.store.refused = true;
  refuses([&] { f.writer(a).open(now + 86400000, 48).wait(wait); }, "opened without imported proof");
  f.store.refused = false;
  f.writer(f.authority()).open(now + 86400000, 48).wait(wait);
  f.owns = false;
  fs::remove_all(f.dir);
  auto counts = readUsageProof(f.store, proof).wait(wait);
  auto prior = readLegacyHour(f.store, {"n", hour}).wait(wait);
  check(counts && prior && counts->requests == 7 && prior->tenants.at("x").requests == counts->requests &&
      !f.store.data.contains(key(row)), "retired history needs another charge");
}

void existingEvidence(kj::WaitScope& wait) {
  for (bool matches: {false, true}) {
    Fixture f;
    auto a = f.authority();
    UsageProofKey retained{"n", "x", next};
    f.store.data[seal] = formatOnlyBody(f.bucket.format);
    f.store.data[key(retained)] = encodeUsageRecord(retained, {matches ? 9u : 8u});
    a.provision = [&]() -> kj::Promise<UsageOrigin> {
      co_return UsageOrigin{f.bucket, "n", UsageOrigin::IMPORTED,
          {{proof, UsageCounts{7}}, {retained, UsageCounts{9}}}};
    };
    auto owner = f.writer(a);
    if (matches) owner.open(now + 3600000, 1).wait(wait);
    else refuses([&] { owner.open(now + 3600000, 1).wait(wait); }, "conflicting proof accepted");
    check(f.store.mutations == std::vector{key(retained)} && owner.held("n") == matches &&
        f.journal().ends_with("clean\n"), "expired or unconfirmed legacy proof");
  }
}

void numericProof(kj::WaitScope& wait) {
  for (int mismatch = 0; mismatch < 6; ++mismatch) {
    Fixture f;
    auto a = f.authority();
    UsageCounts imported{UINT64_MAX, 5, 9, 0.0, 0.0};
    auto existing = imported;
    existing.cpuMs = existing.isolateMs = -0.0;
    if (mismatch == 1) --existing.requests;
    if (mismatch == 2) ++existing.logLines;
    if (mismatch == 3) ++existing.egressBytes;
    if (mismatch == 4) existing.cpuMs = 0.5;
    if (mismatch == 5) existing.isolateMs = 0.5;
    auto prior = encodeUsageRecord(proof, existing);
    check(prior != encodeUsageRecord(proof, imported), "proof fixture used identical bytes");
    f.store.data[key(proof)] = prior;
    a.provision = [&]() -> kj::Promise<UsageOrigin> {
      co_return UsageOrigin{f.bucket, "n", UsageOrigin::IMPORTED, {{proof, imported}}};
    };
    auto owner = f.writer(a);
    if (mismatch) {
      refuses([&] { owner.open(now, 1).wait(wait); }, "unequal numeric proof accepted");
    } else {
      owner.open(now, 1).wait(wait);
    }
    check(owner.held("n") == !mismatch && f.store.data.at(key(proof)) == prior &&
        f.store.mutations == std::vector{key(proof)}, "incorrect numeric proof recovery");
  }
}

void deletionProof(kj::WaitScope& wait) {
  Fixture f;
  auto greatest = key(UsageRetentionKey{"n", hour});
  f.store.data[greatest] = formatOnlyBody(f.bucket.format);
  f.store.data[key(row)] = encodeUsageRecord(row, {5});
  auto owner = f.writer(f.fresh());
  auto gate = kj::newPromiseAndFulfiller<void>();
  f.store.listing = &gate.promise;
  auto start = owner.open(now, 1);
  check(!start.poll(wait) && !owner.held("n"), "early startup admission");
  refuses([&] { dispatch(owner, false).wait(wait); }, "startup admitted direct create");
  gate.fulfiller->fulfill();
  start.wait(wait);
  refuses([&] { owner.remove(key(row)).wait(wait); }, "deleted sole retained row");
  owner.excludeBefore("n", next).wait(wait);
  refuses([&] { owner.remove(key(row)).wait(wait); }, "unconfirmed cutoff deleted row");
  refuses([&] { owner.remove(legacy).wait(wait); }, "unconfirmed cutoff deleted history");
  refuses([&] { owner.remove(greatest).wait(wait); }, "deleted greatest marker");
  check(f.store.data.at(greatest) == formatOnlyBody(f.bucket.format), "lost confirmed retention marker");
  check(f.store.mutations.empty() && owner.held("n") && f.journal().ends_with("clean\n"),
      "invalid deletion reached bucket");
}

void predecessor(kj::WaitScope& wait) {
  Fixture f;
  auto owner = f.writer(f.fresh());
  owner.open(now, 1).wait(wait);
  f.store.data[key(row)] = encodeUsageRecord(row, {5});
  auto replace = [&] { return owner.createOnce(key(secondRow), encodeUsageRecord(secondRow, {8})); };
  f.store.failedRead = key(row);
  refuses([&] { replace().wait(wait); }, "unreadable predecessor admitted");
  f.store.failedRead.clear();
  auto gate = kj::newPromiseAndFulfiller<void>();
  f.store.reading = &gate.promise;
  auto create = replace();
  check(!create.poll(wait) && f.store.mutations.empty(), "replacement skipped predecessor");
  owner.excludeBefore("n", next).wait(wait);
  gate.fulfiller->fulfill();
  refuses([&] { create.wait(wait); }, "late predecessor reopened sealed hour");
  check(f.store.mutations.empty() && owner.held("n") && f.journal().ends_with("clean\n"),
      "failed predecessor left a reservation");
}

void definitiveReplies(kj::WaitScope& wait) {
  for (bool absent: {false, true}) {
    Fixture f;
    auto owner = f.writer(f.fresh());
    auto usage = owner.open(now, 1).wait(wait);
    f.store.failedRead = legacy;
    usage->ledger().charge("x", hour, {5});
    check(!flushUsageBatch(usage->ledger(), 1).wait(wait) && f.store.mutations.empty() &&
        owner.held("n") && f.journal().ends_with("clean\n"), "failed seed did not stay clean");
    f.store.failedRead.clear();
    f.store.data[key(row)] = encodeUsageRecord(row, {5});
    auto reply = owner.createOnce(key(row), encodeUsageRecord(row, {8})).wait(wait);
    check(!reply.created && reply.status == 412 && owner.held("n") && f.journal().ends_with("clean\n"),
        "direct 412 left reservation");
    f.store.data[key(secondRow)] = encodeUsageRecord(secondRow, {7});
    f.store.data.erase(key(row));
    f.store.missing = absent ? "NoSuchKey" : "NoSuchBucket";
    if (absent) owner.remove(key(row)).wait(wait);
    else refuses([&] { owner.remove(key(row)).wait(wait); }, "unverified missing bucket");
    check(owner.held("n") == absent && f.journal().ends_with("clean\n") == absent,
        "incorrect missing DELETE disposition");
  }
}

void confirmation(kj::WaitScope& wait) {
  Fixture f;
  auto owner = f.writer(f.fresh());
  auto usage = owner.open(now, 1).wait(wait);
  f.store.data[legacy] = nodeUsageHourJson({"n", hour, 1, {{"x", {5}}}});
  f.store.failConfirmation = true;
  refuses([&] { usage->sweep(now + 7200000).wait(wait); }, "failed final listing permitted cleanup");
  refuses([&] { owner.remove(legacy).wait(wait); }, "unconfirmed marker permitted direct removal");
  check(owner.held("n") && f.journal().ends_with("clean\n") && f.store.data.contains(legacy) &&
      f.store.data.contains(seal), "failed confirmation lost reservation state");
  f.store.failConfirmation = false;
  usage->sweep(now + 7200000).wait(wait);
  check(!f.store.data.contains(legacy) && f.store.data.contains(seal), "confirmed cleanup did not resume");
}

void limits(kj::WaitScope& wait) {
  Fixture f;
  UsageProofKey id{std::string(255, 'n'), std::string(63, 't'), hour};
  UsageCounts maximum{UINT64_MAX, UINT64_MAX, UINT64_MAX, 1.0, 2.0};
  {
    UsageAuthority<Store> a;
    a.owns = [&](const Store& client, const Bucket& bucket, const std::string& node) {
      return &client == &f.store && bucket == f.bucket && node == id.nodeId;
    };
    a.provision = [&]() -> kj::Promise<UsageOrigin> {
      co_return UsageOrigin{f.bucket, id.nodeId, UsageOrigin::IMPORTED, {{id, maximum}}};
    };
    Fence owner(f.store, f.dir, f.bucket, id.nodeId, a);
    owner.open(now, 1).wait(wait);
    check(encodeUsageRecord(id, maximum) == f.store.data.at(key(id)), "maximum counters truncated");
    UsageRowKey last{id.nodeId, id.tenantId, hour, UINT64_MAX};
    auto before = f.store.mutations;
    refuses([&] { owner.createOnce(key(last), encodeUsageRecord(last, maximum)).wait(wait); },
        "accepted maximum first revision");
    check(f.store.mutations == before && owner.held(id.nodeId), "revision gap reached bucket");
    // Model a retained maximum predecessor after earlier rows were pruned.
    auto previous = last;
    --previous.revision;
    f.store.data[key(previous)] = encodeUsageRecord(previous, maximum);
    auto gate = kj::newPromiseAndFulfiller<void>();
    f.store.gate = &gate.promise;
    auto put = owner.createOnce(key(last), encodeUsageRecord(last, maximum));
    check(!put.poll(wait) && f.journal().size() < 16384, "maximum identity did not fit");
    auto drain = owner.excludeBefore(id.nodeId, next);
    check(!drain.poll(wait), "drain omitted maximum key");
    refuses([&] { owner.excludeBefore(id.nodeId, next).wait(wait); }, "two overlapping drains");
    gate.fulfiller->fulfill();
    put.wait(wait);
    drain.wait(wait);
  }
  std::ofstream(f.dir / "usage-writer") << std::string(16385, 'x');
  try {
    Fence owner(f.store, f.dir, f.bucket, id.nodeId, [] { return true; });
    check(false, "accepted oversized writer snapshot");
  } catch (const kj::Exception& e) {
    check(std::string_view(e.getDescription().cStr()).find("invalid usage file") != std::string_view::npos,
        "oversized file read before rejection");
  }
}

void cancelledDrain(kj::WaitScope& wait) {
  Fixture f;
  auto owner = f.writer(f.fresh());
  owner.open(now, 1).wait(wait);
  auto gate = kj::newPromiseAndFulfiller<void>();
  f.store.gate = &gate.promise;
  auto call = dispatch(owner, false);
  check(!call.poll(wait), "expected blocked PUT");
  {
    auto drain = owner.excludeBefore("n", next);
    check(!drain.poll(wait), "drain skipped PUT");
  }
  auto retry = owner.excludeBefore("n", hour);
  check(!retry.poll(wait), "retry skipped PUT");
  gate.fulfiller->fulfill();
  call.wait(wait);
  retry.wait(wait);
  check(!owner.confirmsEmpty(proof), "cancelling a seal lowered the cutoff");
}

void scopedMutation(kj::WaitScope& wait) {
  for (auto name: {key(UsageRowKey{"other", "x", hour, 1}), seal, legacy}) {
    Fixture f;
    auto owner = f.writer(f.fresh());
    owner.open(now, 1).wait(wait);
    refuses([&] { owner.createOnce(name, "{}").wait(wait); }, "out-of-scope mutation reached store");
    check(f.store.mutations.empty(), "rejected mutation dispatched");
  }
}

// Instantiate the actual launcher path as well as the deterministic store.
[[maybe_unused]] kj::Promise<std::unique_ptr<UsageFence<ObjectStore>::Ledger>> openProduction(
    UsageFence<ObjectStore>& writer) {
  return writer.open(now, 1);
}

void lateListing(kj::WaitScope& wait) {
  for (bool proving: {false, true}) {
    Fixture f;
    auto a = f.authority();
    a.provision = [&]() -> kj::Promise<UsageOrigin> {
      UsageOrigin result{f.bucket, "n", UsageOrigin::IMPORTED, {{proof, UsageCounts{7}}}};
      co_return result;
    };
    auto owner = f.writer(a);
    auto usage = owner.open(now, 1).wait(wait);
    f.store.mutations.clear();
    UsageWriter writer(owner);
    auto gate = kj::newPromiseAndFulfiller<void>();
    f.store.listing = &gate.promise;
    auto old = proving ? writer.prove(proof, owner) : writer.replace(row, {8}, owner);
    check(!old.poll(wait) && !f.store.listing && f.store.mutations.empty(),
        "did not hold the completed retention scan before publication");
    usage->sweep(now + 7200000).wait(wait);
    check(f.store.data.contains(seal) && !f.store.data.contains(key(proof)),
        "retention marker missing before stale response");
    auto swept = f.store.mutations;
    gate.fulfiller->fulfill();
    bool accepted = false;
    try { accepted = old.wait(wait); }
    catch (const kj::Exception& error) {
      if (!isStorageFailure(error)) throw;
    }
    check(!accepted && f.store.mutations == swept, proving ?
        "stale retention listing dispatched proof" : "stale retention listing dispatched replacement");
    check(owner.held("n") && f.journal().ends_with("clean\n"), "stale local attempt poisoned live writer");
    UsageRowKey retained{"n", "x", next, 1};
    check(writer.replace(retained, {1}, owner).wait(wait), "retained hour blocked by stale local attempt");
  }
}

void proofWait(kj::WaitScope& wait) {
  Fixture f;
  auto a = f.authority();
  a.provision = [&]() -> kj::Promise<UsageOrigin> {
    co_return UsageOrigin{f.bucket, "n", UsageOrigin::IMPORTED, {}};
  };
  auto owner = f.writer(a);
  auto usage = owner.open(now, 1).wait(wait);
  auto& ledger = usage->ledger();
  for (size_t i = 1; i < DIRTY_LIMIT; ++i) ledger.charge("t" + std::to_string(i), hour, {1});
  check(ledger.admitsLoad(), "limit reached early");
  ledger.charge("x", hour, {1});
  check(!ledger.admitsLoad(), "dirty limit not reached");
  UsageId id{"n", hour, "x"};
  check(!ledger.flush(id).wait(wait) && ledger.isDirty(id) && ledger.dirtyCount() == DIRTY_LIMIT &&
      ledger.admitsLoad() && f.store.mutations.empty(), "unproven absence blocked another tenant");
}

void siblings(kj::WaitScope& wait) {
  Fixture f;
  auto a = f.authority();
  a.provision = [&]() -> kj::Promise<UsageOrigin> {
    UsageOrigin result{f.bucket, "n", UsageOrigin::IMPORTED, {{{"n", "y", hour}, {}}}};
    co_return result;
  };
  auto owner = f.writer(a);
  auto usage = owner.open(now, 1).wait(wait);
  auto& ledger = usage->ledger();
  ledger.charge("x", hour, {1});
  ledger.charge("y", hour, {3});
  check(!flushUsageBatch(ledger, 2).wait(wait) && ledger.dirtyCount() == 1 &&
      ledger.isDirty({"n", hour, "x"}) && f.store.mutations == std::vector{key(UsageRowKey{"n", "y", hour, 1})},
      "failed flush blocked proven sibling");
}

void loss(kj::WaitScope& wait) {
  Fixture f;
  auto owner = f.writer(f.fresh());
  owner.open(now, 1).wait(wait);
  auto gate = kj::newPromiseAndFulfiller<void>();
  f.store.gate = &gate.promise;
  auto call = dispatch(owner, false);
  check(!call.poll(wait), "missing blocked create");
  auto pass = owner.excludeBefore("n", next);
  check(!pass.poll(wait), "drain did not wait");
  f.owns = false;
  gate.fulfiller->fulfill();
  refuses([&] { call.wait(wait); }, "late reply accepted after ownership loss");
  refuses([&] { pass.wait(wait); }, "seal completed after ownership loss");
  check(!f.journal().ends_with("clean\n") && !owner.confirmsEmpty(proof), "lost authority cleared intent");
}

}  // namespace

int main() {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  launcher(wait);
  admission(wait);
  binding(wait);
  refusedCreate(wait);
  retiredHistory(wait);
  existingEvidence(wait);
  numericProof(wait);
  deletionProof(wait);
  predecessor(wait);
  definitiveReplies(wait);
  confirmation(wait);
  limits(wait);
  imported(wait);
  overwrite(wait);
  cancelled(wait);
  ambiguous(wait);
  sealing(wait);
  loss(wait);
  lateListing(wait);
  proofWait(wait);
  siblings(wait);
  contradictions(wait);
  cancelledDrain(wait);
  scopedMutation(wait);
}
