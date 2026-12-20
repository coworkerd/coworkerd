#include "hostname-claims.h"

#include <kj/debug.h>

#include <algorithm>
#include <iostream>
#include <set>
#include <stdexcept>
#include <utility>

namespace {
using namespace coworkerd;
using namespace coworkerd::state;
using Result = ClaimResult;

const std::string host = "app.example";
const std::string defaultHost = "system.example";

void check(bool ok, const char* why) {
  if (!ok) throw std::runtime_error(why);
}

template <typename F>
void storageError(F&& run) {
  try {
    run();
  } catch (const kj::Exception& error) {
    check(isStorageFailure(error), "lost store failure detail");
    return;
  }
  throw std::runtime_error("storage failure became absence or success");
}

[[noreturn]] void loseReply() {
  auto error = storageFailure(kj::Exception::Type::DISCONNECTED, kj::str("lost reply"));
  markWriteOutcomeUnknown(error);
  kj::throwFatalException(kj::mv(error));
}

std::string describe(const Claim& c) {
  return c.tenantId + "/" + c.number + "/" + std::to_string(c.sequence);
}

void codec() {
  Claim claim{host, "tenant", "a\"b", MAX_COUNTER};
  auto name = std::get<HostnameKey>(*parseKey(key(HostnameKey{host, claim.sequence})));
  auto bytes = encodeClaim(claim);
  check(bytes == R"({"format":2,"tenantId":"tenant","number":"a\"b"})", "claim spelling");
  auto parsed = decodeClaim(name, bytes);
  check(parsed && parsed->hostname == host && describe(*parsed) == describe(claim), "claim round trip");
  check(!decodeClaim({host, {}}, bytes) && !decodeClaim({host, 0}, bytes) &&
      !decodeClaim({"BAD", 1}, bytes), "invalid claim key");
  check(decodeClaim(name, R"({"future":{},"number":"x","format":2,"tenantId":"a"})").has_value(),
      "unknown optional field");
  for (auto bad: {"{", "[]", R"({"tenantId":"a","number":"x"})",
      R"({"format":1,"tenantId":"a","number":"x"})", R"({"format":"1","tenantId":"a","number":"x"})",
      R"({"format":2,"tenantId":"-a","number":"x"})", R"({"format":2,"number":"x"})",
      R"({"format":2,"tenantId":"a"})", R"({"format":2,"tenantId":"a","number":1})",
      R"({"format":2,"tenantId":"a","number":""})", R"({"format":2,"tenantId":"a","number":"x\u0000y"})",
      R"({"format":2,"tenantId":"a","number":"x","number":"y"})",
      R"({"format":2,"format":1,"tenantId":"a","number":"x"})"}) {
    check(!decodeClaim(name, bad), "accepted malformed claim");
  }
  claim.sequence = 0;
  try {
    encodeClaim(claim);
  } catch (const kj::Exception&) {
    return;
  }
  throw std::runtime_error("encoded zero sequence");
}

Manifest active(std::string id) {
  Manifest m{};
  m.tenantId = id;
  m.status = "active";
  m.revision = 1;
  return m;
}

struct Bucket {
  std::map<std::string, Manifest> tenants{{"a", active("a")}, {"b", active("b")}};
  std::map<uint64_t, Claim> claims;
  std::optional<uint64_t> hint;
  std::vector<uint64_t> hintWrites;
  std::map<std::pair<std::string, std::string>, uint64_t> staged;
  std::vector<std::string> announced;
  std::map<std::string, std::string> labels;

  bool published(const Claim& c) const {
    return std::find(announced.begin(), announced.end(), describe(c)) != announced.end();
  }

  void stage(const Claim& c) {
    auto& m = tenants.at(c.tenantId);
    m.hostnames.at(c.hostname) = {c.number, c.sequence};
    ++m.revision;
    check(staged.emplace(std::pair{c.tenantId, c.number}, c.sequence).second,
        "reintroduced a removed number");
  }

  bool insert(const Claim& c) {
    auto it = staged.find({c.tenantId, c.number});
    check(it != staged.end() && it->second == c.sequence, "published before committing the pair");
    return claims.emplace(c.sequence, c).second;
  }
};

// Stop at dispatch. Another client (or an unanswered request) can run
// before the operation takes effect. The resolver's store has no gate.
struct Gate {
  kj::Own<kj::PromiseFulfiller<void>> pending;
  std::string operation;
  kj::Promise<void> pause(std::string op) {
    auto pair = kj::newPromiseAndFulfiller<void>();
    operation = kj::mv(op);
    pending = kj::mv(pair.fulfiller);
    return kj::mv(pair.promise);
  }
};

enum class Loss { NONE, MANIFEST, BEFORE_CREATE, AFTER_CREATE, AFTER_HINT, AFTER_ANNOUNCE };

struct Store final: ClaimStore, ClaimDirectory {
  Bucket& b;
  std::string writer;
  Gate* gate;
  Loss loss = Loss::NONE;
  std::optional<Claim> late;
  std::string fail, observed;
  unsigned draws = 0, removes = 0, replacements = 0;
  bool conflict = false;
  bool exhausted = false;
  void sequenceExhausted() override { exhausted = true; }
  std::optional<std::string> replay;
  std::string proposed;
  std::optional<std::string> storedBytes;
  std::vector<std::string> starts;
  std::vector<uint64_t> reads;
  std::vector<size_t> positions;
  std::vector<ObjectListingPage> pages;

  explicit Store(Bucket& b, std::string writer = "w", Gate* gate = nullptr)
      : b(b), writer(writer), gate(gate) {}

  kj::Promise<void> step(std::string op) {
    if (gate) co_await gate->pause(op);
    if (fail == op) failStorage("interrupted " + op);
    observed += " " + op;
  }

  bool lose(Loss at) {
    if (loss != at) return false;
    loss = Loss::NONE;
    return true;
  }

  std::string randomNumber() override {
    ++draws;
    return replay.value_or(writer + std::to_string(draws));
  }
  bool isDefaultHostname(std::string_view h) const override { return h == defaultHost; }

  kj::Promise<std::optional<uint64_t>> hint(std::string h) override {
    check(h == host, "unexpected hint");
    co_await step("hint");
    observed += std::to_string(b.hint.value_or(0));
    co_return b.hint;
  }

  kj::Promise<ObjectListingPage> listPage(std::string prefix, std::string after, std::string token) override {
    check(prefix == hostnamePrefix(host), "listed outside hostname");
    co_await step("page");
    starts.push_back(after);
    if (!pages.empty()) {
      auto index = starts.size() - 1;
      check(index < pages.size(), "requested another page after a repeated cursor");
      check(index == 0 ? token.empty() : token == pages[index - 1].nextToken, "wrong continuation");
      co_return pages[index];
    }
    ObjectListingPage page;
    for (auto& [n, c]: b.claims) {
      auto k = key(HostnameKey{host, n});
      if (k > after) {
        page.objects.push_back({k});
        observed += "/" + std::to_string(n);
      }
    }
    co_return page;
  }

  kj::Promise<std::optional<Claim>> readClaim(std::string h, uint64_t n) override {
    check(h == host && n, "unexpected slot");
    co_await step("slot");
    reads.push_back(n);
    observed += std::to_string(n) + "=";
    auto it = b.claims.find(n);
    if (it == b.claims.end()) co_return std::nullopt;
    if (storedBytes) {
      auto record = decodeClaim(HostnameKey{h, n}, *storedBytes);
      requireStorage(record.has_value(), "invalid stored claim");
      co_return record;
    }
    observed += describe(it->second);
    co_return it->second;
  }

  kj::Promise<std::optional<Claim>> largest(std::string h) override {
    return largestClaim(*this, kj::mv(h));
  }

  kj::Promise<std::optional<Manifest>> current(std::string tenant) override {
    co_await step("current");
    observed += tenant;
    auto it = b.tenants.find(tenant);
    if (it == b.tenants.end()) co_return std::nullopt;
    auto& m = it->second;
    observed += std::to_string(m.revision);
    if (m.hostnames.contains(host)) {
      auto& pair = m.hostnames.at(host);
      observed += "/" + pair.number + "/" + std::to_string(pair.sequence);
    }
    co_return m;
  }

  void proposal(const Claim& c) {
    proposed = c.number;
    b.labels.emplace(proposed, writer + std::to_string(draws));
  }

  kj::Promise<bool> listPair(Claim c) override {
    proposal(c);
    co_await step("list");
    auto it = b.tenants.find(c.tenantId);
    if (it == b.tenants.end() || it->second.status != "active" ||
        !it->second.hostnames.try_emplace(c.hostname).second) co_return false;
    b.stage(c);
    observed += describe(c);
    if (lose(Loss::MANIFEST)) loseReply();
    co_return true;
  }

  bool matches(const Claim& c) {
    auto& m = b.tenants.at(c.tenantId);
    if (std::exchange(conflict, false)) {
      ++m.revision;
      return false;
    }
    auto it = m.hostnames.find(c.hostname);
    return it != m.hostnames.end() && it->second.number == c.number && it->second.sequence == c.sequence;
  }

  kj::Promise<bool> replacePair(Claim expected, Claim replacement) override {
    proposal(replacement);
    co_await step("replace");
    ++replacements;
    if (!matches(expected)) co_return false;
    check(expected.tenantId == replacement.tenantId && expected.hostname == replacement.hostname &&
        expected.number != replacement.number && expected.sequence < replacement.sequence,
        "invalid conditional replacement");
    b.stage(replacement);
    observed += describe(replacement);
    co_return true;
  }

  kj::Promise<bool> removePair(Claim c) override {
    co_await step("remove");
    ++removes;
    if (!matches(c)) co_return false;
    auto& m = b.tenants.at(c.tenantId);
    m.hostnames.erase(c.hostname);
    ++m.revision;
    observed += describe(c);
    co_return true;
  }

  kj::Promise<bool> createOnce(Claim c) override {
    co_await step("create");
    if (lose(Loss::BEFORE_CREATE)) {
      late = c;
      loseReply();
    }
    bool created = b.insert(c);
    observed += created ? "+" : "-";
    if (lose(Loss::AFTER_CREATE)) loseReply();
    co_return created;
  }

  kj::Promise<void> publishHints(Claim c) override {
    check(b.claims.contains(c.sequence) && describe(b.claims.at(c.sequence)) == describe(c), "wrong hint");
    co_await step("write");
    b.hint = c.sequence;
    b.hintWrites.push_back(c.sequence);
    if (lose(Loss::AFTER_HINT)) loseReply();
    co_await step("announce");
    // One change writer serves this bucket. A lost reply is retried by
    // the adapter within this publication, before returning to the caller.
    const auto position = b.announced.size() + 1;
    for (;;) {
      positions.push_back(position);
      if (position == b.announced.size() + 1) b.announced.push_back(describe(c));
      check(b.announced.at(position - 1) == describe(c), "changed an outstanding announcement");
      if (!lose(Loss::AFTER_ANNOUNCE)) break;
      co_await step("announce");
    }
  }
};

// Read the raw history independently of the production checks. A stale
// hint and every claim below the last one are irrelevant to this oracle.
void verify(Bucket& b, kj::WaitScope& wait) {
  Store reader(b);
  auto owner = resolveHostname(reader, host).wait(wait);
  if (!b.claims.empty()) {
    auto& claim = b.claims.rbegin()->second;
    auto it = b.tenants.find(claim.tenantId);
    if (it != b.tenants.end() && it->second.status == "active") {
      auto& pairs = it->second.hostnames;
      if (pairs.contains(host) && pairs.at(host) == HostnamePair{claim.number, claim.sequence}) {
        check(owner && describe(*owner) == describe(claim), "resolver lost current owner");
        return;
      }
    }
  }
  check(!owner, "resolver granted an unowned hostname");
}

void storedClaims(kj::WaitScope& wait) {
  for (auto [number, json]: {std::pair{"😀", "😀"}, {"😀", R"(\uD83D\uDE00)"},
           {R"(\uD83D\uDE00)", R"(\\uD83D\\uDE00)"}, {"01A", R"(\u00301\u0041)"}}) {
    Bucket b;
    Store store(b);
    auto& m = b.tenants.at("a");
    m.writer = std::string(16, 'a');
    m.deletion = "null";
    m.hostnames[host] = {number, 1};
    m = decodeManifest(encodeManifest(m, {}), "a", 1);
    b.claims.emplace(1, Claim{host, "a", number, 1});
    store.storedBytes = std::string(R"({"format":2,"tenantId":"a","number":")") + json + "\"}";
    auto owner = resolveHostname(store, host).wait(wait);
    check(owner && owner->number == number, "claim and manifest decoded different bytes");
    check(repairHostname(store, "a", host).wait(wait) == Result::CLAIMED &&
        m.revision == 1 && !store.draws && !store.replacements && b.announced.size() == 1,
        "changed a matching escaped claim");
    check(addHostname(store, "b", host).wait(wait) == Result::TAKEN, "escaped claim lost ownership");
  }
  for (auto [number, other]: {std::pair{"01", "1"}, {"A", "a"}}) {
    auto m = active("a");
    m.hostnames[host] = {number, 1};
    check(!ownsHostname(Claim{host, "a", other, 1}, m), "normalized a claim number");
  }
  for (auto format: {"2", "2.0", "2e0", "20e-1", "0.02E+02"}) {
    auto bytes = std::string(R"({"extra":[1],"n":7,"f\u006frmat":)") + format +
        R"(,"tenantId":"a","number":"x"})";
    check(decodeClaim({host, 1}, bytes).has_value(), "rejected exact version one");
  }
  for (auto format: {"2.0000000000000001", "1.99999999999999999", "2.01e0", "2e1"}) {
    Bucket b;
    b.claims.emplace(1, Claim{host, "b", "released", 1});
    Store store(b);
    store.storedBytes = std::string(R"({"format":)") + format + R"(,"tenantId":"b","number":"released"})";
    storageError([&] { addHostname(store, "a", host).wait(wait); });
    check(!store.draws && b.staged.empty() && b.claims.size() == 1, "advanced past unknown format");
  }
}

void retryAdd(kj::WaitScope& wait) {
  Bucket b;
  Store first(b, "x"), winner(b, "y"), retry(b, "z");
  first.loss = Loss::BEFORE_CREATE;
  check(addHostname(first, "a", host).wait(wait) == Result::PENDING, "no outstanding create");
  check(addHostname(winner, "b", host).wait(wait) == Result::CLAIMED, "competing add");
  retry.conflict = true;
  check(addHostname(retry, "a", host).wait(wait) == Result::TAKEN &&
      b.tenants.at("a").hostnames.empty() && retry.removes == 2, "retry left a losing pair");
  releaseHostname(winner, b.claims.at(1)).wait(wait);
  check(repairHostname(retry, "a", host).wait(wait) == Result::RELEASED &&
      !b.insert(*first.late) && b.claims.size() == 1, "repair revived a refused add");
  verify(b, wait);

  Bucket interrupted;
  Store publisher(interrupted, "a"), restarted(interrupted, "new");
  publisher.loss = Loss::AFTER_HINT;
  storageError([&] { addHostname(publisher, "a", host).wait(wait); });
  auto& m = interrupted.tenants.at("a");
  auto& claim = interrupted.claims.at(1);
  check(interrupted.hint == 1 && interrupted.announced.empty(), "did not stop between hint and change");
  check(addHostname(restarted, "a", host).wait(wait) == Result::CLAIMED &&
      interrupted.published(claim) && m.revision == 2 && !restarted.draws &&
      interrupted.claims.size() == 1, "repeated add did not finish publication");
}

void withdrawnNumber(kj::WaitScope& wait) {
  for (bool withdrawFirst: {false, true}) {
    Bucket b;
    Store original(b), other(b, "b");
    original.loss = Loss::BEFORE_CREATE;
    check(addHostname(original, "a", host).wait(wait) == Result::PENDING, "missing delayed create");
    auto attempt = *original.late;
    if (withdrawFirst) releaseHostname(original, attempt).wait(wait);
    check(addHostname(other, "b", host).wait(wait) == Result::CLAIMED, "intervening owner");
    if (!withdrawFirst) {
      check(addHostname(original, "a", host).wait(wait) == Result::TAKEN, "did not lose original slot");
    }
    check(b.tenants.at("a").hostnames.empty(), "withdrawal did not remove the attempt");
    releaseHostname(other, b.claims.at(1)).wait(wait);
    Store restarted(b);
    // A reset either repeats the provider's first draw or returns
    // exactly the withdrawn number. The old create is still in flight.
    if (withdrawFirst) restarted.replay = attempt.number;
    check(addHostname(restarted, "a", host).wait(wait) == Result::CLAIMED &&
        b.claims.at(2).number != attempt.number && !b.insert(attempt),
        "restart reused a withdrawn number");
    verify(b, wait);
  }
}


void lookup(kj::WaitScope& wait) {
  Bucket b;
  auto& a = b.tenants.at("a");
  a.hostnames[host] = {"old", 1};
  b.claims.emplace(1, Claim{host, "a", "old", 1});
  b.claims.emplace(5, Claim{host, "b", "new", 5});
  verify(b, wait);
  auto& m = b.tenants.at("b");
  m.hostnames[host] = {"other", 5};
  verify(b, wait);
  m.hostnames[host] = {"new", 4};
  verify(b, wait);
  m.hostnames[host] = {"new", 5};
  verify(b, wait);
  Store mismatch(b);
  m.tenantId = "a";
  check(!resolveHostname(mismatch, host).wait(wait), "wrong manifest tenant");
  m.tenantId = "b";
  auto current = key(HostnameKey{host, {}});
  auto first = key(HostnameKey{host, 1});
  auto last = key(HostnameKey{host, 5});
  for (uint64_t n: {0, 1, 5, 9}) {
    b.hint = n ? std::optional(n) : std::nullopt;
    Store reader(b);
    reader.pages.resize(3);
    if (n == 0 || n == 9) reader.pages[0].objects.push_back({first});
    reader.pages[0].nextToken = "1";
    reader.pages[1].nextToken = "2";
    if (n != 5) reader.pages[2].objects.push_back({last});
    for (auto& k: {current, current + "x", key(HostnameKey{"else.example", 8})})
      reader.pages[2].objects.push_back({k});
    auto owner = resolveHostname(reader, host).wait(wait);
    check(owner && owner->number == "new" && reader.observed.ends_with("currentb1/new/5"),
        "did not follow latest claim to one tenant");
    check(reader.starts == std::vector<std::string>{n == 1 ? first : n == 5 ? last : "", "", ""},
        "wrong listing start or incomplete pagination");
    std::vector<uint64_t> expected;
    if (n) expected.push_back(n);
    if (n != 5) expected.push_back(5);
    check(reader.reads == expected, "probed successive slots or reread hint");
  }
  for (auto op: {"hint", "slot", "page", "current"}) {
    Store reader(b);
    reader.fail = op;
    storageError([&] { resolveHostname(reader, host).wait(wait); });
  }
  Store reader(b);
  reader.pages.resize(1);
  reader.pages[0].objects.push_back({key(HostnameKey{host, 7})});
  storageError([&] { resolveHostname(reader, host).wait(wait); });
  m.status = "deleting";
  verify(b, wait);
  b.tenants.erase("b");
  verify(b, wait);
}

void repeatedCursor(kj::WaitScope& wait) {
  Bucket b;
  b.claims.emplace(1, Claim{host, "b", "winner", 1});
  b.tenants.at("b").hostnames[host] = {"winner", 1};
  Store reader(b);
  reader.pages.resize(3);
  reader.pages[0].nextToken = "A";
  reader.pages[1].nextToken = "B";
  reader.pages[2].nextToken = "A";
  reader.pages[2].objects.push_back({key(HostnameKey{host, 1})});
  storageError([&] { addHostname(reader, "a", host).wait(wait); });
  check(reader.starts.size() == 3 && reader.reads.empty() && reader.draws == 0 &&
      b.tenants.at("a").revision == 1 && b.staged.empty() && !b.hint && b.announced.empty(),
      "accepted partial results from a cyclic listing");

  reader.starts.clear();
  reader.pages[2].nextToken.clear();
  auto owner = resolveHostname(reader, host).wait(wait);
  check(owner && owner->number == "winner" && reader.starts.size() == 3,
      "a new scan did not process the final page");
}

void lifecycle(kj::WaitScope& wait) {
  Bucket b;
  Store store(b);
  check(addHostname(store, "a", defaultHost).wait(wait) == Result::TAKEN &&
      repairHostname(store, "a", defaultHost).wait(wait) == Result::TAKEN &&
      !resolveHostname(store, defaultHost).wait(wait) && store.observed.empty(), "claimed default host");
  check(addHostname(store, "a", host).wait(wait) == Result::CLAIMED, "add");
  Claim old = b.claims.at(1);
  check(b.hint == 1 && b.published(old), "missing post-claim hint or change");
  check(addHostname(store, "a", host).wait(wait) == Result::CLAIMED &&
      addHostname(store, "b", host).wait(wait) == Result::TAKEN &&
      b.tenants.at("a").revision == 2 && b.tenants.at("b").revision == 1 && store.draws == 1,
      "changed an existing binding");
  verify(b, wait);
  store.conflict = true;
  check(releaseHostname(store, old).wait(wait) == Result::RELEASED &&
      b.claims.size() == 1 && b.tenants.at("a").hostnames.empty() && store.removes == 2,
      "release must retry omission and retain history");
  verify(b, wait);
  check(addHostname(store, "a", host).wait(wait) == Result::CLAIMED &&
      b.claims.at(2).number != old.number, "reacquired with the old number");
  releaseHostname(store, old).wait(wait);
  check(b.tenants.at("a").hostnames.at(host).number == b.claims.at(2).number, "stale release");
  verify(b, wait);
  b.claims.emplace(MAX_COUNTER, Claim{host, "b", "released", MAX_COUNTER});
  try {
    addHostname(store, "b", host).wait(wait);
  } catch (const kj::Exception&) {
    check(store.exhausted && b.tenants.at("b").hostnames.empty(), "missing exhaustion or wrapped sequence");
    return;
  }
  throw std::runtime_error("wrapped sequence");
}

void interruptions(kj::WaitScope& wait) {
  for (auto loss: {Loss::MANIFEST, Loss::BEFORE_CREATE, Loss::AFTER_CREATE, Loss::AFTER_HINT}) {
    Bucket b;
    Store writer(b);
    writer.loss = loss;
    auto add = [&] { return addHostname(writer, "a", host).wait(wait); };
    if (loss == Loss::MANIFEST || loss == Loss::AFTER_HINT) {
      storageError(add);
    } else {
      check(add() == (loss == Loss::AFTER_CREATE ? Result::CLAIMED : Result::PENDING), "ambiguous create");
      check(writer.reads == std::vector<uint64_t>(loss == Loss::AFTER_CREATE ? 2 : 1, 1),
          "did not read original slot after loss");
    }
    verify(b, wait);
    bool published = loss == Loss::AFTER_CREATE;
    check(b.announced.empty() != published, "wrong change after interruption");
    Store restarted(b, "restart");
    check(repairHostname(restarted, "a", host).wait(wait) == Result::CLAIMED, "restart");
    if (writer.late) check(!b.insert(*writer.late), "late create replaced the winner");
    check(b.hint == 1 && b.claims.size() == 1 && b.claims.at(1).number == writer.proposed &&
        b.published(b.claims.at(1)) && restarted.draws == 0 &&
        b.tenants.at("a").revision == 2, "retry changed the original pair or lost announcement");
    verify(b, wait);
  }
  for (auto op: {"list", "create", "write", "announce", "slot"}) {
    Bucket b;
    Store writer(b);
    writer.fail = op;
    if (writer.fail == "slot") writer.loss = Loss::AFTER_CREATE;
    storageError([&] { addHostname(writer, "a", host).wait(wait); });
    check(b.announced.empty(), "published through failure");
    verify(b, wait);
    Store retry(b, "retry");
    auto result = writer.fail == "list" ? addHostname(retry, "a", host) : repairHostname(retry, "a", host);
    check(result.wait(wait) == Result::CLAIMED && b.announced.size() == 1, "interrupted publication");
    verify(b, wait);
  }
}

// Every store call is split at the gate, including reads within largest().
// The two clients share only the bucket. A request whose reply was lost
// before the create reached the store has its own delivery event.
struct Actor {
  Gate gate;
  Store store;
  kj::Promise<Result> job;
  std::optional<Result> result;

  Actor(Bucket& b, std::string writer, std::string tenant, Loss loss = Loss::NONE, bool reacquire = false)
      : store(b, writer, &gate), job(run(tenant, loss, reacquire)) {}

  Actor(Bucket& b, const Claim& pending)
      : store(b, "resumed", &gate), job(repairHostname(store, pending.tenantId, pending.hostname)) {}

  kj::Promise<Result> run(std::string id, Loss loss, bool reacquire) {
    if (reacquire) co_await releaseHostname(store, Claim{host, id, "initial", 1});
    store.loss = loss;
    Result answer;
    try {
      answer = co_await addHostname(store, id, host);
    } catch (const kj::Exception& error) {
      if (!isWriteOutcomeUnknown(error)) throw;
      answer = Result::PENDING;
    }
    if (answer == Result::PENDING) answer = co_await repairHostname(store, id, host);
    co_return answer;
  }

  void settle(kj::WaitScope& wait) {
    if (job.poll(wait)) {
      result = job.wait(wait);
      gate.operation = "done" + std::to_string(static_cast<int>(*result));
    } else {
      check(gate.pending.get() != nullptr, "stalled outside the store");
    }
  }

  void advance(kj::WaitScope& wait) {
    check(!result && gate.pending.get() != nullptr, "unexpected delivery");
    auto next = kj::mv(gate.pending);
    next->fulfill();
    settle(wait);
    verify(store.b, wait);
  }

  void until(kj::WaitScope& wait, const std::string& op) {
    while (gate.operation != op) advance(wait);
  }

  Result finish(kj::WaitScope& wait) {
    while (!result) advance(wait);
    return *result;
  }

  std::string state() const {
    return store.observed + ":" + gate.operation + ":" + std::to_string(store.draws) +
        (store.late ? ":" + describe(*store.late) : "");
  }
};

void publications(kj::WaitScope& wait) {
  Bucket b;
  Store owner(b), repeat(b);
  check(addHostname(owner, "a", host).wait(wait) == Result::CLAIMED &&
      owner.positions == std::vector<size_t>{1} && b.hint == 1, "initial publication");
  const auto first = b.claims.at(1);
  const auto manifest = b.tenants.at("a");
  repeat.loss = Loss::AFTER_ANNOUNCE;
  check(addHostname(repeat, "a", host).wait(wait) == Result::CLAIMED && !repeat.draws &&
      b.tenants.at("a") == manifest && b.claims.size() == 1 && b.hint == 1 &&
      repeat.observed.ends_with(" write announce announce"), "did not repeat both publications");
  check(repeat.positions == std::vector<size_t>{2, 2} &&
      b.announced == std::vector<std::string>{describe(first), describe(first)},
      "wrong new or retried publication position");

  // Delay a verified repeat until a new tenant has published. The stale
  // write can overwrite the hint but must not change who resolves.
  Actor late(b, "late", "a");
  late.settle(wait);
  late.until(wait, "write");
  Store other(b);
  releaseHostname(owner, first).wait(wait);
  verify(b, wait);
  check(addHostname(other, "b", host).wait(wait) == Result::CLAIMED && b.hint == 2 &&
      other.positions == std::vector<size_t>{3}, "missing reassignment");
  verify(b, wait);
  check(late.finish(wait) == Result::CLAIMED && b.hint == 1 &&
      late.store.positions == std::vector<size_t>{4} && b.announced.back() == describe(first),
      "did not deliver the late publication");
  verify(b, wait);
  check(addHostname(repeat, "a", host).wait(wait) == Result::TAKEN && b.announced.size() == 4,
      "stale hint revived the old owner");
}

void deliver(Store& store, kj::WaitScope& wait) {
  store.b.insert(store.late.value());
  store.late.reset();
  verify(store.b, wait);
}

void seed(Bucket& b) {
  b.tenants.at("a").hostnames[host] = {"initial", 1};
  b.claims.emplace(1, Claim{host, "a", "initial", 1});
  b.hint = 1;
}

// Replay from the root to branch a suspended coroutine. Merge prefixes
// only when both clients saw the same sequence of replies, have the same
// next operations and all shared state agrees. Thus every enabled event
// at every distinct state runs, including delivery after both jobs finish.
std::string snapshot(const Bucket& b) {
  std::string s = std::to_string(b.hint.value_or(0));
  for (auto& [id, m]: b.tenants) {
    s += " " + id + std::to_string(m.revision);
    if (m.hostnames.contains(host)) {
      auto& p = m.hostnames.at(host);
      s += "/" + p.number + "/" + std::to_string(p.sequence);
    }
  }
  for (auto& [n, c]: b.claims) s += " c" + describe(c);
  for (auto& [id, n]: b.staged)
    s += " s" + id.first + "/" + id.second + "/" + std::to_string(n);
  for (auto n: b.hintWrites) s += " h" + std::to_string(n);
  for (auto& v: b.announced) s += " a" + v;
  return s;
}

size_t explore(kj::WaitScope& wait, bool sameTenant, bool reacquire, Loss loss) {
  std::set<std::string> visited;
  std::vector<std::string> work{""};
  unsigned completed = 0;
  while (!work.empty()) {
    auto path = kj::mv(work.back());
    work.pop_back();
    Bucket b;
    if (reacquire) seed(b);
    Actor left(b, "x", "a", loss, reacquire);
    Actor right(b, "y", sameTenant ? "a" : "b");
    left.settle(wait);
    right.settle(wait);
    for (auto event: path) {
      if (event == 'x') left.advance(wait);
      if (event == 'y') right.advance(wait);
      if (event == 'd') deliver(left.store, wait);
    }
    // Replaying a prefix draws fresh random bytes. Rename those values
    // only in the visited key, using the writer and draw index. All store
    // operations and the independent resolver compare the actual bytes.
    auto state = snapshot(b) + "|" + left.state() + "|" + right.state();
    for (auto& [number, label]: b.labels) {
      size_t pos = 0;
      while ((pos = state.find(number, pos)) != state.npos) {
        state.replace(pos, number.size(), label);
        pos += label.size();
      }
    }
    if (!visited.insert(kj::mv(state)).second) continue;
    if (!left.result) work.push_back(path + "x");
    if (!right.result) work.push_back(path + "y");
    if (left.store.late) work.push_back(path + "d");
    if (!left.result || !right.result || left.store.late) continue;
    ++completed;
    auto& last = b.claims.rbegin()->second;
    auto& bindings = b.tenants.at(last.tenantId).hostnames;
    check(b.claims.size() == (reacquire ? 2 : 1) && bindings.contains(host) &&
        bindings.at(host) == HostnamePair{last.number, last.sequence}, "missing winner");
    check(b.tenants.at("a").hostnames.size() + b.tenants.at("b").hostnames.size() == 1,
        "unresolved losing pair");
    // An earlier verified add may deliver its hint last. Require both
    // winner writes and let the resolver above check the resulting hint.
    check(std::find(b.hintWrites.begin(), b.hintWrites.end(), last.sequence) != b.hintWrites.end() &&
        b.hint == b.hintWrites.back() && b.published(last), "missing winner announcement");
    if (!sameTenant) {
      check((left.result == Result::CLAIMED) == (last.tenantId == "a") &&
          (right.result == Result::CLAIMED) == (last.tenantId == "b"), "wrong verdict for competing tenants");
    }
  }
  check(completed != 0, "empty schedule set");
  return visited.size();
}

void delayCreates(Store& a, Store& peer, const std::string& second, kj::WaitScope& wait) {
  auto& b = a.b;
  seed(b);
  auto initial = b.claims.at(1);
  releaseHostname(a, initial).wait(wait);
  check(b.claims.contains(1) && describe(b.claims.at(1)) == describe(initial),
      "release lost the first claim");
  a.loss = peer.loss = Loss::BEFORE_CREATE;
  check(addHostname(a, "a", host).wait(wait) == Result::PENDING, "first create not delayed");
  auto first = a.late.value();
  if (second == "a") releaseHostname(a, first).wait(wait);
  check(addHostname(peer, second, host).wait(wait) == Result::PENDING, "second create not delayed");
  auto next = peer.late.value();
  check(first.sequence == 2 && next.sequence == 2 && first.number != next.number,
      "did not compete with fresh pairs in the same slot");
  verify(b, wait);
}

void releaseDuringRetry(kj::WaitScope& wait) {
  Bucket b;
  Store a(b, "a"), peer(b, "peer");
  delayCreates(a, peer, "b", wait);
  auto first = a.late.value();
  auto winner = peer.late.value();
  Actor retry(b, first);
  retry.settle(wait);
  retry.until(wait, "create");
  check(retry.store.reads == std::vector<uint64_t>{2} && !b.claims.contains(2),
      "retry did not read the empty slot");
  deliver(peer, wait);
  releaseHostname(a, first).wait(wait);
  check(b.tenants.at("a").hostnames.empty(), "release did not withdraw the first pair");
  verify(b, wait);
  check(retry.finish(wait) == Result::TAKEN, "racing retry did not lose");
  auto& pairs = b.tenants.at("b").hostnames;
  check(pairs.contains(host) && pairs.at(host) == HostnamePair{winner.number, winner.sequence} &&
      b.tenants.at("a").hostnames.empty(), "retry disturbed the winning pair");
  deliver(a, wait);
  check(b.claims.size() == 2 && describe(b.claims.at(2)) == describe(winner),
      "retry or late delivery overwrote the winning claim");
}

// Both conditional creates can outlive their callers. Start after both
// read-backs missed. Deliver either request independently of each retry
// and a release of the first pair. For one tenant the second add needs
// a withdrawal first, so the scheduled release is itself a stale retry.
void outstandingCreates(kj::WaitScope& wait) {
  unsigned orders = 0;
  for (std::string second: {"a", "b"}) {
    std::string order = "ABRXY";
    do {
      Bucket b;
      Store a(b, "a"), peer(b, "peer"), retry(b, "retry");
      delayCreates(a, peer, second, wait);
      auto first = a.late.value();
      bool refused = false;
      for (char event: order) {
        auto history = b.claims;
        auto before = b.tenants.at("a");
        switch (event) {
          case 'A': deliver(a, wait); break;
          case 'B': deliver(peer, wait); break;
          case 'R':
            releaseHostname(retry, first).wait(wait);
            if (before.hostnames.contains(host) &&
                before.hostnames.at(host) == HostnamePair{first.number, first.sequence})
              check(!b.tenants.at("a").hostnames.contains(host), "release kept its own pair");
            else
              check(b.tenants.at("a") == before, "stale release changed a newer pair");
            break;
          case 'X':
          case 'Y': {
            // Decide from the pre-retry facts. A later release can hide
            // both a skipped create and a failure to remove a losing pair.
            auto id = event == 'X' ? "a" : second;
            auto other = id == "a" ? "b" : "a";
            auto pending = b.tenants.at(id).hostnames;
            auto untouched = b.tenants.at(other);
            auto& head = history.rbegin()->second;
            bool taken = head.tenantId == other && untouched.hostnames.contains(host) &&
                untouched.hostnames.at(host) == HostnamePair{head.number, head.sequence};
            auto result = repairHostname(retry, id, host).wait(wait);
            auto& pairs = b.tenants.at(id).hostnames;
            check(b.tenants.at(other) == untouched, "retry edited the other tenant");
            if (!pending.contains(host)) {
              check(result == Result::RELEASED && pairs.empty() && b.claims.size() == history.size(),
                  "retry recreated a withdrawn pair");
            } else if (taken) {
              check(result == Result::TAKEN && pairs.empty() && b.claims.size() == history.size(),
                  "retry did not remove only the losing pair");
              if (event == 'Y') refused = true;
            } else {
              auto expected = pending.at(host);
              if (auto slot = history.find(expected.sequence); slot != history.end() &&
                  (slot->second.tenantId != id || slot->second.number != expected.number)) {
                // The old slot was taken and released. Only a fresh
                // pair immediately after the immutable head can win.
                check(retry.proposed != expected.number, "retry reused a losing number");
                expected = {retry.proposed, head.sequence + 1};
              }
              auto& winner = b.claims.rbegin()->second;
              check(result == Result::CLAIMED && pairs.contains(host) && pairs.at(host) == expected &&
                  winner.tenantId == id && HostnamePair{winner.number, winner.sequence} == expected &&
                  b.published(winner), "retry did not publish the expected pair");
            }
            break;
          }
        }
        for (auto& [n, c]: history)
          check(b.claims.contains(n) && describe(b.claims.at(n)) == describe(c), "lost a historical claim");
        verify(b, wait);
      }
      auto& last = b.claims.rbegin()->second;
      auto& winner = b.tenants.at(second).hostnames;
      if (refused) {
        check(b.tenants.at("a").hostnames.empty() && winner.empty(), "revived a rejected attempt");
      } else {
        check(last.tenantId == second && winner.contains(host) &&
            winner.at(host) == HostnamePair{last.number, last.sequence} && b.published(last) &&
            b.tenants.at("a").hostnames.size() + b.tenants.at("b").hostnames.size() == 1,
            "retry did not converge on a single published pair");
      }
      ++orders;
    } while (std::next_permutation(order.begin(), order.end()));
  }
  check(orders == 240, "incomplete late create orders");
  std::cout << orders << " orders with two outstanding creates\n";
}

void schedules(kj::WaitScope& wait) {
  size_t count = 0;
  for (bool sameTenant: {false, true}) {
    for (bool reacquire: {false, true}) {
      for (auto loss: {Loss::NONE, Loss::MANIFEST, Loss::BEFORE_CREATE, Loss::AFTER_CREATE, Loss::AFTER_HINT}) {
        count += explore(wait, sameTenant, reacquire, loss);
      }
    }
  }
  std::cout << "Explored " << count << " distinct store and client states\n";
}

void restart(kj::WaitScope& wait) {
  // Fix both numbers across the histories. The saved slot is the only
  // difference visible to the restarted helper.
  const Claim winnerAtOne{host, "b", "B", 1};
  for (bool conflict: {false, true}) {
    std::optional<std::map<std::string, Manifest>> reference;
    for (bool occupied: {false, true}) {
      Bucket b;
      Store staging(b);
      const Claim x{host, "a", "X", occupied ? 1u : 2u};
      auto winAndRelease = [&] {
        check(staging.listPair(winnerAtOne).wait(wait) && staging.createOnce(winnerAtOne).wait(wait),
            "competing claim");
        staging.publishHints(winnerAtOne).wait(wait);
        verify(b, wait);
        releaseHostname(staging, winnerAtOne).wait(wait);
        verify(b, wait);
      };
      if (!occupied) winAndRelease();
      check(staging.listPair(x).wait(wait), "could not stage X");
      Actor slow(b, x);
      slow.store.loss = Loss::AFTER_CREATE;
      slow.settle(wait);
      slow.until(wait, "create");
      if (occupied) winAndRelease();
      if (occupied && conflict) {
        slow.until(wait, "remove");
        slow.store.conflict = true;
        slow.advance(wait);
        slow.until(wait, "remove");
      } else if (conflict) {
        ++b.tenants.at("a").revision;  // Mirror the unrelated revision in the other history.
      }
      check(b.claims.size() == 1 && describe(b.claims.at(1)) == describe(winnerAtOne) && b.hint == 1 &&
          b.tenants.at("a").hostnames.at(host) == HostnamePair{"X", x.sequence}, "restart fixture");
      auto manifests = b.tenants;
      manifests.at("a").hostnames.at(host).sequence = 1;
      if (!reference) reference = manifests;
      check(*reference == manifests, "histories differed beyond the saved slot");
      Store helper(b, "y");
      helper.conflict = conflict;
      check(repairHostname(helper, "a", host).wait(wait) == Result::CLAIMED, "repair did not complete");
      verify(b, wait);
      auto& winner = b.claims.at(2);
      check(!helper.reads.empty() && helper.reads.front() == x.sequence &&
          (occupied ? winner.number == helper.proposed && winner.number != "X" : winner.number == "X"),
          "inferred position or reused a losing number");
      check(helper.replacements == (occupied ? (conflict ? 2 : 1) : 0) && helper.removes == 0,
          "replacement was not one conditional edit");
      check(slow.finish(wait) == (occupied ? Result::TAKEN : Result::CLAIMED), "wrong late create result");
      check(b.tenants.at("a").hostnames.at(host) == HostnamePair{winner.number, 2} &&
          b.published(winner), "late cleanup removed the replacement");
    }
  }
}

void lostRace(kj::WaitScope& wait) {
  for (auto [sameTenant, sameNumber]: {std::pair{true, false}, {false, true}, {false, false}}) {
    Bucket b;
    Actor slow(b, "x", "a", Loss::AFTER_CREATE);
    slow.settle(wait);
    slow.until(wait, "create");
    auto& m = b.tenants.at("a");
    Store helper(b, "y");
    if (sameTenant) {
      releaseHostname(helper, Claim{host, "a", slow.store.proposed, 1}).wait(wait);
      verify(b, wait);
    }
    std::string winner = sameTenant ? "a" : "b";
    if (sameNumber) {
      // Deliberately inject a foreign claim with the same opaque number.
      Claim foreign{host, winner, slow.store.proposed, 1};
      check(helper.listPair(foreign).wait(wait) && helper.createOnce(foreign).wait(wait),
          "failed to inject foreign claim");
    } else {
      check(addHostname(helper, winner, host).wait(wait) == Result::CLAIMED, "winner not claimed");
    }
    verify(b, wait);
    if (!sameTenant) {
      helper.conflict = true;
      check(repairHostname(helper, "a", host).wait(wait) == Result::TAKEN && m.hostnames.empty() &&
          helper.removes == 2 && helper.replacements == 0, "repair ignored another owner");
    }
    check(slow.finish(wait) == Result::TAKEN &&
        b.tenants.at(winner).hostnames.at(host).number == helper.proposed,
        "mistook another attempt for our lost answer");
  }
  // A historical success must not announce an obsolete owner on delayed read-back.
  Bucket b;
  Actor slow(b, "x", "a", Loss::AFTER_CREATE);
  slow.settle(wait);
  slow.until(wait, "slot");
  Store later(b, "y");
  releaseHostname(later, b.claims.at(1)).wait(wait);
  verify(b, wait);
  check(addHostname(later, "b", host).wait(wait) == Result::CLAIMED, "second owner");
  releaseHostname(later, b.claims.at(2)).wait(wait);
  verify(b, wait);
  Actor third(b, "z", "a");
  third.settle(wait);
  third.until(wait, "create");
  slow.advance(wait);
  check(third.finish(wait) == Result::CLAIMED && slow.finish(wait) == Result::TAKEN &&
      b.claims.at(3).number == third.store.proposed && b.hint == 3 &&
      !b.published(b.claims.at(1)), "late read-back rolled back the third claim");
}

void exactReply(kj::WaitScope& wait) {
  for (bool wrongSlot: {false, true}) {
    Bucket b;
    Store helper(b);
    check(helper.listPair({host, "a", "01", 1}).wait(wait), "missing pending pair");
    if (wrongSlot) {
      b.claims.emplace(1, Claim{host, "a", "01", 2});
      storageError([&] { repairHostname(helper, "a", host).wait(wait); });
      check(helper.reads == std::vector<uint64_t>{1} && helper.starts.empty() &&
          !helper.draws && b.announced.empty(), "accepted a reply from another slot");
    } else {
      b.claims.emplace(1, Claim{host, "a", "1", 1});
      check(repairHostname(helper, "a", host).wait(wait) == Result::CLAIMED &&
          helper.replacements == 1 && b.claims.at(2).number != "01" && !b.published(b.claims.at(1)),
          "treated 1 as the pending 01");
      verify(b, wait);
    }
  }
}

void competingRepair(kj::WaitScope& wait) {
  enum class Peer { REPAIR, RELEASE, REACQUIRE };
  for (auto action: {Peer::REPAIR, Peer::RELEASE, Peer::REACQUIRE}) {
    Bucket b;
    Actor slow(b, "x", "a");
    slow.settle(wait);
    slow.until(wait, "create");
    Store peer(b, "b");
    addHostname(peer, "b", host).wait(wait);
    releaseHostname(peer, b.claims.at(1)).wait(wait);
    Gate gate;
    Store helper(b, "y", &gate);
    auto repair = repairHostname(helper, "a", host);
    while (!repair.poll(wait) && gate.operation != "replace") {
      auto op = kj::mv(gate.pending);
      op->fulfill();
    }
    check(gate.operation == "replace", "did not reach replacement");
    Store newer(b, "z");
    if (action == Peer::REPAIR) {
      check(repairHostname(newer, "a", host).wait(wait) == Result::CLAIMED, "concurrent repair");
    } else {
      releaseHostname(newer, Claim{host, "a", slow.store.proposed, 1}).wait(wait);
      verify(b, wait);
      if (action == Peer::REACQUIRE) {
        check(addHostname(newer, "a", host).wait(wait) == Result::CLAIMED, "concurrent new add");
      }
    }
    verify(b, wait);
    auto revision = b.tenants.at("a").revision;
    while (!repair.poll(wait)) {
      auto op = kj::mv(gate.pending);
      op->fulfill();
    }
    check(repair.wait(wait) != Result::CLAIMED && slow.finish(wait) == Result::TAKEN &&
        b.tenants.at("a").revision == revision, "replaced a changed pair");
    if (action == Peer::RELEASE) {
      check(b.tenants.at("a").hostnames.empty() && b.claims.size() == 1, "revived a released pair");
    } else {
      check(b.tenants.at("a").hostnames.at(host) == HostnamePair{newer.proposed, 2}, "overwrote the repair");
    }
    verify(b, wait);
  }
}

void retryDuringRepair(kj::WaitScope& wait, bool enterRepair) {
  for (bool newer: {false, true}) {
    Bucket b;
    Store first(b, "first"), other(b, "other");
    first.loss = Loss::BEFORE_CREATE;
    check(addHostname(first, "a", host).wait(wait) == Result::PENDING, "missing X");
    check(addHostname(other, "b", host).wait(wait) == Result::CLAIMED, "first winner");
    releaseHostname(other, b.claims.at(1)).wait(wait);

    Gate gate;
    Store helper(b, "helper", &gate);
    auto repair = repairHostname(helper, "a", host);
    auto until = [&](const std::string& op) {
      while (!repair.poll(wait) && gate.operation != op) {
        auto next = kj::mv(gate.pending);
        next->fulfill();
        verify(b, wait);
      }
      check(gate.operation == op, "repair did not reach the expected operation");
    };
    until("replace");  // Y is computed for slot 2 while it is still free.
    Actor retry(b, "retry", "a");
    retry.settle(wait);
    if (enterRepair) {
      // The name is free. Insertion finds X and repair reads its original
      // slot before B claims 2. Pause at repair's ownership check.
      retry.until(wait, "list");
      retry.until(wait, "slot");
      retry.advance(wait);
      check(retry.gate.operation == "hint" && retry.store.reads.back() == 1,
          "retry did not enter repair before the second win");
    }
    check(addHostname(other, "b", host).wait(wait) == Result::CLAIMED, "second winner");
    retry.until(wait, "remove");  // The rejection targets X at slot 1.
    until("create");  // Y replaces X but its create never arrives.
    check(b.tenants.at("a").hostnames.at(host) == HostnamePair{helper.proposed, 2},
        "replacement not committed before removal");

    Store later(b, "later");
    if (newer) {
      releaseHostname(other, b.claims.at(2)).wait(wait);
      check(repairHostname(later, "a", host).wait(wait) == Result::CLAIMED, "third slot");
    }
    check(retry.finish(wait) == Result::TAKEN, "retry did not reject the lost add");
    if (newer) {
      check(b.tenants.at("a").hostnames.at(host) == HostnamePair{later.proposed, 3},
          "rejection removed a newer acquisition");
    } else {
      check(retry.store.removes == 2 && b.tenants.at("a").hostnames.empty(),
          "retry left the second losing pair");
      releaseHostname(other, b.claims.at(2)).wait(wait);
      check(repairHostname(later, "a", host).wait(wait) == Result::RELEASED && b.claims.size() == 2,
          "later repair acquired a rejected hostname");
    }
    check(!b.insert(*first.late), "original create replaced a winner");
    verify(b, wait);
  }
}

void staleRetry(kj::WaitScope& wait) {
  Bucket b;
  Store owner(b, "b"), newer(b, "new");
  addHostname(owner, "b", host).wait(wait);
  Actor stale(b, "old", "a");
  stale.settle(wait);
  stale.until(wait, "current");
  stale.advance(wait);  // Saw B owning slot 1, about to read A's pending pair.
  releaseHostname(owner, b.claims.at(1)).wait(wait);
  check(addHostname(newer, "a", host).wait(wait) == Result::CLAIMED, "later acquisition");
  check(stale.finish(wait) == Result::TAKEN && stale.store.removes == 0 &&
      b.tenants.at("a").hostnames.at(host) == HostnamePair{newer.proposed, 2}, "stale rejection removed a new pair");
}

void lateManifest(kj::WaitScope& wait) {
  for (bool afterThird: {false, true}) {
    Bucket b;
    Actor slow(b, "x", "a");
    slow.settle(wait);
    slow.until(wait, "list");
    Store other(b, "b");
    for (unsigned i: {1, 2}) {
      check(addHostname(other, "b", host).wait(wait) == Result::CLAIMED, "earlier claim");
      verify(b, wait);
      releaseHostname(other, b.claims.at(i)).wait(wait);
      verify(b, wait);
    }
    Actor third(b, "z", "b");
    third.settle(wait);
    third.until(wait, "create");
    slow.until(wait, "create");
    if (afterThird) third.advance(wait);
    check(slow.finish(wait) == Result::TAKEN, "late manifest won");
    check(third.finish(wait) == Result::CLAIMED && b.claims.at(3).number == third.store.proposed &&
        b.tenants.at("a").hostnames.empty() && b.tenants.at("b").hostnames.at(host).number == third.store.proposed,
        "late loser displaced third claim");
  }
}

}  // namespace

int main() {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  codec();
  storedClaims(wait);
  publications(wait);
  retryAdd(wait);
  withdrawnNumber(wait);
  lookup(wait);
  repeatedCursor(wait);
  lifecycle(wait);
  interruptions(wait);
  restart(wait);
  lostRace(wait);
  exactReply(wait);
  competingRepair(wait);
  retryDuringRepair(wait, false);
  retryDuringRepair(wait, true);
  staleRetry(wait);
  outstandingCreates(wait);
  releaseDuringRetry(wait);
  lateManifest(wait);
  schedules(wait);
}
