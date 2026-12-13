#include "hostname-claims.h"

#include <kj/debug.h>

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
  Claim claim{host, "tenant", "a\"b", UINT64_MAX};
  auto name = std::get<HostnameKey>(*parseKey(key(HostnameKey{host, claim.sequence})));
  auto bytes = encodeClaim(claim);
  check(bytes == R"({"format":1,"tenantId":"tenant","number":"a\"b"})", "claim spelling");
  auto parsed = decodeClaim(name, bytes);
  check(parsed && parsed->hostname == host && describe(*parsed) == describe(claim), "claim round trip");
  check(!decodeClaim({host, {}}, bytes) && !decodeClaim({host, 0}, bytes) &&
      !decodeClaim({"BAD", 1}, bytes), "invalid claim key");
  check(decodeClaim(name, R"({"future":{},"number":"x","format":1,"tenantId":"a"})").has_value(),
      "unknown optional field");
  for (auto bad: {"{", "[]", R"({"tenantId":"a","number":"x"})",
      R"({"format":2,"tenantId":"a","number":"x"})", R"({"format":"1","tenantId":"a","number":"x"})",
      R"({"format":1,"tenantId":"-a","number":"x"})", R"({"format":1,"number":"x"})",
      R"({"format":1,"tenantId":"a"})", R"({"format":1,"tenantId":"a","number":1})",
      R"({"format":1,"tenantId":"a","number":""})", R"({"format":1,"tenantId":"a","number":"x\u0000y"})",
      R"({"format":1,"tenantId":"a","number":"x","number":"y"})",
      R"({"format":1,"format":2,"tenantId":"a","number":"x"})"}) {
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
  std::set<std::string> staged, announced;

  void stage(const Claim& c) {
    auto& m = tenants.at(c.tenantId);
    m.hostnames.at(c.hostname) = {c.number, c.sequence};
    ++m.revision;
    check(staged.insert(describe(c)).second, "reintroduced a removed attempt");
  }

  bool insert(const Claim& c) {
    check(staged.contains(describe(c)), "published before committing the pair");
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

enum class Loss { NONE, MANIFEST, BEFORE_CREATE, AFTER_CREATE, AFTER_HINT };

struct Store final: ClaimStore, ClaimDirectory {
  Bucket& b;
  std::string writer;
  Gate* gate;
  Loss loss = Loss::NONE;
  std::optional<Claim> late;
  std::string fail, observed;
  unsigned draws = 0, removes = 0, replacements = 0;
  bool conflict = false;
  std::vector<std::string> starts;
  std::vector<uint64_t> reads;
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

  std::string randomNumber() override { return writer + std::to_string(++draws); }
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
      auto page = token.empty() ? 0 : std::stoul(token);
      co_return pages.at(page);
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

  kj::Promise<bool> listPair(Claim c) override {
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
    b.hint = std::max(b.hint.value_or(0), c.sequence);
    if (lose(Loss::AFTER_HINT)) loseReply();
    co_await step("announce");
    b.announced.insert(describe(c));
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

void lifecycle(kj::WaitScope& wait) {
  Bucket b;
  Store store(b);
  check(addHostname(store, "a", defaultHost).wait(wait) == Result::TAKEN &&
      repairHostname(store, "a", defaultHost).wait(wait) == Result::TAKEN &&
      !resolveHostname(store, defaultHost).wait(wait) && store.observed.empty(), "claimed default host");
  check(addHostname(store, "a", host).wait(wait) == Result::CLAIMED, "add");
  Claim old = b.claims.at(1);
  check(b.hint == 1 && b.announced.contains(describe(old)), "missing post-claim hint or change");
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
  b.claims.emplace(UINT64_MAX, Claim{host, "b", "released", UINT64_MAX});
  try {
    addHostname(store, "b", host).wait(wait);
  } catch (const kj::Exception&) {
    check(b.tenants.at("b").hostnames.empty(), "published a wrapped sequence");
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
      check(writer.reads == std::vector<uint64_t>({1}) || (loss == Loss::AFTER_CREATE &&
          writer.reads == std::vector<uint64_t>({1, 1})), "did not read original slot after loss");
    }
    verify(b, wait);
    bool published = loss == Loss::AFTER_CREATE;
    check(b.announced.empty() != published, "wrong change after interruption");
    Store restarted(b, "restart");
    check(repairHostname(restarted, "a", host).wait(wait) == Result::CLAIMED, "restart");
    if (writer.late) check(!b.insert(*writer.late), "late create replaced the winner");
    check(b.hint == 1 && b.claims.size() == 1 && b.claims.at(1).number == "w1" &&
        b.announced.contains(describe(b.claims.at(1))) && restarted.draws == 0 &&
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
}  // namespace

int main() {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  codec();
  lookup(wait);
  lifecycle(wait);
  interruptions(wait);
}
