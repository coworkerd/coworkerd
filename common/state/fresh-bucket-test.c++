#include "fresh-bucket.h"

#include <algorithm>
#include <functional>
#include <map>
#include <memory>
#include <type_traits>
#include <stdexcept>

namespace {
using namespace coworkerd;
using namespace coworkerd::state;

void expect(bool ok, const char* reason) {
  if (!ok) throw std::runtime_error(reason);
}

#ifdef COWORKERD_TEST_REAL_MARKER
const auto first = newBucket(integration::FORMAT).clusterId, other = newBucket(integration::FORMAT).clusterId;
#else
const std::string first(32, 'a'), other(32, 'b');
#endif
Feature feature(std::string name, Feature::Kind kind) { return {name, kind, integration::FORMAT}; }
const MemberFeatures tool{"tool", first, {}, MemberFeatures::TOOL};
const MemberFeatures node{"node", first, {}};
const MemberFeatures rival{"tool", other, {}, MemberFeatures::TOOL};

using Objects = std::map<std::string, std::string>;
struct Client {
  Objects& objects;
  std::vector<std::string> writes;
  bool pauseCreate = false, dropReply = false, failRead = false, loseAnswer = false;
  unsigned lists = 0, markerReads = 0;
  bool pauseListing = false, delayDelivery = false, missingBucket = false;
  std::optional<std::string> rejectedWinner, delayed;
  std::function<void()> afterCreate;
  kj::Own<kj::PromiseFulfiller<void>> pending;

  kj::Promise<void> pause() {
    auto gate = kj::newPromiseAndFulfiller<void>();
    pending = kj::mv(gate.fulfiller);
    co_await gate.promise;
  }

  kj::Promise<bool> hasAny(std::string prefix) {
    expect(prefix == "cluster/", "setup must list the entire cluster prefix");
    if (++lists == 2 && pauseListing) co_await pause();
    co_return std::ranges::any_of(objects, [&](const auto& item) { return item.first.starts_with(prefix); });
  }
  kj::Promise<CreateResult> createOnce(std::string name, std::string bytes) {
    if (pauseCreate) co_await pause();
    writes.push_back(name);
    if (delayDelivery) {
      delayed = bytes;
      co_await kj::Promise<void>(kj::NEVER_DONE);
    }
    if (rejectedWinner) {
      objects.emplace(name, *rejectedWinner);
      failStorage("conditional PUT rejected");
    }
    bool created = objects.emplace(name, bytes).second;
    if (created && afterCreate) afterCreate();
    if (created && dropReply) co_await kj::Promise<void>(kj::NEVER_DONE);
    if (created && loseAnswer) {
      try {
        failStorage("lost conditional create answer");
      } catch (kj::Exception& error) {
        markWriteOutcomeUnknown(error);
        throw;
      }
    }
    co_return CreateResult{created};
  }
  kj::Promise<ObjectResponse> get(std::string name) {
    if (name == "cluster/bucket") ++markerReads;
    if (failRead) return ObjectResponse{503, {}};
    auto it = objects.find(name);
    if (missingBucket) return ObjectResponse{404, "<Error><Code>NoSuchBucket</Code></Error>"};
    if (it == objects.end()) return ObjectResponse{404, "<Error><Code>NoSuchKey</Code></Error>"};
    return ObjectResponse{200, it->second};
  }
  kj::Promise<bool> exists(std::string name) { return objects.contains(name); }
  kj::Promise<ObjectListingPage> listPage(std::string prefix, uint32_t, std::string token) {
    expect(prefix == "cluster/features/", "wrong registry prefix");
    ObjectListingPage page;
    for (const auto& [name, bytes]: objects) {
      if (name.starts_with(prefix) && name > token) {
        if (!page.objects.empty()) {
          page.nextToken = page.objects.back().key;
          break;
        }
        page.objects.push_back({name});
      }
    }
    return page;
  }
};

struct Exclusion final: integration::SetupExclusion<Client> {
  explicit Exclusion(Objects& bucket): bucket(bucket) {}
  Objects& bucket;
  bool held = true, drained = true;
  bool heldFor(const Client& client) const override { return held && drained && &bucket == &client.objects; }
};

using SetupStore = integration::SetupStore<Client>;
static_assert(!std::is_constructible_v<SetupStore, Client&, Exclusion&&>);

template <typename T>
void fails(kj::Promise<T> request, kj::WaitScope& wait) {
  try {
    request.wait(wait);
  } catch (const kj::Exception&) {
    return;
  }
  throw std::runtime_error("invalid or unavailable state was accepted");
}

void writeErrors(kj::WaitScope& wait) {
  for (const auto& id: {first, other}) {
    Objects objects;
    Client client{objects};
    Exclusion exclusion(objects);
    SetupStore store(client, exclusion);
    client.rejectedWinner = encodeBucket({integration::FORMAT, id});
    try {
      integration::setup(store, tool).wait(wait);
      throw std::runtime_error("a rejected PUT was mistaken for a lost answer");
    } catch (const kj::Exception& error) {
      expect(isStorageFailure(error) && !isWriteOutcomeUnknown(error), "changed definite storage failure");
    }
    expect(client.writes.size() == 1 && !client.markerReads && !store.localClusterId(),
        "reconciled a definite failure against a concurrent winner");
  }
  Objects objects;
  Client client{objects};
  Exclusion exclusion(objects);
  SetupStore store(client, exclusion);
  client.loseAnswer = true;
  try {
    store.createOnce({integration::FORMAT, first}).wait(wait);
    throw std::runtime_error("the store hid a lost answer");
  } catch (const kj::Exception& error) {
    expect(isStorageFailure(error) && isWriteOutcomeUnknown(error), "stripped the lost-answer detail");
  }
}

#ifdef COWORKERD_TEST_REAL_MARKER
void hashedExtensions(kj::WaitScope& wait) {
  Bucket expected{integration::FORMAT, first};
  MemberFeatures capable{"node", first, {"optional", "required"}};
  auto optional = feature("optional", Feature::MAY_IGNORE);
  auto required = feature("required", Feature::MUST_UNDERSTAND);
  Objects objects{{"cluster/bucket", encodeBucket(expected)},
      {"cluster/features/optional", encodeFeature(optional)}};
  Client client{objects};
  SetupStore store(client);
  expect(!checkHashedObject(store, expected, node, {}).wait(wait), "unrelated optional field blocked a read");
  expect(checkHashedObject(store, expected, capable, {optional}).wait(wait) == BucketError::OPTIONAL_HASH_FIELD,
      "accepted an optional hash field");
  expect(checkHashedObject(store, expected, capable, {required}).wait(wait) == BucketError::FEATURE_NOT_READY,
      "local knowledge authorized an unregistered hash field");
  objects["cluster/features/required"] = encodeFeature(required);
  expect(!checkHashedObject(store, expected, capable, {required}).wait(wait), "missed registration on page two");
  expect(client.writes.empty(), "checking a hash wrote to the bucket");
}

void lostAnswer(kj::WaitScope& wait) {
  Objects objects;
  auto proposal = newBucket(integration::FORMAT);
  MemberFeatures writer{"tool", proposal.clusterId, {}, MemberFeatures::TOOL};
  Client client{objects};
  client.loseAnswer = true;
  Exclusion exclusion(objects);
  SetupStore store(client, exclusion);
  expect(!integration::setup(store, writer).wait(wait), "could not reconcile the lost create answer");
  expect(client.writes.size() == 1 && objects.size() == 1 &&
      decodeBucket(objects.at("cluster/bucket")) == proposal, "retried or changed the proposal");
  Client restarted{objects};
  SetupStore reader(restarted);
  expect(!integration::check(reader, Access::REWRITE, writer).wait(wait), "could not check the original proposal");
  expect(restarted.writes.empty(), "recovery sent a second create");
}
#endif

void fresh(kj::WaitScope& wait) {
  Objects objects;
  Client client{objects};
  Exclusion exclusion(objects);
  SetupStore store(client, exclusion);
  expect(!integration::setup(store, tool).wait(wait), "fresh setup failed");
  expect(client.writes == std::vector<std::string>{"cluster/bucket"} && objects.size() == 1,
      "setup wrote a legacy marker or another object");
  auto marker = decodeBucket(objects.at("cluster/bucket"));
  expect(marker && marker->format == integration::FORMAT && marker->clusterId == first, "wrong winning marker");
  expect(integration::setup(store, tool).wait(wait) == BucketError::NONEMPTY, "a new setup adopted an old marker");
  expect(!integration::check(store, Access::REWRITE, tool).wait(wait), "setup retry failed");
  expect(!integration::check(store, Access::READ, node).wait(wait), "late start failed");
  expect(integration::check(store, Access::READ, rival).wait(wait).has_value(), "wrong caller joined");
  MemberFeatures plane{"control", first, {"later"}, MemberFeatures::CONTROL_PLANE};
  MemberFeatures admin{"tool", first, {"later"}, MemberFeatures::TOOL};
  fails(store.registerOnce(*marker, feature("later", Feature::MAY_IGNORE), {plane, admin}), wait);
  expect(client.writes.size() == 1 && objects.size() == 1, "retry or registration wrote again");

  objects.at("cluster/bucket") = encodeBucket({integration::FORMAT, other});
  Client late{objects};
  SetupStore reader(late);
  expect(integration::check(reader, Access::READ, node).wait(wait).has_value(), "fresh reader adopted another id");
  objects.at("cluster/bucket") = encodeBucket({integration::FORMAT + 1, first});
  expect(integration::check(reader, Access::READ, node).wait(wait).has_value(), "reader accepted another format");
  objects.at("cluster/bucket") = "broken";
  fails(integration::check(reader, Access::READ, node), wait);
  objects.clear();
  late.failRead = true;
  fails(integration::check(reader, Access::READ, node), wait);
  late.failRead = false;
  late.missingBucket = true;
  try {
    integration::check(reader, Access::READ, node).wait(wait);
    throw std::runtime_error("bucket error became a missing marker");
  } catch (const kj::Exception& error) {
    expect(isStorageFailure(error), "lost marker read failure");
  }
  late.missingBucket = false;
  expect(integration::check(reader, Access::READ, node).wait(wait) == BucketError::MISSING, "absent marker");
  expect(late.writes.empty(), "reader repaired a marker");
}

void refuse(kj::WaitScope& wait) {
  for (auto name: {"cluster/format/1", "cluster/format/do-root-1", "cluster/unrelated", "cluster/bucket"}) {
    Objects objects{{name, "existing"}};
    Client client{objects};
    Exclusion exclusion(objects);
    SetupStore store(client, exclusion);
    auto before = objects;
    expect(integration::setup(store, tool).wait(wait) == BucketError::NONEMPTY, "nonempty cluster accepted");
    expect(objects == before && client.writes.empty(), "nonempty cluster touched");
  }
  Objects empty;
  Client client{empty};
  Exclusion exclusion(empty);
  SetupStore store(client, exclusion);
  for (auto id: {std::string(), std::string(31, '1'), std::string(32, 'G')}) {
    MemberFeatures missing{"tool", id, {}};
    expect(integration::setup(store, missing).wait(wait).has_value(), "unbound setup");
    expect(integration::check(store, Access::READ, missing).wait(wait).has_value(), "unbound start");
  }
  store.rememberClusterId(other);
  expect(integration::setup(store, tool).wait(wait) == BucketError::WRONG_CLUSTER, "ignored a pinned id");
  expect(client.writes.empty(), "unbound setup wrote a marker");
}

void exclusiveSetup(kj::WaitScope& wait) {
  Objects objects, another;
  Client client{objects};
  Exclusion exclusion(objects), wrong(another);
  SetupStore reader(client), misdirected(client, wrong);
  fails(integration::setup(reader, tool), wait);
  fails(integration::setup(misdirected, tool), wait);
  expect(!client.lists && client.writes.empty(), "unreserved setup reached storage");

  SetupStore store(client, exclusion);
  exclusion.drained = false;
  fails(integration::setup(store, tool), wait);
  expect(!client.lists && client.writes.empty(), "setup listed before old writes drained");
  exclusion.drained = true;
  client.pauseListing = true;
  auto start = integration::setup(store, tool);
  expect(!start.poll(wait) && client.pending.get(), "did not suspend the dispatch check");
  exclusion.held = false;
  client.pending->fulfill();
  fails(kj::mv(start), wait);
  expect(client.writes.empty() && objects.empty(), "created after exclusion was lost");
}

// The fixture owns both clients and the ability to admit other writers.
// A cancelled call and a negative read leave dispatched writes pending.
void cancelledSetup(kj::WaitScope& wait) {
  Objects objects;
  Client a{objects}, b{objects};
  Exclusion exclusion(objects);
  SetupStore firstWriter(a, exclusion), secondWriter(b, exclusion), reader(a);
  auto admitWriter = [&] {
    if (exclusion.held && (a.delayed || b.delayed)) return false;
    exclusion.held = false;
    return objects.emplace("cluster/unrelated", "new writer").second;
  };
  auto deliver = [&](Client& client) {
    expect(client.delayed.has_value(), "no pending create");
    objects.emplace("cluster/bucket", *client.delayed);
    client.delayed.reset();
  };

  a.delayDelivery = b.delayDelivery = true;
  {
    auto one = integration::setup(firstWriter, tool);
    auto two = integration::setup(secondWriter, rival);
    expect(!one.poll(wait) && !two.poll(wait) && a.delayed && b.delayed, "creates were not in flight");
  }
  expect(integration::check(reader, Access::READ, node).wait(wait) == BucketError::MISSING,
      "absent marker after cancellation was accepted");
  expect(!admitWriter() && objects.empty(), "negative read admitted an unrelated writer");
  deliver(a);
  expect(!integration::check(reader, Access::REWRITE, tool).wait(wait), "late create was not confirmed");
  expect(!admitWriter() && objects.size() == 1, "one settlement released the other attempt");
  deliver(b);
  expect(admitWriter() && objects.contains("cluster/unrelated"), "writer still blocked after settlement");
  expect(!integration::check(reader, Access::READ, node).wait(wait), "late loser replaced the winner");
  expect(a.writes.size() == 1 && b.writes.size() == 1, "replayed a delayed create");
}

void lateChanges(kj::WaitScope& wait) {
  for (auto name: {"cluster/format/1", "cluster/format/do-root-1", "cluster/features/optional", "cluster/unrelated"}) {
    Objects objects;
    Client client{objects};
    Exclusion exclusion(objects);
    SetupStore store(client, exclusion);
    client.pauseListing = true;
    auto start = integration::setup(store, tool);
    expect(!start.poll(wait) && client.pending.get(), "did not suspend createOnce");
    objects[name] = "intervening entry";
    client.pending->fulfill();
    expect(start.wait(wait) == BucketError::NONEMPTY, "late cluster entry was ignored");
    expect(client.writes.empty() && objects.size() == 1 && objects.contains(name), "created beside another entry");
  }

  // A change observed after the PUT must still fail the writer check.
  for (auto name: {"cluster/format/1", "cluster/format/do-root-1", "cluster/features/optional"}) {
    Objects objects;
    Client client{objects};
    Exclusion exclusion(objects);
    SetupStore store(client, exclusion);
    bool optional = std::string_view(name).starts_with("cluster/features/");
    client.afterCreate = [&] {
      objects[name] = optional ? encodeFeature(feature("optional", Feature::MAY_IGNORE)) : "legacy";
    };
    expect(integration::setup(store, tool).wait(wait).has_value(), "skipped the final setup check");
    expect(integration::check(store, Access::REWRITE, tool).wait(wait).has_value(), "retry ignored a late change");
    expect(integration::check(store, Access::READ, node).wait(wait).has_value() == !optional, "legacy or optional");
  }

  Objects objects;
  Client client{objects};
  Exclusion exclusion(objects);
  SetupStore store(client, exclusion);
  expect(!integration::setup(store, tool).wait(wait), "failed to prepare feature check");
  objects["cluster/features/optional"] = encodeFeature(feature("optional", Feature::MAY_IGNORE));
  expect(!integration::check(store, Access::HASHED_OBJECT, node).wait(wait),
      "unrelated optional feature blocked an unchanged hashed object");
  expect(integration::check(store, Access::REWRITE, tool).wait(wait) == BucketError::UNKNOWN_FEATURE,
      "an unknown optional feature allowed rewriting");
  objects["cluster/features/required"] = encodeFeature(feature("required", Feature::MUST_UNDERSTAND));
  expect(integration::check(store, Access::READ, node).wait(wait) == BucketError::UNKNOWN_FEATURE,
      "required feature on the next page was missed");
  expect(integration::check(store, Access::HASHED_OBJECT, node).wait(wait) == BucketError::UNKNOWN_FEATURE,
      "hashed reader skipped an unknown required feature");
  MemberFeatures capable{"node", first, {"required", "optional"}};
  expect(!integration::check(store, Access::REWRITE, capable).wait(wait), "known features rejected");
  objects["cluster/features/required"] = objects["cluster/features/optional"];
  fails(integration::check(store, Access::READ, capable), wait);
  objects["cluster/features/required"] = "broken";
  fails(integration::check(store, Access::READ, capable), wait);
  objects["cluster/features/invalid/key"] = "unknown";
  fails(integration::check(store, Access::READ, capable), wait);
  expect(client.writes.size() == 1, "feature checks wrote to the bucket");
}

void cancelVisitor(kj::WaitScope& wait) {
  struct Blocked: Client {
    kj::Promise<ObjectListingPage> listPage(std::string, uint32_t, std::string) {
      co_await pause();
      co_return ObjectListingPage{};
    }
  };
  Objects objects;
  Blocked blocked{{objects}};
  integration::SetupStore<Blocked> store(blocked);
  auto lifetime = std::make_shared<unsigned>(0);
  {
    auto call = store.visitFeatures([lifetime](const Feature&) { ++*lifetime; });
    expect(!call.poll(wait) && lifetime.use_count() > 1, "visitor did not suspend");
  }
  expect(lifetime.use_count() == 1 && !*lifetime, "retained the visitor after cancellation");
}

void streamFeatures(kj::WaitScope& wait) {
  struct Registry: Client {
    unsigned pages = 0, visited = 0;
    bool checkOrder = true;
    kj::Promise<ObjectListingPage> listPage(std::string prefix, uint32_t, std::string token) {
      expect(!checkOrder || pages == visited, "retained a page instead of visiting it");
      expect(token == (pages ? std::to_string(pages) : ""), "skipped a registry page");
      ObjectListingPage page;
      page.objects.push_back({prefix + "field-" + std::to_string(++pages)});
      if (pages < 10000) page.nextToken = std::to_string(pages);
      return page;
    }
    kj::Promise<ObjectResponse> get(std::string name) {
      if (name == "cluster/bucket") return Client::get(std::move(name));
      auto kind = pages == 10000 ? Feature::MUST_UNDERSTAND : Feature::MAY_IGNORE;
      return ObjectResponse{200, encodeFeature(feature("field-" + std::to_string(pages), kind))};
    }
  };
  Objects objects{{"cluster/bucket", encodeBucket({integration::FORMAT, first})}};
  Registry registry{{objects}};
  integration::SetupStore<Registry> store(registry);
  store.visitFeatures([&](const Feature& f) {
    expect(f.name == "field-" + std::to_string(++registry.visited), "feature order changed");
  }).wait(wait);
  expect(registry.visited == 10000, "incomplete feature scan");
  registry.pages = 0;
  registry.checkOrder = false;
  expect(integration::check(store, Access::HASHED_OBJECT, node).wait(wait) == BucketError::UNKNOWN_FEATURE,
      "last mandatory registration was ignored");
  expect(registry.pages == 10000 && !store.localClusterId(), "pinned after an incompatible scan");
}

void featureCursors(kj::WaitScope& wait) {
  struct PagedClient: Client {
    std::vector<std::string> requests;
    unsigned reads = 0;
    bool cycle = true, includeEntry = false;

    kj::Promise<ObjectListingPage> listPage(std::string prefix, uint32_t, std::string token) {
      requests.push_back(token);
      ObjectListingPage page;
      if (requests.size() == 1) page.nextToken = "A";
      if (requests.size() == 2) page.nextToken = "B";
      if (requests.size() == 3) {
        if (cycle) page.nextToken = "A";
        if (includeEntry) page.objects.push_back({prefix + "required"});
      }
      return page;
    }
    kj::Promise<ObjectResponse> get(std::string name) {
      if (name.starts_with("cluster/features/")) ++reads;
      return Client::get(std::move(name));
    }
  };

  Objects objects{{"cluster/bucket", encodeBucket({integration::FORMAT, first})},
      {"cluster/features/required", encodeFeature(feature("required", Feature::MUST_UNDERSTAND))}};
  PagedClient client{{objects}};
  integration::SetupStore<PagedClient> store(client);
  const std::vector<std::string> expected{"", "A", "B"};
  for (bool populated: {false, true}) {
    client.includeEntry = populated;
    client.requests.clear();
    try {
      integration::check(store, Access::READ, node).wait(wait);
      throw std::runtime_error("a cyclic feature listing returned a result");
    } catch (const kj::Exception& e) {
      expect(isStorageFailure(e), "lost storage failure on a repeated cursor");
    }
    expect(client.requests == expected && client.reads == 0, "processed or followed a repeated cursor");
    expect(!store.localClusterId(), "unfinished scan pinned an identity");
  }

  client.cycle = false;
  client.includeEntry = true;
  client.requests.clear();
  expect(integration::check(store, Access::READ, node).wait(wait) == BucketError::UNKNOWN_FEATURE,
      "retry missed the required feature on the last page");
  expect(client.requests == expected && client.reads == 1, "retry did not start a new scan");
  expect(!store.localClusterId() && client.writes.empty(), "failed checks changed state");
}

// A/B observe the prefix, a/b let their conditional create reach the
// store. L discards the winner's unanswered call and verifies by reading.
// R is a new process, starting on either side of the lost reply.
void races(kj::WaitScope& wait) {
  std::string order = "ABLRab";
  do {
    auto at = [&](char event) { return order.find(event); };
    if (at('A') > at('a') || at('B') > at('b')) continue;
    auto winner = at('a') < at('b') ? 0 : 1;
    if (std::min(at('a'), at('b')) > std::min(at('L'), at('R'))) continue;
    Objects objects;
    Client clients[] = {{objects}, {objects}};
    Exclusion exclusion(objects);
    SetupStore stores[] = {SetupStore(clients[0], exclusion), SetupStore(clients[1], exclusion)};
    const MemberFeatures members[] = {tool, rival};
    std::optional<kj::Promise<std::optional<BucketError>>> calls[2];
    for (char event: order) {
      if (event == 'A' || event == 'B') {
        auto i = event - 'A';
        clients[i].pauseCreate = true;
        clients[i].dropReply = i == winner;
        calls[i].emplace(integration::setup(stores[i], members[i]));
        expect(calls[i]->poll(wait) == !objects.empty(), "wrong pre-create result");
      } else if (event == 'a' || event == 'b') {
        auto i = event - 'a';
        if (clients[i].pending.get()) clients[i].pending->fulfill();
        if (i == winner) {
          expect(!calls[i]->poll(wait) && objects.size() == 1, "winner did not lose its reply");
        } else {
          expect(calls[i]->wait(wait).has_value(), "loser adopted the winner");
        }
      } else {
        if (event == 'L') calls[winner].reset();
        Client fresh{objects};
        SetupStore reader(fresh);
        auto access = event == 'L' ? Access::REWRITE : Access::READ;
        expect(!integration::check(reader, access, members[winner]).wait(wait), "winner could not restart");
        expect(integration::check(reader, access, members[1 - winner]).wait(wait).has_value(), "wrong id restarted");
        expect(fresh.writes.empty(), "late reader tried to write");
      }
    }
    expect(objects.size() == 1 && objects.contains("cluster/bucket"), "mixed marker writes");
    for (const auto& client: clients) {
      expect(client.writes.size() <= 1, "repeated setup write");
      for (const auto& name: client.writes) expect(name == "cluster/bucket", "unexpected setup key");
    }
  } while (std::next_permutation(order.begin(), order.end()));
}
}  // namespace

int main() {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
#ifdef COWORKERD_TEST_REAL_MARKER
  lostAnswer(wait);
  hashedExtensions(wait);
#endif
  fresh(wait);
  refuse(wait);
  writeErrors(wait);
  exclusiveSetup(wait);
  cancelledSetup(wait);
  lateChanges(wait);
  cancelVisitor(wait);
  streamFeatures(wait);
  featureCursors(wait);
  races(wait);
}
