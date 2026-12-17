#include "fresh-bucket.h"

#include <algorithm>
#include <format>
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
const auto markerKey = key(Marker::BUCKET);
const auto optionalKey = key(FeatureKey{"optional"}), requiredKey = key(FeatureKey{"required"});
const auto unrelated = clusterPrefix() + "unrelated";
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
  bool conflict = false, rejectCreate = false;
  unsigned pageSize = 1, featurePages = 0;
  std::function<ObjectListingPage(std::string)> clusterPage;
  std::optional<std::string> rejectedWinner, delayed;
  std::function<void()> afterCreate;
  kj::Own<kj::PromiseFulfiller<void>> pending;

  kj::Promise<void> pause() {
    auto gate = kj::newPromiseAndFulfiller<void>();
    pending = kj::mv(gate.fulfiller);
    co_await gate.promise;
  }

  kj::Promise<CreateResult> createOnce(std::string name, std::string bytes) {
    writes.push_back(name);
    if (pauseCreate) co_await pause();
    if (rejectCreate) failStorage("create failed before applying");
    if (conflict) co_return CreateResult{false, 409};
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
    co_return CreateResult{created, created ? 200u : 412u};
  }
  kj::Promise<ObjectResponse> get(std::string name) {
    if (name == markerKey) ++markerReads;
    if (failRead) return ObjectResponse{503, {}};
    auto it = objects.find(name);
    if (missingBucket) return ObjectResponse{404, "<Error><Code>NoSuchBucket</Code></Error>"};
    if (it == objects.end()) return ObjectResponse{404, "<Error><Code>NoSuchKey</Code></Error>"};
    return ObjectResponse{200, it->second};
  }
  kj::Promise<ObjectListingPage> listPage(std::string prefix, uint32_t maxKeys, std::string token) {
    expect(maxKeys == 1000, "unexpected page size");
    if (prefix == clusterPrefix()) {
      if (++lists == 2 && pauseListing) co_await pause();
      if (clusterPage) co_return clusterPage(std::move(token));
    } else {
      expect(prefix == featuresPrefix(), "wrong registry prefix");
      ++featurePages;
    }
    ObjectListingPage page;
    for (auto it = objects.upper_bound(token); it != objects.end(); ++it) {
      if (!it->first.starts_with(prefix)) continue;
      if (page.objects.size() == pageSize) {
        page.nextToken = page.objects.back().key;
        break;
      }
      page.objects.push_back({it->first});
    }
    co_return page;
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

void storageFailure(kj::Promise<std::optional<BucketError>> request, kj::WaitScope& wait) {
  try {
    request.wait(wait);
  } catch (const kj::Exception& error) {
    expect(isStorageFailure(error) && !isWriteOutcomeUnknown(error), "wrong storage error classification");
    return;
  }
  throw std::runtime_error("storage failure returned a bucket result");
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
// Remove the in-memory bucket just after the last successful marker GET,
// or one lookup later. HEAD would return 404 in either case.
void disappearingBucket(kj::AsyncIoContext& io) {
  struct Service final: kj::HttpService {
    kj::HttpHeaderTable headers;
    unsigned markers = 0, finalLookups = 0, removeAt = 0;
    kj::Promise<void> request(kj::HttpMethod method, kj::StringPtr url, const kj::HttpHeaders&,
        kj::AsyncInputStream&, Response& response) override {
      std::string_view target(url.cStr(), url.size());
      auto object = target.substr(0, target.find('?'));
      std::string body;
      uint status = 200;
      const std::string path = "/coworkerd/";
      if (target.find("list-type=2") != std::string::npos) {
        body = "<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>";
      } else if (object == path + markerKey) {
        ++markers;
        body = encodeBucket({integration::FORMAT, first});
      } else {
        KJ_REQUIRE(object == path + key(Marker::LEGACY_CLUSTER) || object == path + key(Marker::LEGACY_ROOT));
        if (markers == 2) ++finalLookups;
        status = 404;
        if (method != kj::HttpMethod::HEAD) {
          body = removeAt && finalLookups >= removeAt ? "<Error><Code>NoSuchBucket</Code></Error>"
                                                      : "<Error><Code>NoSuchKey</Code></Error>";
        }
      }
      auto out = response.send(status, "fixture", kj::HttpHeaders(headers), body.size());
      if (!body.empty()) co_await out->write(kj::arrayPtr(body.data(), body.size()).asBytes());
    }
  } service;
  auto& network = io.provider->getNetwork();
  auto& timer = io.provider->getTimer();
  auto listener = network.parseAddress("127.0.0.1", 0).wait(io.waitScope)->listen();
  kj::HttpServer server(timer, service.headers, service);
  auto serving = server.listenHttp(*listener).eagerlyEvaluate(nullptr);
  ObjectStoreConfig config;
  config.endpoint = "http://127.0.0.1:" + std::to_string(listener->getPort());
  config.accessKey = first;
  config.secretKey = other;
  ObjectStore storage(config, network, timer);
  for (unsigned removeAt: {0u, 1u, 2u}) {
    service.markers = service.finalLookups = 0;
    service.removeAt = removeAt;
    integration::SetupStore reader(storage);
    auto check = integration::check(reader, Access::READ, node);
    if (removeAt) {
      storageFailure(kj::mv(check), io.waitScope);
      expect(!reader.localClusterId(), "pinned after the bucket disappeared");
    } else {
      expect(!check.wait(io.waitScope) && reader.localClusterId() == first, "NoSuchKey prevented pinning");
    }
    expect(service.markers == 2 && service.finalLookups == (removeAt ? removeAt : 2),
        "did not reach the expected final legacy lookup");
  }
}

void hashedExtensions(kj::WaitScope& wait) {
  Bucket expected{integration::FORMAT, first};
  MemberFeatures capable{"node", first, {"optional", "required"}};
  auto optional = feature("optional", Feature::MAY_IGNORE);
  auto required = feature("required", Feature::MUST_UNDERSTAND);
  Objects objects{{markerKey, encodeBucket(expected)},
      {optionalKey, encodeFeature(optional)}};
  Client client{objects};
  SetupStore store(client);
  expect(!checkHashedObject(store, expected, node, {}).wait(wait), "unrelated optional field blocked a read");
  expect(checkHashedObject(store, expected, capable, {optional}).wait(wait) == BucketError::OPTIONAL_HASH_FIELD,
      "accepted an optional hash field");
  expect(checkHashedObject(store, expected, capable, {required}).wait(wait) == BucketError::FEATURE_NOT_READY,
      "local knowledge authorized an unregistered hash field");
  objects[requiredKey] = encodeFeature(required);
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
      decodeBucket(objects.at(markerKey)) == proposal, "retried or changed the proposal");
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
  expect(client.writes == std::vector<std::string>{markerKey} && objects.size() == 1,
      "setup wrote a legacy marker or another object");
  auto marker = decodeBucket(objects.at(markerKey));
  expect(marker && marker->format == integration::FORMAT && marker->clusterId == first, "wrong winning marker");
  expect(integration::setup(store, tool).wait(wait) == BucketError::NONEMPTY, "a new setup adopted an old marker");
  expect(!integration::check(store, Access::REWRITE, tool).wait(wait), "setup retry failed");
  expect(!integration::check(store, Access::READ, node).wait(wait), "late start failed");
  expect(integration::check(store, Access::READ, rival).wait(wait).has_value(), "wrong caller joined");
  MemberFeatures plane{"control", first, {"later"}, MemberFeatures::CONTROL_PLANE};
  MemberFeatures admin{"tool", first, {"later"}, MemberFeatures::TOOL};
  fails(store.registerOnce(*marker, feature("later", Feature::MAY_IGNORE), {plane, admin}), wait);
  expect(client.writes.size() == 1 && objects.size() == 1, "retry or registration wrote again");

  objects.at(markerKey) = encodeBucket({integration::FORMAT, other});
  Client late{objects};
  SetupStore reader(late);
  expect(integration::check(reader, Access::READ, node).wait(wait).has_value(), "fresh reader adopted another id");
  objects.at(markerKey) = encodeBucket({integration::FORMAT + 1, first});
  expect(integration::check(reader, Access::READ, node).wait(wait).has_value(), "reader accepted another format");
  objects.at(markerKey) = "broken";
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
  for (auto name: {key(Marker::LEGACY_CLUSTER), key(Marker::LEGACY_ROOT), unrelated, markerKey}) {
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
  for (auto id: {std::string(), std::string(31, '1'), std::string(33, '1'), std::string(32, 'G'),
           std::string(32, 'A')}) {
    MemberFeatures missing{"tool", id, {}};
    expect(integration::setup(store, missing).wait(wait) == BucketError::WRONG_CLUSTER, "unbound setup");
    expect(integration::check(store, Access::READ, missing).wait(wait) == BucketError::WRONG_CLUSTER, "unbound start");
    expect(!client.markerReads && !client.lists, "invalid id reached storage");
  }
  store.rememberClusterId(other);
  expect(integration::setup(store, tool).wait(wait) == BucketError::WRONG_CLUSTER, "ignored a pinned id");
  expect(client.writes.empty(), "unbound setup wrote a marker");
}

void prefixPages(kj::WaitScope& wait) {
  for (unsigned populated: {0u, 1u, 2u}) {
    Objects objects;
    Client client{objects};
    Exclusion exclusion(objects);
    SetupStore store(client, exclusion);
    unsigned scan = 0;
    client.clusterPage = [&](std::string token) {
      ObjectListingPage page;
      if (token.empty()) {
        ++scan;
        page.nextToken = "A";
      } else {
        expect(token == "A", "skipped an empty page");
        if (scan == populated) page.objects.push_back({unrelated});
      }
      return page;
    };
    auto result = integration::setup(store, tool).wait(wait);
    if (populated) {
      expect(result == BucketError::NONEMPTY && client.writes.empty() && client.lists == 2 * populated,
          "missed a later cluster entry");
    } else {
      expect(!result && client.lists == 4 && client.writes.size() == 1, "incomplete empty prefix checks");
    }
  }

  Objects objects;
  Client client{objects};
  Exclusion exclusion(objects);
  SetupStore store(client, exclusion);
  std::vector<std::string> requests;
  client.clusterPage = [&](std::string token) {
    requests.push_back(token);
    ObjectListingPage page;
    if (requests.size() <= 3) page.nextToken = token == "A" ? "B" : "A";
    return page;
  };
  storageFailure(integration::setup(store, tool), wait);
  expect(requests == std::vector<std::string>{"", "A", "B"} && client.writes.empty(),
      "followed a repeated cluster cursor");

  client.clusterPage = [&](std::string token) {
    exclusion.held = false;
    ObjectListingPage page;
    if (token.empty()) page.nextToken = "A";
    return page;
  };
  client.lists = 0;
  storageFailure(integration::setup(store, tool), wait);
  expect(client.lists == 1 && client.writes.empty(), "continued a scan after losing exclusion");
}

void competingCreates(kj::WaitScope& wait) {
  for (bool inFlight: {true, false}) {
    Objects objects;
    Client a{objects}, b{objects};
    Exclusion exclusion(objects);
    SetupStore left(a, exclusion), right(b, exclusion);
    a.pauseCreate = true;
    a.rejectCreate = b.conflict = inFlight;
    b.pauseCreate = !inFlight;
    auto one = integration::setup(left, tool);
    expect(!one.poll(wait) && a.pending.get(), "first create was not held");
    auto two = integration::setup(right, rival);
    if (inFlight) {
      storageFailure(kj::mv(two), wait);  // 409, A has not settled.
      a.pending->fulfill();
      storageFailure(kj::mv(one), wait);
      expect(objects.empty(), "failed creates left a marker");
    } else {
      expect(!two.poll(wait) && b.pending.get(), "second create was not held");
      a.pending->fulfill();
      expect(!one.wait(wait), "first create failed");
      b.pending->fulfill();
      expect(two.wait(wait) == BucketError::NONEMPTY, "412 did not report the existing marker");
    }
    expect(a.writes.size() == 1 && b.writes.size() == 1 && !b.markerReads && !right.localClusterId(),
        "replayed or reconciled a competing create");
  }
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
    return objects.emplace(unrelated, "new writer").second;
  };
  auto deliver = [&](Client& client) {
    expect(client.delayed.has_value(), "no pending create");
    objects.emplace(markerKey, *client.delayed);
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
  expect(admitWriter() && objects.contains(unrelated), "writer still blocked after settlement");
  expect(!integration::check(reader, Access::READ, node).wait(wait), "late loser replaced the winner");
  expect(a.writes.size() == 1 && b.writes.size() == 1, "replayed a delayed create");
}

void lateChanges(kj::WaitScope& wait) {
  for (auto name: {key(Marker::LEGACY_CLUSTER), key(Marker::LEGACY_ROOT), optionalKey, unrelated}) {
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
  for (auto name: {key(Marker::LEGACY_CLUSTER), key(Marker::LEGACY_ROOT), optionalKey}) {
    Objects objects;
    Client client{objects};
    Exclusion exclusion(objects);
    SetupStore store(client, exclusion);
    auto parsed = parseKey(name);
    bool optional = parsed && std::holds_alternative<FeatureKey>(*parsed);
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
  objects[optionalKey] = encodeFeature(feature("optional", Feature::MAY_IGNORE));
  expect(!integration::check(store, Access::HASHED_OBJECT, node).wait(wait),
      "unrelated optional feature blocked an unchanged hashed object");
  expect(integration::check(store, Access::REWRITE, tool).wait(wait) == BucketError::UNKNOWN_FEATURE,
      "an unknown optional feature allowed rewriting");
  objects[requiredKey] = encodeFeature(feature("required", Feature::MUST_UNDERSTAND));
  expect(integration::check(store, Access::READ, node).wait(wait) == BucketError::UNKNOWN_FEATURE,
      "required feature on the next page was missed");
  expect(integration::check(store, Access::HASHED_OBJECT, node).wait(wait) == BucketError::UNKNOWN_FEATURE,
      "hashed reader skipped an unknown required feature");
  client.pageSize = 2;
  client.featurePages = 0;
  expect(integration::check(store, Access::READ, node).wait(wait) == BucketError::UNKNOWN_FEATURE &&
      client.featurePages == 1, "missed a mandatory feature after an optional one on the same page");
  MemberFeatures capable{"node", first, {"required", "optional"}};
  expect(!integration::check(store, Access::REWRITE, capable).wait(wait), "known features rejected");
  objects[requiredKey] = encodeFeature({"required", Feature::MUST_UNDERSTAND, integration::FORMAT + 1});
  expect(integration::check(store, Access::READ, capable).wait(wait) == BucketError::FORMAT,
      "accepted a known feature with a different format");
  objects[requiredKey] = objects[optionalKey];
  fails(integration::check(store, Access::READ, capable), wait);
  objects[requiredKey] = "broken";
  fails(integration::check(store, Access::READ, capable), wait);
  expect(client.writes.size() == 1, "feature checks wrote to the bucket");
}

void invalidFeatureKey(kj::WaitScope& wait) {
  struct ClientWithInvalidKey: Client {
    bool fetched = false;
    kj::Promise<ObjectResponse> get(std::string name) {
      if (!parseKey(name)) fetched = true;
      return Client::get(std::move(name));
    }
  };
  Objects objects{{markerKey, encodeBucket({integration::FORMAT, first})},
      {featuresPrefix() + "invalid/key", encodeFeature(feature("optional", Feature::MAY_IGNORE))}};
  ClientWithInvalidKey client{{objects}};
  integration::SetupStore<ClientWithInvalidKey> store(client);
  fails(integration::check(store, Access::READ, node), wait);
  expect(!client.fetched && !store.localClusterId(), "fetched an invalid key or pinned after rejection");
}

void incompleteFeatures(kj::WaitScope& wait) {
  enum Fault { LIST, UNAVAILABLE, GONE };
  struct Unavailable: Client {
    Fault fault;
    unsigned laterLists = 0, gets = 0;
    kj::Promise<ObjectListingPage> listPage(std::string prefix, uint32_t limit, std::string token) {
      if (!token.empty()) {
        ++laterLists;
        if (fault == LIST) failStorage("feature LIST failed");
      }
      return Client::listPage(std::move(prefix), limit, std::move(token));
    }
    kj::Promise<ObjectResponse> get(std::string name) {
      if (name != requiredKey) return Client::get(std::move(name));
      ++gets;
      if (fault == GONE) return ObjectResponse{404, "<Error><Code>NoSuchKey</Code></Error>"};
      return ObjectResponse{503, {}};
    }
  };
  Objects objects{{markerKey, encodeBucket({integration::FORMAT, first})},
      {optionalKey, encodeFeature(feature("optional", Feature::MAY_IGNORE))},
      {requiredKey, encodeFeature(feature("required", Feature::MUST_UNDERSTAND))}};
  for (auto fault: {LIST, UNAVAILABLE, GONE}) {
    Unavailable client{{objects}, fault};
    integration::SetupStore<Unavailable> store(client);
    storageFailure(integration::check(store, Access::READ, node), wait);
    expect(client.laterLists == 1 && client.gets == (fault == LIST ? 0u : 1u) && !store.localClusterId(),
        "partial feature check advanced, retried or pinned");
  }
}

void listingLimits(kj::WaitScope& wait) {
  Objects objects{{markerKey, encodeBucket({integration::FORMAT, first})}};
  for (unsigned i = 1000; i <= 2000; ++i) {
    auto name = "field-" + std::to_string(i);
    objects[key(FeatureKey{name})] = encodeFeature(feature(name, Feature::MAY_IGNORE));
  }
  Client client{objects};
  client.pageSize = 1000;
  SetupStore store(client);
  unsigned visited = 0;
  store.visitFeatures([&](const Feature& f) {
    expect(f.name == "field-" + std::to_string(1000 + visited++), "skipped or repeated a feature");
  }).wait(wait);
  expect(visited == 1001 && client.featurePages == 2, "wrong feature page boundary");

  // Empty pages exercise the same continuation budget without materializing
  // up to 100 million objects.
  struct LongListing: Client {
    unsigned last;
    kj::Promise<ObjectListingPage> listPage(std::string prefix, uint32_t, std::string token) {
      expect(prefix == featuresPrefix() && token == (featurePages ? std::to_string(featurePages) : ""),
          "wrong continuation");
      ObjectListingPage page;
      if (++featurePages < last) page.nextToken = std::to_string(featurePages);
      return page;
    }
  };
  for (unsigned last: {100000u, 100001u}) {
    LongListing paged{{objects}, last};
    integration::SetupStore<LongListing> reader(paged);
    auto check = integration::check(reader, Access::READ, node);
    if (last == 100000) expect(!check.wait(wait), "rejected the last permitted page");
    else storageFailure(kj::mv(check), wait);
    expect(paged.featurePages == 100000 && reader.localClusterId().has_value() == (last == 100000),
        "exceeded the page limit or pinned an unfinished scan");
  }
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
      expect(prefix == featuresPrefix(), "wrong streaming prefix");
      page.objects.push_back({key(FeatureKey{std::format("field-{:05}", ++pages)})});
      if (pages < 10000) page.nextToken = std::to_string(pages);
      return page;
    }
    kj::Promise<ObjectResponse> get(std::string name) {
      auto parsed = parseKey(name);
      if (!parsed || !std::holds_alternative<FeatureKey>(*parsed)) return Client::get(std::move(name));
      auto& field = std::get<FeatureKey>(*parsed).name;
      auto kind = field == "field-10000" ? Feature::MUST_UNDERSTAND : Feature::MAY_IGNORE;
      return ObjectResponse{200, encodeFeature(feature(field, kind))};
    }
  };
  Objects objects{{markerKey, encodeBucket({integration::FORMAT, first})}};
  Registry registry{{objects}};
  integration::SetupStore<Registry> store(registry);
  std::string previous;
  store.visitFeatures([&](const Feature& f) {
    expect(f.name > previous && f.name == std::format("field-{:05}", ++registry.visited),
        "feature order changed");
    previous = f.name;
  }).wait(wait);
  expect(registry.visited == 10000, "incomplete feature scan");
  auto earlier = registry.get(key(FeatureKey{"field-00009"})).wait(wait);
  auto record = decodeFeature(earlier.bytes);
  expect(record && record->name == "field-00009" && record->kind == Feature::MAY_IGNORE,
      "feature body followed the listing cursor instead of the requested key");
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
      expect(prefix == featuresPrefix(), "wrong feature prefix");
      requests.push_back(token);
      ObjectListingPage page;
      if (requests.size() == 1) page.nextToken = "A";
      if (requests.size() == 2) page.nextToken = "B";
      if (requests.size() == 3) {
        if (cycle) page.nextToken = "A";
        if (includeEntry) page.objects.push_back({requiredKey});
      }
      return page;
    }
    kj::Promise<ObjectResponse> get(std::string name) {
      auto parsed = parseKey(name);
      if (parsed && std::holds_alternative<FeatureKey>(*parsed)) ++reads;
      return Client::get(std::move(name));
    }
  };

  Objects objects{{markerKey, encodeBucket({integration::FORMAT, first})},
      {requiredKey, encodeFeature(feature("required", Feature::MUST_UNDERSTAND))}};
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
// R starts a reader. If it starts before delivery (e.g. ABRaLb), recheck
// that same reader after each create reaches the store.
// X is a late legacy PUT after at least one conditional create was sent.
// A dispatched create can still win after X. No reader may use that win.
void races(kj::WaitScope& wait, std::string legacy = {}) {
  std::string order = legacy.empty() ? "ABLRab" : "ABLRXab";
  bool sawEarlyReader = false;
  do {
    auto at = [&](char event) { return order.find(event); };
    if (at('A') > at('a') || at('B') > at('b')) continue;
    auto delivery = [&](char start, char finish) {
      return at(start) < at('X') ? at(finish) : std::string::npos;
    };
    auto a = delivery('A', 'a'), b = delivery('B', 'b');
    if (std::min(a, b) > at('L')) continue;
    auto winner = a < b ? 0 : 1;
    Objects objects;
    Client clients[] = {{objects}, {objects}};
    Client fresh{objects};
    SetupStore reader(fresh);
    Exclusion exclusion(objects);
    SetupStore stores[] = {SetupStore(clients[0], exclusion), SetupStore(clients[1], exclusion)};
    const MemberFeatures members[] = {tool, rival};
    unsigned observations = 0;
    auto observe = [&] {
      ++observations;
      auto result = integration::check(reader, Access::READ, members[winner]).wait(wait);
      if (objects.contains(legacy)) {
        expect(result.has_value(), "running reader ignored a late legacy marker");
      } else if (objects.empty()) {
        expect(result == BucketError::MISSING && !reader.localClusterId(), "reader pinned before delivery");
      } else {
        expect(!result && reader.localClusterId() == members[winner].clusterId, "reader missed the winner");
        expect(integration::check(reader, Access::READ, members[1 - winner]).wait(wait).has_value(),
            "reader adopted the loser");
      }
      expect(fresh.writes.empty(), "reader tried to write");
    };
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
          expect(!calls[i]->poll(wait) && objects.contains(markerKey), "winner did not lose its reply");
        } else {
          expect(calls[i]->wait(wait) == BucketError::NONEMPTY, "loser adopted the winner");
        }
        if (at('R') < at(event)) observe();
      } else if (event == 'X') {
        objects.emplace(legacy, "old");
        if (at('R') < at('X')) observe();
      } else if (event == 'R') {
        observe();
      } else {
        calls[winner].reset();
        Client recovery{objects};
        SetupStore retry(recovery);
        auto error = integration::check(retry, Access::REWRITE, members[winner]).wait(wait);
        expect(error.has_value() == objects.contains(legacy), "wrong recovery after a lost reply");
        expect(integration::check(retry, Access::REWRITE, members[1 - winner]).wait(wait).has_value(),
            "wrong id restarted");
        expect(recovery.writes.empty(), "lost reply triggered a second write");
      }
    }
    if (order == "ABRaLb") {
      expect(observations == 3 && reader.localClusterId() == first, "early reader did not recheck both writes");
      sawEarlyReader = true;
    }
    Objects expected{{markerKey, encodeBucket({integration::FORMAT, members[winner].clusterId})}};
    if (!legacy.empty()) expected.emplace(legacy, "old");
    expect(objects == expected, "changed the winning or legacy marker");
    for (const auto& client: clients) {
      expect(client.writes.size() <= 1, "repeated setup write");
      for (const auto& name: client.writes) expect(name == markerKey, "unexpected setup key");
    }
  } while (std::next_permutation(order.begin(), order.end()));
  if (legacy.empty()) expect(sawEarlyReader, "omitted ABRaLb");
}
}  // namespace

int main() {
#ifdef COWORKERD_TEST_REAL_MARKER
  auto io = kj::setupAsyncIo();
  auto& wait = io.waitScope;
  disappearingBucket(io);
  lostAnswer(wait);
  hashedExtensions(wait);
#else
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
#endif
  fresh(wait);
  refuse(wait);
  writeErrors(wait);
  prefixPages(wait);
  competingCreates(wait);
  exclusiveSetup(wait);
  cancelledSetup(wait);
  lateChanges(wait);
  invalidFeatureKey(wait);
  incompleteFeatures(wait);
  listingLimits(wait);
  cancelVisitor(wait);
  streamFeatures(wait);
  featureCursors(wait);
  races(wait);
  races(wait, key(Marker::LEGACY_CLUSTER));
  races(wait, key(Marker::LEGACY_ROOT));
}
