#include "control-admission.h"
#include "bucket-test-support.h"
#include "bucket-writer.h"

template class coworkerd::control::ControlAdmission<coworkerd::ObjectStore>;

namespace {
using namespace coworkerd;
using namespace coworkerd::state;
using namespace coworkerd::control;
using namespace coworkerd::control::fixture;

const auto marker = key(Marker::BUCKET);
const auto address = ControlPlaneRecord{"host:1", {"entry.test", "::1"}};
const auto id = std::string(32, 'a');
const auto name = controlPlaneRegistrationKey(id);
const MemberFeatures local{id, {}, {"known", "other"}, MemberFeatures::CONTROL_PLANE};
const Feature feature{"next", Feature::MUST_UNDERSTAND, integration::FORMAT};
using Admission = ControlAdmission<Objects>;

void joins(kj::WaitScope& wait) {
  Objects o(MemberFeatures::CONTROL_PLANE);
  o.data[marker] = encodeBucket(o.marker);
  o.data[key(FeatureKey{"known"})] = encodeFeature({"known", Feature::MUST_UNDERSTAND, integration::FORMAT});
  o.data[key(FeatureKey{"next"})] = encodeFeature({"next", Feature::MAY_IGNORE, integration::FORMAT});
  Admission api(o, local, address);
  check(!api.active() && kj::runCatchingExceptions([&] { api.member(); }) != kj::none, "early admission");
  o.afterCreate = [&](auto k) { check(k == name && !api.active(), "early publication"); };
  api.refresh().wait(wait);
  auto expected = local;
  expected.clusterId = o.marker.clusterId;
  check(api.active() && api.member() == expected && api.bucket() == o.marker, "lost verified identity");
  auto body = o.data.at(name);
  auto record = parseControlPlaneRecord(body);
  check(record && record->instance == "host:1" && record->addresses == std::vector<std::string>{"entry.test", "[::1]"},
      "ordinary address reader");
  check(body == R"({"instance":"host:1","addresses":["entry.test","::1"],"changes":"0","abandoned":"0","clusterId":")" + o.marker.clusterId +
      R"(","role":"control-plane","memberId":")" + id + R"(","knownFeatures":["known","other"]})", "wrong identity");
  auto extended = parseControlPlaneRecord(body.substr(0, body.size() - 1) + R"(,"future":{"enabled":true}})");
  check(extended && extended->instance == record->instance && extended->addresses == record->addresses,
      "unknown member field hid the address");
  check(api.registrationKey() == name && o.count("list " + featuresPrefix()) == 2 &&
      o.count("write " + name) == 1 && o.data.size() == 4, "startup and admission rounds");
  // Joining as a reader does not entitle an old writer to erase a field.
  BucketWriter<Objects> writer(o, api.bucket(), api.member(), {"entry.test", {}, 5000, ManifestLimits{}.encodedBytes,
      [&] { return api.active() && o.writerAllowed; }, [](Record) -> kj::Promise<void> { KJ_UNREACHABLE; }});
  writer.check().wait(wait);
  TenantRegistrationRequest create;
  create.identity = {"a", "East"};
  failed(wait, writer.create(create));
  check(!writer.isStopped() && o.data.size() == 4, "optional extension changed on rewrite");
  unsigned renewals = 0;
  o.afterPut = [&](auto k) { check(k == name && o.data.at(k) == body, "renewal changed bytes"); ++renewals; };
  api.refresh().wait(wait);
  check(renewals == 1, "missing renewal");
  // A renewal is one PUT. Every edit checks the bucket itself.
  const auto gets = o.count("get " + marker), lists = o.count("list " + featuresPrefix());
  api.refresh().wait(wait);
  check(renewals == 2 && o.count("get " + marker) == gets && o.count("list " + featuresPrefix()) == lists,
      "a renewal read the bucket");
  o.data[key(FeatureKey{"next"})] = encodeFeature(feature);
  failed(wait, writer.create(create));
  check(o.data.size() == 4 && writer.isStopped(), "an edit passed over a required feature");
}

// What the nodes read of the change notices: how many there are, and how many
// edits ended without one. A renewal goes out when that has changed.
void counts(kj::WaitScope& wait) {
  Objects o(MemberFeatures::CONTROL_PLANE);
  o.data[marker] = encodeBucket(o.marker);
  Admission api(o, local, address);
  auto told = [&] { return parseControlPlaneRecord(o.data.at(name))->changes.value(); };
  api.refresh().wait(wait);
  check(told() == ChangeCount{} && !api.behind().poll(wait), "a fresh registration");
  auto news = api.behind();
  check(!news.poll(wait), "news without a notice");
  api.published();
  check(news.poll(wait) && api.behind().poll(wait) && told() == ChangeCount{}, "a notice woke nobody");
  // Published while the renewal is under way: that needs another one.
  o.afterPut = [&](auto) { o.afterPut = {}; api.published(); };
  api.refresh().wait(wait);
  check(told() == ChangeCount{1} && api.behind().poll(wait), "a notice during a renewal was taken as told");
  api.refresh().wait(wait);
  check(told() == ChangeCount{2} && !api.behind().poll(wait), "a renewal told the wrong count");
  api.abandoned();
  check(api.behind().poll(wait), "an abandoned edit woke nobody");
  api.refresh().wait(wait);
  check(told() == ChangeCount{2, 1} && !api.behind().poll(wait), "an abandoned edit was not told");

  // Only an edit that ends without its notice counts as abandoned.
  BucketWriter<Objects> writer(o, api.bucket(), api.member(), {"entry.test", {}, 5000, ManifestLimits{}.encodedBytes,
      [&] { return api.active(); }, [](Record) -> kj::Promise<void> { KJ_UNREACHABLE; }, nullptr,
      [&]() -> kj::Promise<void> { api.published(); return kj::READY_NOW; }, [&] { api.abandoned(); }});
  writer.check().wait(wait);
  TenantRegistrationRequest create;
  create.identity = {"a", "East"};
  writer.create(create).wait(wait);
  api.refresh().wait(wait);
  check(told() == ChangeCount{3, 1}, "an edit with its notice");
  create.identity = {"b", "West"};
  o.beforeCreate = [&](auto k) { if (k.starts_with(changesPrefix())) failStorage("no notice"); };
  failed(wait, writer.create(create));
  o.beforeCreate = {};
  api.refresh().wait(wait);
  check(told().abandoned == 2, "an edit without its notice was not told");
}

// The commands that write to the bucket themselves share one registration.
void tools(kj::WaitScope& wait) {
  Objects o(MemberFeatures::CONTROL_PLANE);
  o.data[marker] = encodeBucket(o.marker);
  const auto shared = controlPlaneRegistrationKey("tool");
  uint64_t last = 0;
  for (uint64_t now: {1000, 1000, 900, 2000}) {
    countToolNotice(o, o.marker.clusterId, now).wait(wait);
    auto record = parseControlPlaneRecord(o.data.at(shared));
    check(record && record->addresses.empty() && record->changes && record->changes->published > last,
        "a command left no new count");
    last = record->changes->published;
  }
  check(o.data.size() == 2, "a registration for each command");
}

void startup(kj::WaitScope& wait) {
  for (auto role: {MemberFeatures::TOOL, MemberFeatures::NODE, MemberFeatures::CONTROL_PLANE}) {
    Objects o(role);
    auto invalid = local;
    invalid.role = role;
    if (role == MemberFeatures::CONTROL_PLANE) invalid.known.insert("bad/name");
    check(kj::runCatchingExceptions([&] { Admission api(o, invalid, address); }) != kj::none, "invalid member");
  }
  for (const std::string reason: {"absent", "legacy", "foreign", "address", "taken", "changed", "feature", "stop"}) {
    Objects o(MemberFeatures::CONTROL_PLANE);
    if (reason != "absent") o.data[marker] = encodeBucket(o.marker);
    if (reason == "legacy") o.data[key(Marker::LEGACY_ROOT)] = "{}";
    if (reason == "taken") o.data[name] = "other";
    auto member = local;
    if (reason == "foreign") member.clusterId = newBucket(integration::FORMAT).clusterId;
    Admission api(o, member, reason == "address" ? ControlPlaneRecord{"", {}} : address);
    unsigned rounds = 0;
    o.listing = [&](std::string prefix, uint32_t, std::string) -> std::optional<ObjectListingPage> {
      check(prefix == featuresPrefix(), "unexpected list");
      if (++rounds == 2) {
        if (reason == "feature") o.data[key(FeatureKey{"next"})] = encodeFeature(feature);
        if (reason == "changed") o.data[marker] = encodeBucket(newBucket(integration::FORMAT));
        if (reason == "stop") api.stop();
      }
      return {};
    };
    failed(wait, api.refresh());
    check(!api.active() && api.isStopped(), "invalid admission");
    if (reason == "taken") check(o.data.at(name) == "other", "overwrote registration");
    else check(!o.data.contains(name), "published without admission");
  }
}

void replies(kj::WaitScope& wait) {
  for (const std::string reason: {"same", "missing", "different", "no-features", "unmarked", "stop"}) {
    Objects o(MemberFeatures::CONTROL_PLANE);
    o.data[marker] = encodeBucket(o.marker);
    Admission api(o, local, address);
    o.afterCreate = [&](auto k) {
      if (reason == "stop") { api.stop(); return; }
      if (reason == "missing") o.data.erase(k);
      if (reason == "different") o.data[k] += ' ';
      if (reason == "no-features") {
        // The address still works, but this cannot confirm our advertised capabilities.
        auto& bytes = o.data.at(k);
        bytes.erase(bytes.find(R"(,"knownFeatures":)"));
        bytes += '}';
      }
      auto lost = storageFailure(kj::Exception::Type::FAILED, kj::str("registration reply failed"));
      if (reason != "unmarked") markWriteOutcomeUnknown(lost);
      kj::throwFatalException(kj::mv(lost));
    };
    if (reason == "same") {
      api.refresh().wait(wait);
      check(api.active(), "lost registration reply");
    } else {
      failed(wait, api.refresh());
      check(api.isStopped() && !api.active(), "admitted after loss");
      failed(wait, api.refresh());
    }
    if (reason == "no-features") {
      auto record = parseControlPlaneRecord(o.data.at(name));
      check(record && record->instance == address.instance &&
          record->addresses == std::vector<std::string>{"entry.test", "[::1]"}, "address needs knownFeatures");
    }
    check(o.count("write " + name) == 1 && o.count("get " + name) ==
        (reason == "unmarked" || reason == "stop" ? 0 : 1), "wrong registration reconciliation");
  }
}

// Let the store install the create but keep the response outstanding.
struct Held {
  Objects store{MemberFeatures::CONTROL_PLANE};
  kj::Promise<ObjectResponse> get(std::string k) { return store.get(std::move(k)); }
  kj::Promise<ObjectListingPage> listPage(std::string prefix, uint32_t limit, std::string cursor) {
    return store.listPage(std::move(prefix), limit, std::move(cursor));
  }
  kj::Promise<CreateResult> createOnce(std::string k, std::string body) {
    co_await store.createOnce(std::move(k), std::move(body));
    co_await kj::Promise<void>(kj::NEVER_DONE);
    KJ_UNREACHABLE;
  }
  kj::Promise<ObjectResponse> put(std::string, std::string) { KJ_UNREACHABLE; }
  kj::Promise<ObjectResponse> remove(std::string k) { return store.remove(std::move(k)); }
};

void cancellation(kj::WaitScope& wait) {
  Held held;
  held.store.data[marker] = encodeBucket(held.store.marker);
  ControlAdmission api(held, local, address);
  {
    auto pending = api.refresh();
    check(!pending.poll(wait) && !api.active() && held.store.data.contains(name), "response not held");
    auto second = api.refresh();
    check(second.poll(wait), "simultaneous admission blocked");
    failed(wait, kj::mv(second));
    failed(wait, api.withdraw());
    check(!api.isStopped(), "reentry disturbed outstanding publication");
  }
  check(api.isStopped() && !api.active(), "cancelled registration reused");
  failed(wait, api.refresh());
  api.withdraw().wait(wait);
  check(held.store.data.contains(name) && held.store.count("write " + name) == 1, "cancelled create replayed");
}

void shutdown(kj::WaitScope& wait) {
  for (const std::string reason: {"normal", "replaced", "outage", "late", "failure"}) {
    Objects o(MemberFeatures::CONTROL_PLANE);
    o.data[marker] = encodeBucket(o.marker);
    auto member = local;
    member.known.clear();
    Admission api(o, member, address);
    api.refresh().wait(wait);
    check(o.data.at(name).ends_with(R"("knownFeatures":[]})"), "empty feature set");
    if (reason == "outage") {
      o.afterPut = [](auto) { failStorage("outage"); };
      failed(wait, api.refresh());
      check(api.active(), "transient error stopped member");
      o.afterPut = {};
      api.refresh().wait(wait);
    }
    if (reason == "late") {
      o.afterPut = [&](auto) { api.stop(); };
      failed(wait, api.refresh());
      check(!api.active(), "late renewal restored admission");
    }
    if (reason == "failure") o.removeReply = ObjectResponse{404, "<Error><Code>NoSuchBucket</Code></Error>"};
    if (reason == "replaced") o.data[marker] = encodeBucket(newBucket(integration::FORMAT));
    o.beforeDelete = [&](auto k) { check(k == name && !api.active(), "still admitted at withdrawal"); };
    if (reason == "replaced" || reason == "failure") failed(wait, api.withdraw());
    else api.withdraw().wait(wait);
    api.withdraw().wait(wait);
    check(o.count("remove " + name) == (reason == "late" || reason == "replaced" ? 0 : 1), "withdrawal count");
    failed(wait, api.refresh());
    check(api.isStopped() && !api.active(), "restart after withdrawal");
  }
}
}  // namespace

int main() {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  joins(wait);
  counts(wait);
  tools(wait);
  startup(wait);
  replies(wait);
  cancellation(wait);
  shutdown(wait);
}
