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
const auto id = std::string(32, 'a');
const auto name = key(ControlPlaneKey{id});
const MemberFeatures local{id, {}, {"known", "other"}, MemberFeatures::CONTROL_PLANE};
const Feature feature{"next", Feature::MUST_UNDERSTAND, integration::FORMAT};
using Admission = ControlAdmission<Objects>;

void joins(kj::WaitScope& wait) {
  Objects o(MemberFeatures::CONTROL_PLANE);
  o.data[marker] = encodeBucket(o.marker);
  o.data[key(FeatureKey{"known"})] = encodeFeature({"known", Feature::MUST_UNDERSTAND, integration::FORMAT});
  o.data[key(FeatureKey{"next"})] = encodeFeature({"next", Feature::MAY_IGNORE, integration::FORMAT});
  Admission api(o, local);
  check(!api.active() && kj::runCatchingExceptions([&] { api.member(); }) != kj::none, "early admission");
  const auto before = o.data;
  api.bind().wait(wait);
  auto expected = local;
  expected.clusterId = o.marker.clusterId;
  check(api.active() && api.member() == expected && api.bucket() == o.marker, "lost verified identity");
  check(o.count("list " + featuresPrefix()) == 1 && o.data == before, "admission wrote to the bucket");
  // Joining as a reader does not entitle an old writer to erase a field.
  BucketWriter<Objects> writer(o, api.bucket(), api.member(), {"entry.test", {}, 5000, ManifestLimits{}.encodedBytes,
      [&] { return api.active() && o.writerAllowed; }, [](Record) -> kj::Promise<void> { KJ_UNREACHABLE; }});
  writer.check().wait(wait);
  TenantRegistrationRequest create;
  create.identity = {"a", "East"};
  failed(wait, writer.create(create));
  check(!writer.isStopped() && o.data == before, "optional extension changed on rewrite");
  o.data[key(FeatureKey{"next"})] = encodeFeature(feature);
  failed(wait, writer.create(create));
  check(o.data.size() == 3 && writer.isStopped(), "an edit passed over a required feature");
}

void startup(kj::WaitScope& wait) {
  for (auto role: {MemberFeatures::TOOL, MemberFeatures::NODE, MemberFeatures::CONTROL_PLANE}) {
    Objects o(role);
    auto invalid = local;
    invalid.role = role;
    if (role == MemberFeatures::CONTROL_PLANE) invalid.known.insert("bad/name");
    check(kj::runCatchingExceptions([&] { Admission api(o, invalid); }) != kj::none, "invalid member");
  }
  for (const std::string reason: {"absent", "legacy", "foreign", "changed", "feature", "stop"}) {
    Objects o(MemberFeatures::CONTROL_PLANE);
    if (reason != "absent") o.data[marker] = encodeBucket(o.marker);
    if (reason == "legacy") o.data[key(Marker::LEGACY_ROOT)] = "{}";
    auto member = local;
    if (reason == "foreign") member.clusterId = newBucket(integration::FORMAT).clusterId;
    Admission api(o, member);
    unsigned rounds = 0;
    o.listing = [&](std::string prefix, uint32_t, std::string) -> std::optional<ObjectListingPage> {
      check(prefix == featuresPrefix(), "unexpected list");
      if (++rounds == 1) {
        if (reason == "feature") o.data[key(FeatureKey{"next"})] = encodeFeature(feature);
        if (reason == "changed") o.data[marker] = encodeBucket(newBucket(integration::FORMAT));
        if (reason == "stop") api.stop();
      }
      return {};
    };
    failed(wait, api.bind());
    check(!api.active() && api.isStopped(), "invalid admission");
    check(!o.data.contains(name), "published without admission");
  }
}

void cancellation(kj::WaitScope& wait) {
  Objects o(MemberFeatures::CONTROL_PLANE);
  o.data[marker] = encodeBucket(o.marker);
  Admission api(o, local);
  auto gate = kj::newPromiseAndFulfiller<void>();
  o.checkingFeatures = &gate.promise;
  {
    auto first = api.bind();
    check(!first.poll(wait) && !api.active(), "admitted before compatibility check");
  }
  api.bind().wait(wait);
  api.stop();
  check(!api.active() && api.isStopped() && o.data.size() == 1, "stop modified the bucket");
  failed(wait, api.bind());
}
}  // namespace

int main() {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  joins(wait);
  startup(wait);
  cancellation(wait);
}
