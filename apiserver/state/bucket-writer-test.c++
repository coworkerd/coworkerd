#include "bucket-writer.h"
#include "bucket-test-support.h"

template class coworkerd::control::BucketWriter<coworkerd::ObjectStore>;

namespace {
using namespace coworkerd;
using namespace coworkerd::state;
using namespace coworkerd::control;
using namespace coworkerd::control::fixture;
using Writer = BucketWriter<Objects>;

const auto markerName = key(Marker::BUCKET);

void seed(Objects& o, const std::string& id) {
  o.data[markerName] = encodeBucket(o.marker);
  o.data[key(TenantIdKey{id, false})] = encodeRegistration(TenantRegistration{id, 1});
  Manifest base{};
  base.tenantId = id;
  base.status = "active";
  base.deletion = "null";
  base.writer = writer;
  base.revision = 1;
  o.seed(base);
}

Revision update(const Manifest& base) {
  Revision result{base};
  result.manifest.note = "updated";
  return result;
}

Writer::Options options(Objects& o) {
  return {"entry.test", {}, 60000, ManifestLimits{}.encodedBytes, [&o] { return o.writerAllowed; },
      [](Record) -> kj::Promise<void> { KJ_UNREACHABLE; }};
}

void sequence(kj::WaitScope& wait) {
  Objects o(MemberFeatures::CONTROL_PLANE);
  seed(o, "a");
  seed(o, "aa");
  Writer api(o, o.marker, o.local, options(o));
  failed(wait, api.read("a"));
  failed(wait, api.publish("a", update));
  check(o.events.empty(), "used bucket before admission");
  api.check().wait(wait);
  check(api.read("a").wait(wait)->revision == 1 && !api.read("absent").wait(wait),
      "wrong initial tenant");
  o.events.clear();
  auto first = api.publish("a", update).wait(wait);
  check(first.change && first.change->sequence == 1 && first.change->writer == first.manifest.writer &&
      first.manifest == o.revision(2) && first.manifest.note == "updated" &&
      decodeCurrentHint(CurrentHint::TENANT, o.data.at(directory)) == 2, "wrong revision or position");
  auto second = api.publish("aa", update).wait(wait);
  check(second.change == ChangeKey{first.change->writer, 2} && second.manifest.tenantId == "aa" &&
      second.manifest.revision == 2 && !o.count("list " + changesPrefix()) && o.changes.empty(),
      "failed to reuse serial publisher or listed changes on request");
  // Read back from a separate node-side store with no publisher state.
  BucketChanges<Objects> source(o);
  PagedChangeStore changes(source, 1000);
  auto batch = advance(changes, {}, 8).wait(wait);
  check(batch.entryKeys == std::vector<ChangeKey>{*first.change, *second.change} &&
      batch.entries.size() == 2 && batch.entries[0].revisions == Cursor{{"a", 2}} &&
      batch.entries[1].revisions == Cursor{{"aa", 2}}, "reader missed the publication");
  check(api.read("aa").wait(wait) == second.manifest, "reader returned a different tenant");
  Writer restarted(o, o.marker, o.local, options(o));
  restarted.check().wait(wait);
  auto next = restarted.publish("a", update).wait(wait);
  check(next.change && next.change->sequence == 1 && next.change->writer != first.change->writer &&
      next.manifest.revision == 3, "restarted writer reused a position");
}

void claim(kj::WaitScope& wait) {
  Objects o(MemberFeatures::CONTROL_PLANE);
  seed(o, "a");
  Writer api(o, o.marker, o.local, options(o));
  api.check().wait(wait);
  auto result = api.publish("a", [](const Manifest& base) {
    auto edit = update(base);
    auto number = freshClaimNumber();
    edit.manifest.hostnames["shop.test"] = {number, 0};
    edit.claims.push_back({"shop.test", "a", number, 0});
    return edit;
  }).wait(wait);
  check(result.change && o.data.contains(key(HostnameKey{"shop.test", 1})), "claim did not commit");
  auto full = decodeChange(o.data.at(key(*result.change)));
  check(full && full->revisions == Cursor{{"a", 2}} &&
      full->claimedHostnames == std::vector<std::string>{"shop.test"}, "receipt named only the claim");
  unsigned notices = 0;
  for (const auto& [name, bytes]: o.data) {
    if (!name.starts_with(changesPrefix()) || name == key(*result.change)) continue;
    auto notice = decodeChange(bytes);
    check(notice && notice->revisions.empty() && notice->claimedHostnames == full->claimedHostnames &&
        std::get<ChangeKey>(*parseKey(name)).writer != result.change->writer, "unbound claim publisher");
    ++notices;
  }
  check(notices == 1, "missing independent first-claim invalidation");
}

void overlap(kj::WaitScope& wait) {
  Objects o(MemberFeatures::CONTROL_PLANE);
  seed(o, "a");
  seed(o, "b");
  Writer api(o, o.marker, o.local, options(o));
  api.check().wait(wait);
  auto gate = kj::newPromiseAndFulfiller<void>();
  o.publishing = &gate.promise;
  auto head = api.publish("a", update);
  check(!head.poll(wait) && !o.publishing && o.data.contains(directory), "early deployment receipt");
  auto other = api.publish("b", update);
  check(other.poll(wait), "blocked unrelated tenant");
  auto b = other.wait(wait);
  gate.fulfiller->fulfill();
  auto a = head.wait(wait);
  check(a.change && b.change && a.change->writer != b.change->writer &&
      a.change->sequence == 1 && b.change->sequence == 1, "overlapping publications shared a stream");

  auto lost = kj::newPromiseAndFulfiller<void>();
  o.publishing = &lost.promise;
  {
    auto abandoned = api.publish("a", update);
    check(!abandoned.poll(wait) && !o.publishing, "missing cancellation barrier");
  }
  auto cancelled = o.revision(3).writer;
  auto next = api.publish("a", update).wait(wait);
  check(next.change && next.change->writer != cancelled && next.manifest.revision == 4 &&
      o.count("write " + key(ChangeKey{cancelled, 2})) == 1, "resumed cancelled publication");
}

void fencing(kj::WaitScope& wait) {
  for (int fault: {0, 1, 2, 3, 4}) {
    Objects o(MemberFeatures::CONTROL_PLANE);
    seed(o, "a");
    Writer api(o, o.marker, o.local, options(o));
    api.check().wait(wait);
    o.afterPut = [&](auto k) {
      if (k != directory) return;
      if (fault == 0) o.writerAllowed = false;
      if (fault == 1) o.data[markerName] = encodeBucket(newBucket(integration::FORMAT));
      if (fault == 2) api.stop();
      if (fault >= 3) {
        Feature feature{"extra", fault == 3 ? Feature::MAY_IGNORE : Feature::MUST_UNDERSTAND, integration::FORMAT};
        o.data[key(FeatureKey{feature.name})] = encodeFeature(feature);
      }
    };
    failed(wait, api.publish("a", update));
    auto head = o.revision(2);
    check(!o.data.contains(key(ChangeKey{head.writer, 1})) && o.data.contains(directory),
        "notice escaped the final writer check");
    if (fault == 1 || fault == 2 || fault == 4) {
      check(api.isStopped(), "writer accepted a terminal mismatch");
      failed(wait, api.check());
      o.data[markerName] = encodeBucket(o.marker);
      failed(wait, api.check());
      failed(wait, api.read("a"));
    } else {
      check(!api.isStopped(), "transient write refusal stopped reads");
      api.check().wait(wait);
      check(api.read("a").wait(wait) == head, "read required rewrite authority");
      failed(wait, api.publish("a", update));
    }
    check(!o.data.contains(key(ManifestKey{"a", 3})), "replayed a fenced revision");
  }
}

void interruptions(kj::WaitScope& wait) {
  Objects o(MemberFeatures::CONTROL_PLANE);
  seed(o, "a");
  Writer api(o, o.marker, o.local, options(o));
  api.check().wait(wait);
  o.afterCreate = [&](auto name) {
    if (!name.starts_with(changesPrefix())) return;
    auto e = storageFailure(kj::Exception::Type::FAILED, kj::str("lost notice"));
    markWriteOutcomeUnknown(e);
    kj::throwFatalException(kj::mv(e));
  };
  auto done = api.publish("a", update).wait(wait);
  check(done.change && o.count("write " + key(*done.change)) == 1 && o.count("get " + key(*done.change)) == 1,
      "lost reply did not use exact notice");
  o.beforeRead = [&](auto name) {
    if (name.starts_with(changesPrefix())) failStorage("cannot read back");
  };
  failed(wait, api.publish("a", update));
  o.afterCreate = o.beforeRead = {};
  auto next = api.publish("a", update).wait(wait);
  check(next.change && next.change->writer != done.change->writer && next.manifest.revision == 4 &&
      o.count("write " + key(ChangeKey{done.change->writer, 2})) == 1, "recycled an uncertain stream");
  o.beforeRead = [&](auto name) { if (name == dead) api.stop(); };
  failed(wait, api.read("a"));
}

void recheck(kj::WaitScope& wait) {
  for (int fault: {0, 1, 2}) {
    Objects o(MemberFeatures::CONTROL_PLANE);
    seed(o, "a");
    Writer api(o, o.marker, o.local, options(o));
    api.check().wait(wait);
    if (fault == 0) o.data[markerName] = "{";
    if (fault == 1) o.data[markerName] = encodeBucket(newBucket(integration::FORMAT));
    if (fault == 2) o.beforeRead = [&](auto k) { if (k == markerName) failStorage("offline"); };
    if (fault == 1) {
      auto reads = o.count("get " + dead);
      failed(wait, api.read("a"));
      check(o.count("get " + dead) == reads, "read tenant in different cluster");
    } else {
      failed(wait, api.check());
    }
    o.data[markerName] = encodeBucket(o.marker);
    o.beforeRead = {};
    if (fault == 2) {
      api.check().wait(wait);
      check(api.read("a").wait(wait)->revision == 1, "transport error stopped the writer");
    } else {
      failed(wait, api.check());
      failed(wait, api.publish("a", update));
      check(!o.data.contains(key(ManifestKey{"a", 2})), "resumed an incompatible writer");
    }
  }
}

void admission(kj::WaitScope& wait) {
  Objects o(MemberFeatures::CONTROL_PLANE);
  seed(o, "default");
  for (int fault: {0, 1, 2, 3, 4}) {
    auto local = o.local;
    auto config = options(o);
    if (fault == 0) local.role = MemberFeatures::NODE;
    if (fault == 1) local.memberId.clear();
    if (fault == 2) local.clusterId = newBucket(integration::FORMAT).clusterId;
    if (fault == 3) config.canWrite = {};
    if (fault == 4) config.stopNamespace = {};
    auto error = kj::runCatchingExceptions([&] { Writer invalid(o, o.marker, local, config); });
    check(error != kj::none, "invalid writer configuration");
  }
  Writer api(o, o.marker, o.local, options(o));
  api.check().wait(wait);
  failed(wait, api.publish("default", update));
  auto toolId = o.local;
  toolId.role = MemberFeatures::TOOL;
  Writer tool(o, o.marker, toolId, options(o));
  tool.check().wait(wait);
  auto result = tool.publish("default", update).wait(wait);
  check(result.change && result.manifest.tenantId == "default" && result.manifest.revision == 2,
      "failed system deployment");
}
}  // namespace

int main() try {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  sequence(wait);
  claim(wait);
  overlap(wait);
  fencing(wait);
  interruptions(wait);
  recheck(wait);
  admission(wait);
  return 0;
} catch (const kj::Exception& e) {
  std::cerr << e.getDescription().cStr() << '\n';
  return 1;
} catch (const std::exception& e) {
  std::cerr << e.what() << '\n';
  return 1;
}
