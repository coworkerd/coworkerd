#pragma once

#include "bucket-writer.h"

#include <kj/io.h>

#include <filesystem>
#include <ostream>

namespace coworkerd::control {

// An operator reserves a new bucket through settlement of all setup
// attempts. The local file remembers what was sent. It cannot fence a
// different process or turn a negative read into a settled write.
class SetupProposal {
public:
  SetupProposal(const std::optional<std::filesystem::path>& path, std::ostream& recovery);
  KJ_DISALLOW_COPY_AND_MOVE(SetupProposal);

  const state::Bucket& bucket() const { return proposed; }
  bool dispatched() const { return sent; }
  void beforeDispatch();

private:
  kj::AutoCloseFd file;
  state::Bucket proposed{};
  bool sent = false;
};

// Constructed only by the explicit init command. Keep the setup capability
// on this fixed target, separate from all ordinary clients and writers.
template <typename Objects>
class ToolInit final: private state::integration::SetupExclusion<ToolInit<Objects>> {
public:
  ToolInit(Objects& objects, SetupProposal& proposal): objects(objects), proposal(proposal) {}
  KJ_DISALLOW_COPY_AND_MOVE(ToolInit);

  kj::Promise<void> run(uint64_t cleanupGraceMs, bool enableRecovery = false) {
    KJ_REQUIRE(!started, "setup invocation already used");
    started = true;
    auto expected = proposal.bucket();
    state::MemberFeatures tool{state::newChangeWriter().writer, expected.clusterId,
        {state::RECOVERY_FEATURE}, state::MemberFeatures::TOOL};
    if (proposal.dispatched()) {
      state::integration::SetupStore reader(objects);
      auto error = co_await state::integration::check(reader, state::Access::REWRITE, tool);
      KJ_REQUIRE(!error, "cannot confirm the original bucket proposal");
    } else {
      // An unmarked bucket containing old object data is not fresh.
      ListingProgress progress;
      std::string token;
      do {
        auto page = co_await objects.listPage("do/", 1, std::move(token));
        progress.advance(page.nextToken);
        KJ_REQUIRE(page.objects.empty() && page.commonPrefixes.empty(), "existing object data in setup bucket");
        token = std::move(page.nextToken);
      } while (!token.empty());
      state::integration::SetupStore<ToolInit> markers(*this, *this);
      auto error = co_await state::integration::setup(markers, tool);
      KJ_REQUIRE(!error, "fresh setup requires an empty cluster prefix and a compatible bucket");
    }
    KJ_REQUIRE(proposal.dispatched(), "missing setup dispatch");
    // Under the same setup exclusion, require every future writer to
    // record intents. A lost reply resumes from the immutable feature.
    state::Feature feature{state::RECOVERY_FEATURE, state::Feature::MAY_IGNORE, expected.format};
    auto name = state::key(state::FeatureKey{feature.name});
    auto current = co_await objects.get(name);
    if (current.status == 404 && objectErrorCode(current.bytes) == "NoSuchKey") {
      // Compose repeats init on every start. Never fence out existing
      // writers on such a restart. Upgrading an initialized cluster is
      // an explicit operation under the same setup exclusion.
      auto registration = co_await state::readTenantRecord(objects, state::TenantIdKey{"default", false},
          state::decodeTenantRegistration);
      if (!registration || enableRecovery) {
        auto result = co_await objects.createOnce(name, state::encodeFeature(feature));
        requireStorage(result.created || result.status == 412, "change recovery setup unresolved");
        current = co_await objects.get(name);
        requireStorage(current.status == 200, "change recovery setup unconfirmed");
      }
    } else {
      requireStorage(current.status == 200, "cannot inspect change recovery feature");
    }
    if (current.status == 200) {
      requireStorage(state::decodeFeature(current.bytes) == feature, "incompatible change recovery feature");
    }
    BucketWriter<Objects> writer(objects, expected, tool, {"*", {}, cleanupGraceMs,
        state::ManifestLimits{}.encodedBytes, [&] { return heldFor(*this); },
        [](state::NamespaceRegistration) -> kj::Promise<void> { KJ_UNREACHABLE; }});
    co_await writer.check();
    co_await writer.initializeSystemTenant();
  }

private:
  friend class state::integration::SetupStore<ToolInit>;
  Objects& objects;
  SetupProposal& proposal;
  bool started = false;

  bool heldFor(const ToolInit& target) const override { return started && &target == this; }
  auto listPage(std::string prefix, uint32_t limit, std::string cursor) {
    return objects.listPage(std::move(prefix), limit, std::move(cursor));
  }
  auto get(std::string name) { return objects.get(std::move(name)); }
  auto createOnce(std::string name, std::string bytes) {
    KJ_REQUIRE(name == state::key(state::Marker::BUCKET) && bytes == state::encodeBucket(proposal.bucket()),
        "setup dispatched a different proposal");
    proposal.beforeDispatch();
    return objects.createOnce(std::move(name), std::move(bytes));
  }
};

}  // namespace coworkerd::control
