#pragma once

#include "json.h"
#include "object-state.h"
#include "state/fresh-bucket.h"

#include <kj/debug.h>

namespace coworkerd::control {

// One control process, a fresh random member id per start and one fixed
// object client. No 0.7 command can register a feature, including while a
// cancelled publication settles. Adding such a command requires an
// exclusion shared with admission through settlement (§11).
template <typename Objects>
class ControlAdmission final: private state::MemberAdmission {
public:
  ControlAdmission(Objects& objects, state::MemberFeatures local, ControlPlaneRecord addresses)
      : objects(objects), markers(objects), local(std::move(local)),
        name(state::key(state::ControlPlaneKey{this->local.memberId})),
        bytes(controlPlaneRecordJson(addresses)) {
    KJ_REQUIRE(this->local.role == state::MemberFeatures::CONTROL_PLANE, "expected a control plane");
    for (const auto& feature: this->local.known) (void)state::key(state::FeatureKey{feature});
  }
  KJ_DISALLOW_COPY_AND_MOVE(ControlAdmission);

  bool active() const { return admitted && !stopped; }
  bool isStopped() const { return stopped; }
  void stop() { stopped = true; }
  const std::string& registrationKey() const { return name; }
  const state::MemberFeatures& member() const {
    KJ_REQUIRE(active(), "control plane not admitted");
    return local;
  }
  state::Bucket bucket() const { return {state::integration::FORMAT, member().clusterId}; }

  // Run before serving and on each address renewal. Only self-created
  // bytes are refreshed. Scoped edits have their own REWRITE check and
  // require the writer guarantee of §2 in addition to active().
  kj::Promise<void> refresh() {
    KJ_REQUIRE(!busy && !stopped, "control admission unavailable");
    busy = true;
    KJ_DEFER(busy = false);
    try {
      if (!prepared) {
        auto error = co_await state::checkBucket(markers, state::integration::FORMAT,
            std::nullopt, state::Access::READ, local);
        KJ_REQUIRE(!error && !stopped, "cannot join control bucket");
        local.clusterId = *markers.localClusterId();
        bytes.pop_back();
        bytes += ",\"clusterId\":" + json::quote(local.clusterId) +
            ",\"role\":\"control-plane\",\"memberId\":" + json::quote(local.memberId) + ",\"knownFeatures\":[";
        for (const auto& feature: local.known) {
          if (bytes.back() != '[') bytes += ',';
          bytes += json::quote(feature);
        }
        bytes += "]}";
        KJ_REQUIRE(parseControlPlaneRecord(bytes).has_value(), "invalid control advertisement");
        prepared = true;
      }
      state::Bucket expected{state::integration::FORMAT, local.clusterId};
      auto error = co_await state::admitMember(markers, *this, expected, local);
      KJ_REQUIRE(!error && !stopped, "control admission failed");
      admitted = true;
    } catch (const kj::Exception& error) {
      if (!isStorageFailure(error)) stop();
      throw;
    }
  }

  // Stop serving and cancel the renewal loop before withdrawal. Never
  // remove a record on the strength of a previous bucket check.
  kj::Promise<void> withdraw() {
    KJ_REQUIRE(!busy, "pending control registration");
    const bool remove = active();
    stop();
    if (!remove) co_return;
    auto error = co_await state::integration::check(markers, state::Access::READ, local);
    KJ_REQUIRE(!error, "cannot withdraw in another bucket");
    auto result = co_await objects.remove(name);
    requireStorage(((result.status == 200 || result.status == 204) && result.bytes.empty()) ||
        (result.status == 404 && objectErrorCode(result.bytes) == "NoSuchKey"), "control withdrawal failed");
  }

private:
  Objects& objects;
  state::integration::SetupStore<Objects> markers;
  state::MemberFeatures local;
  const std::string name;
  std::string bytes;
  bool busy = false, stopped = false, prepared = false, admitted = false;

  bool heldFor(const state::MarkerStore& store, const state::Bucket& expected,
      const state::MemberFeatures& member) const override {
    return busy && !stopped && &store == &markers && expected.format == state::integration::FORMAT &&
        state::sameCluster(expected, local) && member == local;
  }

  kj::Promise<void> publish(state::Bucket expected, state::MemberFeatures member) override {
    KJ_REQUIRE(heldFor(markers, expected, member), "control publication stopped");
    if (admitted) {
      auto response = co_await objects.put(name, bytes);
      requireStorage(response.status == 200 && response.bytes.empty(), "control renewal failed");
      co_return;
    }
    // A cancelled or unresolved first publication cannot turn a later
    // invocation into an unconditional overwrite of somebody else's key.
    bool confirmed = false;
    KJ_DEFER(if (!confirmed) stop());
    try {
      auto result = co_await objects.createOnce(name, bytes);
      KJ_REQUIRE(result.created, "control registration already in use");
      confirmed = true;
      co_return;
    } catch (const kj::Exception& error) {
      if (!isWriteOutcomeUnknown(error)) throw;
    }
    auto reply = co_await objects.get(name);
    KJ_REQUIRE(reply.status == 200 && reply.bytes == bytes, "control registration unconfirmed");
    confirmed = true;
  }
};

}  // namespace coworkerd::control
