#pragma once

#include "json.h"
#include "object-state.h"
#include "state/fresh-bucket.h"

#include <kj/debug.h>

#include <unistd.h>

#include <algorithm>

namespace coworkerd::control {

// The registration of an admitted writer: what it says of itself, then its
// member record (docs/bucket-format.md §11).
inline std::string controlRegistration(const ControlPlaneRecord& record, const state::MemberFeatures& member) {
  auto bytes = controlPlaneRecordJson(record);
  bytes.pop_back();
  bytes += ",\"clusterId\":" + json::quote(member.clusterId) +
      ",\"role\":\"control-plane\",\"memberId\":" + json::quote(member.memberId) + ",\"knownFeatures\":[";
  for (const auto& feature: member.known) {
    if (bytes.back() != '[') bytes += ',';
    bytes += json::quote(feature);
  }
  return bytes + "]}";
}

// The commands that write to the bucket themselves renew nothing. They share
// one registration without an address and leave it behind. It has a new count
// when a command begins to write and after each of its notices, so that the
// nodes read the notices. It falls silent like that of a control plane that
// ended, and then they verify their tenants, too.
template <typename Objects>
kj::Promise<void> countToolNotice(Objects& objects, std::string clusterId, uint64_t nowUnixMs) {
  static uint64_t last = 0;
  last = std::max(last + 1, nowUnixMs * 1000 + ::getpid() % 1000);
  state::MemberFeatures member{"tool", std::move(clusterId), {}, state::MemberFeatures::CONTROL_PLANE};
  auto bytes = controlRegistration({"tool", {}, ChangeCount{last}}, member);
  auto response = co_await objects.put(state::key(state::ControlPlaneKey{member.memberId}), std::move(bytes));
  requireStorage(response.status == 200, "tool registration failed");
}

// One control process, a fresh random member id per start and one fixed
// object client. No 0.7 command can register a feature, including while a
// cancelled publication settles. Adding such a command requires an
// exclusion shared with admission through settlement (§11).
template <typename Objects>
class ControlAdmission final: private state::MemberAdmission {
public:
  ControlAdmission(Objects& objects, state::MemberFeatures local, ControlPlaneRecord addresses)
      : objects(objects), markers(objects), local(std::move(local)),
        name(state::key(state::ControlPlaneKey{this->local.memberId})), record(std::move(addresses)) {
    record.changes = ChangeCount{};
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

  // A change notice is in the bucket. The registration says so with the next
  // refresh(), and the nodes see it in their listing of the members.
  void published() {
    ++record.changes->published;
    if (wake) (*wake)->fulfill();
  }
  // An edit ended without a confirmed notice, whatever became of it.
  void abandoned() {
    ++record.changes->abandoned;
    if (wake) (*wake)->fulfill();
  }
  // Until one of them was called since the last refresh() began.
  kj::Promise<void> behind() {
    if (written != *record.changes) return kj::READY_NOW;
    auto pair = kj::newPromiseAndFulfiller<void>();
    wake = std::make_shared<kj::Own<kj::PromiseFulfiller<void>>>(kj::mv(pair.fulfiller));
    return kj::mv(pair.promise);
  }

  // Run before serving and on each address renewal. The bucket is checked
  // the first time only. Only self-created bytes are refreshed. Scoped edits
  // have their own REWRITE check and require the writer guarantee of §2 in
  // addition to active().
  kj::Promise<void> refresh() {
    KJ_REQUIRE(!busy && !stopped, "control admission unavailable");
    busy = true;
    KJ_DEFER(busy = false);
    try {
      if (admitted) {
        const auto counted = *record.changes;
        auto response = co_await objects.put(name, body());
        requireStorage(response.status == 200 && response.bytes.empty(), "control renewal failed");
        KJ_REQUIRE(!stopped, "control admission stopped");
        written = counted;
        co_return;
      }
      if (!prepared) {
        auto error = co_await state::checkBucket(markers, state::integration::FORMAT,
            std::nullopt, state::Access::READ, local);
        KJ_REQUIRE(!error && !stopped, "cannot join control bucket");
        local.clusterId = *markers.localClusterId();
        KJ_REQUIRE(parseControlPlaneRecord(body()).has_value(), "invalid control advertisement");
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
  ControlPlaneRecord record;
  ChangeCount written;
  std::shared_ptr<kj::Own<kj::PromiseFulfiller<void>>> wake;
  bool busy = false, stopped = false, prepared = false, admitted = false;

  std::string body() const { return controlRegistration(record, local); }

  bool heldFor(const state::MarkerStore& store, const state::Bucket& expected,
      const state::MemberFeatures& member) const override {
    return busy && !stopped && &store == &markers && expected.format == state::integration::FORMAT &&
        state::sameCluster(expected, local) && member == local;
  }

  kj::Promise<void> publish(state::Bucket expected, state::MemberFeatures member) override {
    KJ_REQUIRE(heldFor(markers, expected, member), "control publication stopped");
    const auto counted = *record.changes;
    const auto bytes = body();
    // A cancelled or unresolved first publication cannot turn a later
    // invocation into an unconditional overwrite of somebody else's key.
    bool confirmed = false;
    KJ_DEFER(if (!confirmed) stop());
    try {
      auto result = co_await objects.createOnce(name, bytes);
      KJ_REQUIRE(result.created, "control registration already in use");
      confirmed = true;
      written = counted;
      co_return;
    } catch (const kj::Exception& error) {
      if (!isWriteOutcomeUnknown(error)) throw;
    }
    auto reply = co_await objects.get(name);
    KJ_REQUIRE(reply.status == 200 && reply.bytes == bytes, "control registration unconfirmed");
    confirmed = true;
    written = counted;
  }
};

}  // namespace coworkerd::control
