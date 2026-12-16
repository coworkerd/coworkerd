#pragma once

#include "../data/shard-state.h"
#include "state/fresh-bucket.h"
#include "state/node-registration.h"

#include <kj/timer.h>
#include <exception>

namespace coworkerd::catalog {

// Owned outside a registration attempt. Exclude feature registration and
// hold the directory fence for the exact member until activation. begin()
// must durably reserve the request before it can be sent. Neither process
// exit nor cancellation settles a reservation. A negative read after a
// lost reply leaves the request outstanding. settled() accounts for the
// request only and does not release the caller's admission window.
template <typename Objects>
class RegistrationWindow {
public:
  virtual ~RegistrationWindow() = default;
  // Called by nodeAdmission under the history lock, before preparing
  // another candidate. A durable window may instead select the last
  // flushed tuple and return its original request for a fresh gate pass.
  virtual std::optional<std::string> prepare(const Objects&, int, const state::Bucket&,
      const state::MemberFeatures&, const MemberRecord&,
      std::span<const state::NodeRegistration>) { return {}; }
  virtual bool heldFor(const Objects&, const state::Bucket&, const state::MemberFeatures&,
      const state::NodeRegistration&) const = 0;
  virtual bool begin() = 0;
  virtual void settled() = 0;
};

// One candidate for NodeRegistrationGate::registerAndActivateEpoch.
// The gate prepares the directory before publishIfFenced and checks
// retirement, replacement and local activation after it returns true.
template <typename Objects>
class EpochPublisher final: public data::EpochPublisher, private state::MemberAdmission {
public:
  enum class Mode { CREATE, VERIFY, REPLAY };
  EpochPublisher(Objects& objects, RegistrationWindow<Objects>& window, state::Bucket expected,
      state::MemberFeatures local, const MemberRecord& record, kj::Timer& timer, uint32_t settleMs,
      std::function<void()> stop, Mode mode = Mode::CREATE, std::string replay = {})
      : objects(objects), window(window), expected(std::move(expected)), local(std::move(local)),
        identity{record.nodeId, record.instance, record.epoch},
        bytes(mode == Mode::REPLAY ? std::move(replay) : state::encodeNodeRegistration(record, this->local)),
        timer(timer), settleMs(settleMs), stop(std::move(stop)), markers(objects), mode(mode) {
    KJ_REQUIRE(this->expected.format == state::integration::FORMAT &&
        state::sameCluster(this->expected, this->local) && bool(this->stop), "unbound node publication");
  }
  KJ_DISALLOW_COPY_AND_MOVE(EpochPublisher);

  // Once a create succeeds, a later failure (including cancellation
  // during the settling delay) can only be retried by verification.
  bool confirmed() const { return created || won; }

  bool fenceHeld(const state::NodeRegistration& id) const override {
    return id == identity && window.heldFor(objects, expected, local, identity);
  }

  kj::Promise<bool> publishIfFenced(const state::NodeRegistration& id) override {
    if (!fenceHeld(id) || std::exchange(started, true)) co_return false;
    std::optional<state::BucketError> error;
    try {
      error = co_await state::admitMember(markers, *this, expected, local);
    } catch (const kj::Exception& failure) {
      if (!publishing && !isStorageFailure(failure)) stop();
      throw;
    }
    if (error) {
      if (*error != state::BucketError::MEMBER_NOT_READY) stop();
      co_return false;
    }
    co_return won && fenceHeld(identity);
  }

private:
  Objects& objects;
  RegistrationWindow<Objects>& window;
  const state::Bucket expected;
  const state::MemberFeatures local;
  const state::NodeRegistration identity;
  const std::string bytes;
  kj::Timer& timer;
  uint32_t settleMs;
  std::function<void()> stop;
  state::integration::SetupStore<Objects> markers;
  const Mode mode;
  bool started = false, publishing = false, created = false, won = false;

  bool heldFor(const state::MarkerStore& store, const state::Bucket& bucket,
      const state::MemberFeatures& member) const override {
    return &store == &markers && bucket == expected && member == local && fenceHeld(identity);
  }

  kj::Promise<void> publish(state::Bucket bucket, state::MemberFeatures member) override {
    publishing = true;
    const auto name = state::key(state::MemberKey{identity.nodeId, identity.epoch, state::MemberKey::REGISTRATION});
    if (!heldFor(markers, bucket, member)) co_return;
    if (mode == Mode::VERIFY) {
      if (settleMs) co_await timer.afterDelay(settleMs * kj::MILLISECONDS);
      auto reply = co_await objects.get(name);
      requireStorage(reply.status == 200, "unconfirmed node registration");
      won = reply.bytes == bytes;
      co_return;
    }
    if (!window.begin()) co_return;
    if (!fenceHeld(identity)) {
      if (mode != Mode::REPLAY) window.settled();
      co_return;
    }
    std::exception_ptr uncertain;
    try {
      // One conditional PUT. Never let the transport choose a retry
      // after the authority check or take over a competing registration.
      created = (co_await objects.createOnce(name, bytes)).created;
    } catch (const kj::Exception& error) {
      if (!isWriteOutcomeUnknown(error)) {
        // A refused replay says nothing about the original request.
        if (mode != Mode::REPLAY) window.settled();
        throw;
      }
      uncertain = std::current_exception();
    }
    if (!uncertain && (created || mode != Mode::REPLAY)) {
      window.settled();
      if (!created) co_return;
    }
    if (settleMs) co_await timer.afterDelay(settleMs * kj::MILLISECONDS);
    ObjectResponse reply;
    try {
      reply = co_await objects.get(name);
    } catch (const kj::Exception&) {
      if (uncertain) std::rethrow_exception(uncertain);
      throw;
    }
    if (uncertain && reply.status != 200) std::rethrow_exception(uncertain);
    requireStorage(reply.status == 200, "unconfirmed node registration");
    if (uncertain || (mode == Mode::REPLAY && !created)) {
      // A winner now occupies this create-only key, including when
      // another process won. A late conditional create cannot replace it.
      window.settled();
    }
    won = reply.bytes == bytes;
    KJ_REQUIRE(mode != Mode::REPLAY || won, "another registration won the pending epoch");
  }
};

}  // namespace coworkerd::catalog
