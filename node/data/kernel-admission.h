#pragma once

#include "writer-admission.h"
#include <kj/io.h>

#include <cerrno>
#include <sys/socket.h>
#include <unistd.h>

namespace coworkerd::data {

// Only the SQLite writer calls this side. The node's asynchronous handler
// is on another loop. Neither side waits for replication during admission.
class KernelAdmission {
public:
  explicit KernelAdmission(kj::OwnFd socket): socket(kj::mv(socket)) {
#ifdef SO_NOSIGPIPE
    int enabled = 1;
    KJ_SYSCALL(setsockopt(this->socket, SOL_SOCKET, SO_NOSIGPIPE, &enabled, sizeof(enabled)));
#endif
  }
  KJ_DISALLOW_COPY_AND_MOVE(KernelAdmission);

  // Bind using the fork's SqliteDatabase::setWalAdmission. No reference
  // to the proposal survives the synchronous decision. Allocate before
  // requesting a hold, including the storage needed for settlement.
  template <class Db>
  static auto check(std::shared_ptr<KernelAdmission> channel) {
    return [channel = std::move(channel)](const typename Db::WalProposal& proposal) -> typename Db::WalDecision {
      using namespace admission;
      auto request = encode(Action::PROPOSE, KernelWrite::from(proposal));
      auto reservation = kj::heap<Reservation<Db>>(channel, request);
      auto answer = channel->exchange(request, Action::PROPOSE);
      if (answer == Answer::ACCEPT)
        return {proposal.attempt, kj::Own<typename Db::WalReservation>(kj::mv(reservation))};
      if (answer == Answer::OBJECT_SIZE)
        return {proposal.attempt, KJ_EXCEPTION(FAILED, "jsg.Error: Durable Object is too large (DO_OBJECT_TOO_LARGE)")};
      if (answer == Answer::QUOTA)
        return {proposal.attempt, KJ_EXCEPTION(FAILED, "jsg.Error: storage quota exhausted (QUOTA_EXCEEDED)")};
      return {proposal.attempt, KJ_EXCEPTION(FAILED, "jsg.Error: write refused (STORAGE_UNAVAILABLE)")};
    };
  }

private:
  kj::OwnFd socket;
  bool closed = false;

  template <class Db>
  class Reservation final: public Db::WalReservation {
  public:
    Reservation(std::shared_ptr<KernelAdmission> channel, admission::Packet request)
        : channel(std::move(channel)), request(request) {}
    void checkLive() override {
      KJ_REQUIRE(channel->exchange(request, admission::Action::LIVE) == admission::Answer::ACCEPT,
          "jsg.Error: WAL admission expired (STORAGE_UNAVAILABLE)");
    }
    void settle(typename Db::WalOutcome outcome) noexcept override {
      using namespace admission;
      auto action = outcome == Db::WalOutcome::COMMITTED ? Action::COMMITTED :
          outcome == Db::WalOutcome::ROLLED_BACK ? Action::ROLLED_BACK : Action::RECOVERY_REQUIRED;
      // A lost settlement poisons the socket. An irreversible commit is
      // never retried or reported to the owner as rolled back.
      if (channel->exchange(request, action) != Answer::ACCEPT) channel->close();
    }
  private:
    std::shared_ptr<KernelAdmission> channel;
    admission::Packet request;
  };

  void close() noexcept {
    if (!closed) ::shutdown(socket, SHUT_RDWR);
    closed = true;
  }
  admission::Answer exchange(admission::Packet packet, admission::Action action) noexcept {
    using namespace admission;
    if (closed) return Answer::REFUSED;
    packet[1] = static_cast<kj::byte>(action);
    Packet reply{};
    int flags = 0;
#ifdef MSG_NOSIGNAL
    flags = MSG_NOSIGNAL;
#endif
    for (bool reading: {false, true}) {
      size_t at = 0;
      while (at < packet.size()) {
        auto n = reading ? ::recv(socket, reply.data() + at, reply.size() - at, 0)
                         : ::send(socket, packet.data() + at, packet.size() - at, flags);
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) {
          close();
          return Answer::REFUSED;
        }
        at += n;
      }
    }
    auto answer = static_cast<Answer>(reply[2]);
    reply[2] = 0;
    if (reply == packet && answer >= Answer::ACCEPT && answer <= Answer::QUOTA) return answer;
    close();
    return Answer::REFUSED;
  }
};

}  // namespace coworkerd::data
