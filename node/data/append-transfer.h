#pragma once

#include "peer-identity.h"
#include "partner-log.h"
#include "inter-node-generation.h"

#include <kj/debug.h>

#include <functional>
#include <memory>
#include <utility>

namespace coworkerd::data {

// Copy a complete immutable stream position to a wire builder.
void writeDataPosition(rpc::Position::Builder, const Database&, uint32_t shard, Term, uint64_t through);

// docs/cluster-state.md §3 and docs/durable-data-format.md §9.4.
// Both values come from the authenticated membership view for this
// connection, never from the append's term or payload.
struct AppendGenerations {
  uint32_t local = INTER_NODE_GENERATION, peer = 0;

  bool compatible() const {
    // Generation 1 introduced dedicated sessions without per-send sinks.
    return local > 1 && peer == local;
  }
};

// Retain the concrete authenticated transport, not just the member id.
// Even a reconnect at the same epoch must not inherit its pending calls.
struct DataSession {
  PeerIdentity identity;
  rpc::DataPeer::Client client;
  AppendGenerations generations;
  std::function<bool()> current;
};

// docs/durable-data-format.md §§4.1, 4.3, 8. One sender per open term.
// The connection can be shared. Each OwnerIO::send gets a fresh sink,
// including retries at the same position on a still-live connection.
class AppendSender final: private kj::TaskSet::ErrorHandler {
public:
  using Peer = DataSession;
  struct Hooks {
    std::function<kj::Promise<Peer>(std::string)> connect;
    // Original owner lease, term and destination epoch.
    std::function<bool(const TermRecord&, const Member&)> current;
    // Called from an independent task. OwnerLog::resume can cancel
    // the send which returned this reply.
    std::function<void(std::string, rpc::Position::Reader)> confirm, resume;
    // optional: the partner refused because its disk is full.
    std::function<void()> diskFull = {};

    void requireComplete() const {
      KJ_REQUIRE(bool(connect) && current && confirm && resume, "incomplete append sender");
    }
  };

  AppendSender(TermRecord owner, state::Bucket expected, Hooks);
  // OwnerLog retains the immutable commit for this call and recomputes
  // prefixInBucket for the next call, including simultaneous retries.
  kj::Promise<void> send(std::string partner, const Commit&, bool prefixInBucket);

  // Send only a proven prefix from OwnerLog::uploaded. A notice uses a
  // fresh capability and never feeds the confirmation or resume path.
  kj::Promise<void> uploaded(std::string partner, Database, Term, uint64_t through);

private:
  struct Channel {
    Member member;
    rpc::DataLogSink::Client sink;
    std::function<bool()> current;
  };
  kj::Promise<Channel> open(const std::string& partner);
  TermRecord owner;
  state::Bucket expected;
  Hooks hooks;
  kj::TaskSet deliveries{*this};
  void taskFailed(kj::Exception&&) override;
};

// The text of a refusal that names its reason. Older nodes send another one.
inline constexpr kj::StringPtr DISK_FULL = "disk full"_kj;

class PartnerAttempt;

// One receiver per authenticated DataPeer connection. Call open from
// openDataLog and disconnect on session loss. A sink owns one input,
// independent of the position and of every other sink on the connection.
class AppendReceiver {
  struct Input {
    std::function<kj::Promise<PartnerReply>(rpc::Append::Reader, uint64_t)> append;
    std::function<void()> abandon;
  };
  struct Backend {
    std::function<Input()> begin;
    std::function<kj::Promise<void>(PartnerPosition, uint64_t)> uploaded;
  };

public:
  struct Hooks {
    state::Bucket expected;
    PeerIdentity owner;
    // Check the instance, destination epoch and live session at open,
    // then the original session, position and lease at delivery.
    std::function<bool(rpc::Sender::Reader)> accepts;
    std::function<bool(const PartnerPosition&)> current;
    std::function<uint64_t()> nowMs;
    AppendGenerations generations;
    // optional: a standalone journal needs no CONTROL admission.
    // The node reserves the pending bytes before asking CONTROL about
    // this term. A notice has no frame payload. Keep the returned scope
    // on LOG until the operation has finished or the caller goes away.
    std::function<kj::Promise<kj::Own<void>>(PartnerPosition, std::optional<uint64_t>)> prepare = {};
    // optional: only the node rechecks admission after a durable flush.
    std::function<kj::Promise<bool>(PartnerPosition, PartnerReply::Status)> admitted = {};

    void requireComplete() const {
      KJ_REQUIRE(bool(accepts) && current && nowMs, "incomplete append receiver");
    }
  };

  static AppendReceiver bindNode(PartnerLog& log, Hooks hooks) {
    KJ_REQUIRE(bool(hooks.prepare) && hooks.admitted, "incomplete node append admission");
    return bind(log, std::move(hooks));
  }

  // The partner log outlives its receivers. Only standalone tests supply
  // a substitute for PartnerAttempt. Never use the connection as its id.
  template <typename Attempt = PartnerAttempt, typename Log>
  static AppendReceiver bind(Log& log, Hooks hooks) {
    return AppendReceiver(std::move(hooks), {
      [&log] {
        auto attempt = std::make_shared<Attempt>();
        return Input{
          [&log, attempt](rpc::Append::Reader part, uint64_t now) {
            return log.append(part, now, attempt.get());
          },
          [attempt] { attempt->abandon(); }
        };
      },
      [&log](PartnerPosition pos, uint64_t now) { return log.uploaded(std::move(pos), now); }
    });
  }

  KJ_DISALLOW_COPY_AND_MOVE(AppendReceiver);
  rpc::DataLogSink::Client open(rpc::Sender::Reader);
  void disconnect();

private:
  struct Connection;
  struct Sink;
  std::shared_ptr<Connection> connection;
  AppendReceiver(Hooks, Backend);
};

}  // namespace coworkerd::data
