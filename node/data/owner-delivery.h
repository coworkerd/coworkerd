#pragma once

#include "owner-transfer.h"

#include <kj/debug.h>

#include <map>

namespace coworkerd::data {

// One owner stream on its own loop. Resolve on CONTROL from the checked
// membership session on each attempt. Never make a registration from the
// partner id in the term or from a reply.
class OwnerDelivery final: private kj::TaskSet::ErrorHandler {
public:
  using Resolve = std::function<std::optional<PeerIdentity>(const std::string&)>;
  using Lookup = std::function<kj::Promise<std::optional<PeerIdentity>>(const std::string&)>;
  using Submit = std::function<kj::Promise<TransferReply>(std::shared_ptr<const OwnerTransfer>)>;
  struct Hooks {
    Lookup resolve;
    std::function<bool(bool admitting)> current;
    Submit submit;
    std::function<void(std::string, TransferReply::Kind, rpc::Position::Reader)> reply;
    std::function<kj::Promise<void>()> retry;

    void requireComplete() const {
      KJ_REQUIRE(bool(resolve), "missing OwnerDelivery::Hooks.resolve");
      KJ_REQUIRE(bool(current), "missing OwnerDelivery::Hooks.current");
      KJ_REQUIRE(bool(submit), "missing OwnerDelivery::Hooks.submit");
      KJ_REQUIRE(bool(reply), "missing OwnerDelivery::Hooks.reply");
      KJ_REQUIRE(bool(retry), "missing OwnerDelivery::Hooks.retry");
    }
  };

  OwnerDelivery(Database, TermRecord, state::Bucket, Hooks);
  KJ_DISALLOW_COPY_AND_MOVE(OwnerDelivery);
  kj::Promise<void> send(std::string, const Commit&, bool prefixInBucket);
  void uploaded(std::string, const Database&, Term, uint64_t through);

private:
  struct Notice {
    uint64_t through = 0;
    bool running = false;
  };
  const Database db;
  const TermRecord owner;
  const Term term;
  const state::Bucket expected;
  Hooks hooks;
  std::map<std::string, Notice> notices;
  struct InFlight {
    std::shared_ptr<const Commit> record;
    size_t sends = 0;
  };
  std::map<uint64_t, InFlight> copies;
  kj::TaskSet tasks{*this};

  kj::Promise<PeerIdentity> target(const std::string&) const;
  kj::Promise<void> notify(std::string partner, Notice&);
  void taskFailed(kj::Exception&&) override;
};

}  // namespace coworkerd::data
