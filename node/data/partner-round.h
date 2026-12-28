#pragma once

#include "append-transfer.h"
#include "terms.h"
#include "peer-messages.capnp.h"

#include <kj/timer.h>

#include <map>
#include <set>

namespace coworkerd::data {

using FinishPeer = DataSession;

// Called on the loop which owns this authenticated RPC session.
kj::Promise<PartnerPage> requestFinishPage(FinishPeer&, const std::string& clusterId,
    const TermRecord& successor, Term previous, const std::string& cursor);

// docs/durable-data-format.md §§6.3, 11. One attempt to take a shard.
// TermPartners walks the last OPEN term's recorded partners, awaits the
// hint sink between pages and counts complete answers. This transport
// supplies one page at a time. It never requests database contents.
class PartnerRound final: public PagedTermPartners {
public:
  using Local = std::function<kj::Promise<PartnerPage>(Shard, Term, Term, std::string)>;
  using ReadPage = std::function<kj::Promise<PartnerPage>(Term, std::string)>;
  struct Hooks {
    // The candidate still belongs to this membership epoch, its namespace
    // is active and the attempt has not been superseded. It is not OPEN yet.
    std::function<bool(const TermRecord&)> current;
    // Bind to the local PartnerLog::finish with the configured page size.
    Local local;
    // optional: direct peer transport when LOG owns the round.
    std::function<kj::Promise<FinishPeer>(std::string)> connect;
    // optional: when CONTROL runs the round, LOG owns the connection. One reader
    // per partner retains its original session across hint writes.
    std::function<ReadPage(const std::string&)> forward = {};

    void requireComplete() const {
      KJ_REQUIRE(bool(current) && local, "incomplete partner round");
      KJ_REQUIRE(bool(connect) != bool(forward), "ambiguous finish transport");
    }
  };

  PartnerRound(TermRecord successor, state::Bucket expected, uint32_t shardCount,
      kj::Timer&, kj::Duration peerTimeout, Hooks);
  // Page requests are sequential for one partner. Other partners progress
  // independently, even when a database hint is still being persisted.
  kj::Promise<std::optional<PartnerPage>> finishPage(
      std::string nodeId, Shard, Term previous, Term next, std::string cursor) override;
  kj::Promise<void> rest() override { return timer.afterDelay(peerTimeout); }

private:
  struct Continuation {
    std::string cursor;
    Term previous;
    std::optional<FinishPeer> peer;
    ReadPage read;
  };
  TermRecord successor;
  state::Bucket expected;
  uint32_t shardCount;
  kj::Timer& timer;
  kj::Duration peerTimeout;
  Hooks hooks;
  // At most one cursor and one outstanding request per recorded partner.
  std::map<std::string, Continuation> continuations;
  std::set<std::string> active;
};

}  // namespace coworkerd::data
