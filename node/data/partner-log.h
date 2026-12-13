#pragma once

#include "keys.h"
#include "terms.h"
#include "peer-messages.capnp.h"

#include <kj/async.h>

#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <vector>

// docs/durable-data-format.md §§4.1, 5, 6.3, 6.5, 8. A partner stores raw
// frames, packs only small logs, and never merges or deletes bucket objects.
namespace coworkerd::data {

struct PartnerPosition {
  Database database;
  Term term;
  uint64_t through;
};
struct PartnerReply {
  enum Status { PENDING, FLUSHED, TERM_OVER, FULL, INVALID };
  Status status;
  std::optional<PartnerPosition> cumulative;
};

// A fake disk can suspend a shared flush, fill up, or reopen with the same
// fences. The store fake records create-only writes and can report an
// existing key. Already present is success. Failures keep local records.
class PartnerIO {
public:
  virtual ~PartnerIO() = default;
  virtual kj::Promise<void> appendAndFlush(rpc::Append::Reader whole) = 0;
  virtual kj::Promise<void> fenceAndFlush(Shard, Term) = 0;
  virtual bool fenced(const Shard&, Term) const = 0;
  virtual std::vector<PartnerPosition> recover() const = 0;
  virtual void replay(const Database&, Term, const std::function<void(rpc::Append::Reader)>&) = 0;
  virtual kj::Promise<void> createSmallLog(FileKey, std::string ltx) = 0;
  // Remember affected databases across a restart so a repeated finish
  // can repair alarms even after trimming the local frames.
  virtual kj::Promise<void> rememberUpload(Shard, Term, Database) = 0;
  virtual std::vector<Database> uploadedFor(const Shard&, Term) const = 0;
  virtual void trim(const PartnerPosition&) = 0;
};

class PartnerLog {
public:
  PartnerLog(std::string nodeId, PartnerIO&, uint64_t uploadIntervalMs);
  ~PartnerLog();
  // Copy borrowed chunks before returning. Confirm a contiguous prefix only
  // after flush. A full disk refuses new records and starts upload at once.
  kj::Promise<PartnerReply> append(rpc::Append::Reader part, uint64_t nowMs);
  void uploaded(const PartnerPosition&, uint64_t nowMs);
  // Three intervals without notice (90 s by default) trigger an upload.
  kj::Promise<void> tick(uint64_t nowMs);
  // Persist the fence before answering. Drain uploads and report the affected
  // databases, including on retry after restart, for the successor's alarms.
  kj::Promise<PartnerAnswer> finish(Shard, Term previous, Term successor);

private:
  struct State;
  std::unique_ptr<State> state;
};

}  // namespace coworkerd::data
