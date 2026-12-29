#pragma once

#include "partner-files.h"

#include <mutex>
#include <variant>

namespace coworkerd::data {

// A single producer on the serialized file worker. The log reads only
// committed metadata. No file operation runs under this mutex.
class PartnerFileIndex {
public:
  std::optional<PartnerRecovery> lookup(const PartnerPosition&) const;
  RecoveryPage recover(const std::optional<PartnerScope>&, std::string cursor, uint32_t limit) const;
  bool fenced(const Shard&, Term) const;
  bool admissionClosed() const;
  Commit read(const PartnerPosition&) const;
  // False after a failure whose outcome could not be read back. Then all of the
  // above throw, until a later job has read the directory again.
  bool usable() const;

private:
  friend class PartnerWorker;
  void install(const PartnerFiles&);
  void invalidate();
  void publish(const PartnerFiles&, const PartnerPosition&, const std::vector<std::string>& gone = {});
  void publish(const PartnerScope&, const std::vector<std::string>& gone);
  void close();

  mutable std::mutex mutex;
  bool ready = false, closed = false;
  std::map<std::string, PartnerRecovery> rows;
  PartnerFences fences;
  kj::Own<const kj::Directory> directory;
};

struct PartnerWrite { Commit entry; bool prefix; uint64_t now; };
struct PartnerTrim { PartnerPosition position; bool notice; uint64_t now; };
struct PartnerDiscard { PartnerPosition position; PartnerNamespace::Status status; };
struct PartnerClosure { PartnerPosition position; };
struct PartnerSettlement { PartnerPosition position; };
struct PartnerSupersession { PartnerPosition position; };
struct PartnerBarrier { PartnerPosition position; };
struct PartnerClose {};
struct PartnerReopen {};  // only reads the directory again, if that is needed
struct PartnerRoster { Shard shard; Term term; std::string cursor; uint32_t limit; };
using PartnerMutation = std::variant<PartnerWrite, PartnerTrim, PartnerDiscard, PartnerBarrier,
    PartnerClosure, PartnerSettlement, PartnerSupersession, PartnerScope, PartnerClose, PartnerRoster,
    PartnerReopen>;
using PartnerResult = std::variant<std::monostate, PartnerRecovery, PartnerPage, std::string>;

struct PartnerQueue {
  std::shared_ptr<const PartnerFileIndex> view;
  std::function<kj::Promise<PartnerResult>(PartnerMutation)> submit;
};

class PartnerWorker {
public:
  PartnerWorker(kj::Own<const kj::Directory> stack, kj::Own<const kj::Directory> directory,
      std::shared_ptr<PartnerFileIndex>, LateDisk late = {});
  ~PartnerWorker() { view->invalidate(); }
  KJ_DISALLOW_COPY_AND_MOVE(PartnerWorker);
  PartnerResult run(PartnerMutation);

private:
  kj::Own<const kj::Directory> stack, directory;
  PartnerFiles files;
  std::shared_ptr<PartnerFileIndex> view;
  bool usable = false;
  void restore();
};

// Disk half of PartnerIO. Membership, namespace authority, space pressure
// and all bucket requests belong to the registration on the log loop.
// The worker outlives the queue. An interrupted wait drops only the reply.
class PartnerDisk: public PartnerIO {
public:
  explicit PartnerDisk(PartnerQueue queue, uint64_t recordLimit);
  KJ_DISALLOW_COPY_AND_MOVE(PartnerDisk);

  bool acceptsRecord(rpc::Append::Reader) const override;
  kj::Promise<void> appendAndFlush(const Commit&, bool prefix, uint64_t now) override;
  kj::Promise<void> settleFailedAppend(PartnerPosition) override;
  kj::Promise<void> closeDeleted(PartnerPosition) override;
  kj::Promise<void> settleDeleted(PartnerPosition) override;
  kj::Promise<std::string> supersede(PartnerPosition) override;
  kj::Promise<void> discardDeleted(PartnerPosition) override;
  kj::Promise<PartnerRecovery> trim(PartnerPosition, bool notice, uint64_t now) override;
  kj::Promise<void> fenceAndFlush(Shard, Term) override;
  kj::Promise<void> closeAdmissionAndFlush() override;
  kj::Promise<PartnerPage> uploadedFor(Shard, Term, std::string cursor, uint32_t limit) override;
  bool fenced(const Shard&, Term) const override;
  bool admissionClosed() const override;
  std::optional<PartnerRecovery> lookup(const PartnerPosition&) const override;
  RecoveryPage recover(const std::optional<PartnerScope>&, std::string cursor, uint32_t limit) const override;
  Commit readCommit(const PartnerPosition&) const override;

protected:
  bool usable() const { return queue.view->usable(); }
  kj::Promise<void> reopen() { return queue.submit(PartnerReopen{}).ignoreResult(); }

private:
  PartnerQueue queue;
  uint64_t frameLimit;
};

}  // namespace coworkerd::data
