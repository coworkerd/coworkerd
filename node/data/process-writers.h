#pragma once

#include "node-opening.h"
#include "object-activation.h"
#include "confirmed-alarm.h"
#include "writer-frames.h"
#include "writer-admission.h"

namespace coworkerd::data {

// Only a registered dispatch can supply a route and an owner account.
// The socket, registrations and accounting must live on the log loop.
// Keep the original account alive beyond disconnect for reconciliation.
struct WriterRoute {
  std::string objectName, uniqueKey, storageId;
  uint32_t facet = 0, parent = 0;
  std::string name = {};
  bool operator==(const WriterRoute&) const = default;
};

// Only an ordered CLOSE permits another open on a served stream. The
// selecting task owns this proof. The kernel starts an empty database from
// no file at all. Any other one it opens as SQLite left it.
struct IdleClose {
  std::shared_ptr<const ReplayResult> image;
  bool empty = false;
};

struct WriterHome;

class ProcessWriters: public std::enable_shared_from_this<ProcessWriters> {
public:
  ProcessWriters(uint32_t pid, uint64_t generation);
  ~ProcessWriters() noexcept;
  KJ_DISALLOW_COPY_AND_MOVE(ProcessWriters);
  // The child reports state for an attached root. The registered
  // opening supplies the tenant and both epochs to the control loop.
  // A single operation captured by the verified parent. False returns
  // a definitely unused hold. True waits for every permanent mark.
  using FinishClear = std::function<kj::Promise<void>(bool)>;
  struct Reports {
    std::function<void(uint64_t)> alarm;
    std::shared_ptr<ConfirmedAlarm> observedAlarm;
    std::function<void(std::string_view)> reset;
    // The selected parent, never the child, supplies the durable identity.
    std::function<kj::Promise<void>(uint32_t local, std::string name)> openFacet;
    std::function<void()> retireSockets;
    std::function<void()> beginMaintenance;
    std::function<kj::Promise<void>(std::string)> deleteFacet;
    std::function<kj::Promise<FinishClear>()> beginClear;
    // A clear whose reply already went out unconfirmed. The promise
    // finishes it once the owner's confirmed position reaches its commit
    // (durable section 10). Keep it with the stream for the term.
    std::function<void(kj::Promise<void>)> lateClear;
    // Child I/O measurements only. Neither report establishes a recoverable position.
    std::function<void(uint64_t elapsedNs)> opened;
    std::function<void(uint64_t elapsedNs, uint64_t walBytes)> checkpointed;
    // Count confirmed commits when LOG prepares success. Socket delivery can still fail.
    std::function<void(uint64_t commits, double elapsedMs)> confirmed;
    std::function<void()> confirmationFailed;
    // A shipped batch exceeded the bytes reserved for this open.
    std::function<void()> recordLimitRefused;
    // The local gate decides this before any grant leaves LOG.
    std::function<void()> quotaRefused;
    std::function<void()> uploadsBehind;  // refused: the node waits for its uploads
    // Only its owner can authorize another open of the same file.
    std::function<kj::Promise<std::optional<NodeImage>>(std::weak_ptr<const IdleClose>)> reopen;
    std::shared_ptr<ObjectActivation> activation;
  };
  void registerWriter(WriterRoute route, NodeImage image, OwnerWrites& writes,
      SizeHistory& history, ObjectSize& sizes, OwnerLog& owner,
      std::function<void()> beforeProposal = {},
      kj::Own<kj::PromiseFulfiller<void>> attached = {}, Reports reports = {});
  // O2 retains a verified, idle SQLite attachment across an unbroken
  // change of partners, and the file of a database that is closed. The
  // old ledger stays pinned but cannot admit.
  bool canContinue(const WriterRoute&) const;
  struct Continuation {
    std::shared_ptr<void> ledger;
    uint64_t checksum;
    std::optional<std::string> definition;
    std::shared_ptr<WriterHome> home = {};
  };
  void preserve(const WriterRoute&, Continuation);
  // Null also for a closed database. Its file stays for registerWriter()
  // if `file`, and is given up otherwise.
  const Continuation* preserved(const WriterRoute&, bool file);
  // The former ledger of a database that can go on here, or null.
  std::shared_ptr<void> keptLedger(const std::string& objectName, const Database&) const;
  void cancelInstall(const WriterRoute&, Continuation);
  // Retained SQLite opens remain visible to maintenance even when
  // there is no dispatchable stream between two terms. None of these
  // databases goes on, whether it is closed already or only now.
  bool closePreserved(const std::function<bool(const TermRecord&)>& matches);
  void discardUnused(const WriterRoute& route);

  // Bodies exclude the length prefix. Do not wait for peer votes or the
  // file worker on the socket's read loop. Calls for each individual
  // writer remain in wire order. Retain this table through cancellation.
  kj::Promise<std::string> receive(std::string body, uint64_t deadlineMs);
  kj::Promise<void> run(kj::AsyncIoStream& socket, std::function<uint64_t()> deadline,
      std::function<kj::Promise<void>()> selectLimit, std::function<void()> channelLost = {});
  // Open a single reader on this exact process, registration and open.
  // Only the returned visitor owns the reader on LOG. Its Pages callback
  // may be copied to a staging worker and reads bounded batches on demand.
  kj::Promise<UploadSource::Snapshot> pin(const WriterRoute&, OwnerLog&, kj::Timer&, kj::Duration);
  bool failed() const;
  std::optional<uint32_t> cutForTest();
  bool available(const WriterRoute&) const;
  // Publish only a single, fully attached SQLite root with no transition
  // pending. The selected writer seals it before changing that condition.
  bool stableRoot(const WriterRoute&) const;
  // An object that was closed while idle, and the next SELECT of each of
  // its databases can open the same file.
  bool canReopen(const WriterRoute&) const;
  // Wait until an object that was asked to close has closed, with all its
  // facets. False if it was not asked.
  kj::Promise<bool> closed(WriterRoute route);
  // An actor reset or an accepted socket park starts retirement. Only the
  // ordered CLOSE can end it.
  kj::Maybe<kj::Promise<void>> pendingClose(const WriterRoute&, uint64_t parkedOpen);
  // Release only the exact binding whose ordered MSG_CLOSED reached
  // the end of its delivery lane. Other opens stay on the channel.
  std::optional<uint64_t> idleSinceMs(const WriterRoute&) const;
  bool detachClosed(const WriterRoute&);
  // Only a fenced owner can retire a timed-out binding. The caller
  // still has to settle its ledger and publish the unconfirmed tail.
  kj::Promise<void> retire(WriterRoute);
  kj::Promise<void> detachFacet(WriterRoute);
  // A write of an open object ran out of time. Once closed, its log decides.
  bool unconfirmed(const WriterRoute&) const;
  // A write of a closed object that the log can still confirm. The object
  // opens its own files again when it has.
  bool settling(const WriterRoute&) const;
  bool attached(const WriterRoute&, uint64_t openId) const;
  // Ask just this root to close. A broken channel needs process exit.
  // The code update notice can follow an ordinary close request on
  // the same open when its version drain deadline expires.
  bool close(const WriterRoute&, bool codeUpdated = false);
  bool ready() const { return negotiated && !stopped; }
  void disconnect() noexcept;
  // Draining refuses new selections and asks attached roots to close.
  // A failed connection cannot prove close. Its process must exit.
  void drain(std::function<void()> closed);
  // Called after reaping and an evalLast turn. Consume only the bytes
  // already in the socket and finish their outstanding file work.
  void reaped();
  // Then, with the reader gone, drop what never reached an owner's log.
  void settleExit();
  uint64_t pendingBytes() const;
  size_t active() const { return bindings.size(); }

private:
  struct Slot;
  struct Channel;
  struct Reader;
  uint64_t nextPin = 0;
  bool canPin = false;
  bool reusable(const Slot&) const;
  void closeTree(const std::string& objectName);
  void lose(Slot&);
  static void settle(Slot&);
  kj::Promise<std::shared_ptr<bool>> reopenIdle(const std::string& key, uint64_t binding);
  Channel* running = nullptr;
  uint32_t pid;
  uint64_t generation;
  bool negotiated = false, stopped = false, exited = false;
  std::map<std::string, std::unique_ptr<Slot>, std::less<>> routes;
  std::map<uint64_t, Slot*> bindings, opens;
};

}  // namespace coworkerd::data
