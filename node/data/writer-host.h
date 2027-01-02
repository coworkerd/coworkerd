#pragma once

#include "control-peers.h"
#include "state/namespaces.h"
#include <atomic>
#include "process-writers.h"
#include "../durable-log.h"

namespace coworkerd::data {

class NamespaceRevocations;
struct NodeControl;
class DataAccounting;
struct FacetHandle;

kj::Promise<DurableLog::ObjectReady> checkRoot(std::shared_ptr<NodeControl>, DurableLog::ObjectIdentity,
    uint64_t nodeEpoch, bool requireWriter);
kj::Promise<DurableLog::ObjectReady> prepareRoot(std::shared_ptr<NodeControl>, DurableLog::ObjectIdentity,
    uint64_t nodeEpoch, std::string processId, uint64_t generation);

kj::Promise<void> waitForRoot(const NodeControl&, const DurableLog::ObjectIdentity&);

// Supplied by the process registration, never decoded from the child.
struct WriterDispatch {
  std::string processId;
  uint64_t generation;
  uint64_t dataEpoch;
  UploadPolicy policy;
  // Only the registry owner supplies the association between the durable
  // database number and this process's local SQLite slot.
  std::shared_ptr<const FacetHandle> facet = {};
  WriterRoute route(const Database&, Term) const;
  std::optional<uint32_t> socketFacet(const std::string& process, uint64_t gen, uint32_t slot) const;
};

// The selected image owns an immutable fd. No LocalDatabase, NodeImage,
// event-loop callbacks or storage clients accompany this message. CONTROL
// alone owns the two lifetime tokens and sets the final admission flag.
struct WriterOpening {
  SessionStart start;
  state::NamespaceRegistration space;
  TermRecord winner;
  File cut;
  std::shared_ptr<const ReplayResult> image;
  std::vector<ListedObject> listing;
  WriterDispatch process;
  // Both registries synchronize their own data. Per-record holds,
  // callbacks and pending promises stay on the loop that created them.
  std::shared_ptr<NamespaceRevocations> revocations;
  std::shared_ptr<NodeUploadBudget> uploads;
  std::weak_ptr<const uint8_t> owner, admission;
  std::shared_ptr<const std::atomic<bool>> served;
  std::shared_ptr<const std::atomic<uint64_t>> tenantQuota;
  // LOG has observed either process exit or a confirmed database
  // close, and every hold has returned. The stream still needs draining.
  std::shared_ptr<std::atomic<bool>> detached = std::make_shared<std::atomic<bool>>(false);

  std::shared_ptr<std::atomic<bool>> pending = std::make_shared<std::atomic<bool>>(false);

  // The exact opening is already shared with its CONTROL pin. Facets
  // stay with the ordinary, LOG-owned tree selection.
  std::shared_ptr<ObjectActivation> activation = process.facet ? nullptr : std::make_shared<ObjectActivation>();
  void seal() const { if (activation) activation->seal(); }

  const Database& db() const { return image->history.database(); }
  Term term() const { return winner.number; }
  bool owns() const;
  WriterRoute route() const;
  void installImage(const std::filesystem::path& stack, const std::weak_ptr<const IdleClose>& idle,
      const std::function<bool()>& held) const;
};

// All borrows into the account, the size history, O5 and its uploader
// stay on LOG. EOF releases only the channel. Losing an answer to a
// drain must never cause a second ledger to be installed.
class WriterHost {
public:
  using Opening = std::shared_ptr<const WriterOpening>;
  using Latest = std::function<kj::Promise<bool>(Opening, OwnerCheck)>;
  // Whether this node is stopping and knows by itself that it still owns the
  // shard. It reads nothing. Only for an upload that confirms no write.
  using Settles = std::function<kj::Promise<bool>(Opening)>;
  using Measure = std::function<kj::Promise<DatabaseSize>(Opening, Database)>;
  using SelectFacet = std::function<kj::Promise<void>(Opening, uint32_t, std::string)>;
  using OpenFacet = std::function<kj::Promise<void>(Opening, std::shared_ptr<const FacetHandle>)>;
  using StopFacet = std::function<kj::Promise<void>(Opening)>;
  // Whether the scan at the start of the term saw a hint of this object.
  // Empty while it still runs.
  using Hinted = std::function<kj::Promise<std::optional<bool>>(Opening)>;
  WriterHost(DurableLog&, kj::Timer&, Latest, Settles, Measure, SelectFacet, OpenFacet, StopFacet, Hinted,
      OwnerDelivery::Lookup, OwnerDelivery::Submit, std::function<void(Opening)> reconsider,
      std::function<void(Opening)> resetHome);
  ~WriterHost() noexcept;
  KJ_DISALLOW_COPY_AND_MOVE(WriterHost);

  void requireComplete();
  void sealActivations();
  kj::Promise<void> install(Opening);
  kj::Promise<void> bindFacet(Opening, uint32_t slot, std::string name);
  kj::Promise<void> restoreFacets(Opening);
  kj::Promise<void> launch(std::string channel, uint64_t generation, uint32_t pid, kj::OwnFd,
      std::function<void()> channelLost);
  kj::Promise<void> reaped(std::string channel);
  kj::Promise<void> watchWriterCutForTest(std::filesystem::path path);
  kj::Promise<void> drainChannel(const std::string& channel,
      std::function<ObjectActivation::DrainReceipt(uint64_t)> makeReceipt);
  void activationsDrained(const std::string& channel, uint64_t generation);
  kj::Maybe<kj::Promise<void>> pendingOpen(const DurableLog::ObjectIdentity&,
      const std::string& processId, uint64_t generation);
  DurableLog::ObjectReady reserve(uint64_t hold, const DurableLog::ObjectIdentity&, const std::string& processId,
      uint64_t generation, std::string definition, bool& needsRoot);
  void release(uint64_t hold, bool sent);
  Pending unconfirmed(DataAccounting&) const;
  kj::Own<void> holdConnection(const DurableLog::ObjectIdentity&, const std::string& processId, uint64_t generation);
  std::optional<DurableLog::SocketOpenAuthority> authorizeSocketOpen(
      const DurableLog::ObjectIdentity&, uint64_t generation, uint64_t openId);
  // reset: do not wait for the objects' work, end it (as a version change does at its limit).
  std::vector<std::string> closeNamespaces(const std::vector<std::string>&, bool reset = false);
  kj::Promise<void> attached(Opening);
  kj::Promise<void> quiesce(std::shared_ptr<const TermRecord>, std::string partner);
  kj::Promise<void> answerWaiting(std::shared_ptr<const TermRecord>);
  kj::Promise<uint64_t> drain(Opening, bool continuing, std::function<void(Opening)> retireSockets);
  // What a former term of this owner leaves of a database whose process still
  // has it open, or closed with a file that it can open again. `home`: the term under which the shard was opened.
  // `channel`: only from this process.
  std::shared_ptr<const CarriedDatabase> carried(const Database&, Term home,
      const std::optional<std::string>& channel) const;
  void closePreserved(const TermRecord&);
  bool charged(const std::string& id) const { return registrations.contains(id); }
  kj::Promise<void> releaseDeleted(SessionStart start, std::string id, std::shared_ptr<NodeUploadBudget> uploads);
  void forget(Opening);
  kj::Promise<void> settleFenced(SessionStart, std::shared_ptr<const TermRecord>, std::function<bool()> current);
  // Before a later registration of this daemon scans the journals. False
  // when `current` turned false first: a still newer registration ends them.
  kj::Promise<bool> endRegistration(std::function<bool()> current);
  // What an earlier registration's writers still hold while a later one
  // waits for them, for the state endpoint; null when nothing waits.
  std::string endingJson() const;

private:
  // Nobody lists more while a batch waits, and the queue ends at the limit.
  static constexpr size_t OBSOLETE_BATCH = 1000, OBSOLETE_LIMIT = 20000;
  struct Writer;
  std::optional<uint32_t> cutForTest(const std::string& channel);
  struct Process;
  Writer* socketWriter(const DurableLog::ObjectIdentity&, uint64_t generation);
  // An idle CLOSE ends a SQLite binding, not the requests already
  // dispatched to its process. Their releases can race the new install.
  struct Holds {
    size_t ordinary = 0;
    std::shared_ptr<ObjectActivation> activation;
    size_t count() const { return ordinary + (activation ? activation->count() : 0); }
    bool dispatched = false;
  };
  struct Reopening {
    std::string namespaceId;
    bool closing = false;
  };
  std::map<std::string, Reopening> reopening;
  std::optional<kj::TimePoint> ending;
  std::string inUse() const;
  struct Request {
    std::shared_ptr<Holds> holds;
    std::shared_ptr<Process> child;
    std::string key;
  };
  DurableLog& log;
  kj::Timer& timer;
  std::shared_ptr<NodeUploadBudget> budget;
  Latest latest;
  Settles settles;
  Measure measure;
  SelectFacet selectFacet;
  OpenFacet openFacet;
  StopFacet stopFacet;
  Hinted hinted;
  OwnerDelivery::Lookup lookup;
  OwnerDelivery::Submit submit;
  std::function<void(Opening)> reconsider, resetHome;
  GrowthAccount& growth;
  // Keep the verified identity after the last writer has been evicted.
  std::map<std::string, state::NamespaceRegistration> registrations;
  std::map<std::string, std::shared_ptr<Writer>> streams;
  // One high-water mark per process pool slot. An exit or drain from
  // any older generation must never reach a replacement.
  std::map<std::string, uint64_t> generations;
  std::map<std::string, std::shared_ptr<Process>> children;
  std::map<uint64_t, Request> requests;
  // Alarm hints and covered files of all databases on this node that are of no
  // use any more. They go beside the work, eight at a time. Their names are
  // never needed again, so they may go at any time later (§5, §11).
  struct Obsolete {
    uint64_t nodeEpoch;
    std::string directory;  // of a data file
    std::string key;
  };
  std::deque<Obsolete> obsolete;
  unsigned removers = 0;
  bool remove(Obsolete);
  kj::Promise<void> removeObsolete();
  kj::TaskSet removals;
};

}  // namespace coworkerd::data
