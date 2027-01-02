#pragma once

#include "native-resource-plan.h"

#include <capnp/message.h>

#include "coworkerd.capnp.h"
#include "config.h"
#include "invocation-contract.h"
#include "execution-grant.h"
#include "execution-event.h"
#include "native-execution-state.h"
#include "egress.h"
#include "suspects.h"
#include "tenancy.h"
#include "secret-dictionary.h"
#include <kj/async-io.h>
#include <kj/async-unix.h>
#include <kj/compat/http.h>
#include <array>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

namespace coworkerd {

class MemoryWatermark;
struct ProcessGeneration;
struct DurableAttemptMemoryRefused {};
class ProcessPool;
class RequestLease;

// Once a local socket is admitted it needs to observe the original
// generation, but not the finished call's admission and dispatch state.
class SocketGeneration final {
public:
  kj::Promise<void> onExit() const;
  std::string limitAfterFailure(const std::string& invocationId,
      const std::string& workerId, const std::string& versionId) const;
private:
  friend class ProcessCall;
  explicit SocketGeneration(std::shared_ptr<ProcessGeneration> process): process(std::move(process)) {}
  std::shared_ptr<ProcessGeneration> process;
};

class ProcessCall final {
public:
  ~ProcessCall();
  SocketGeneration socketGeneration() const { return SocketGeneration(process); }
  void finish();
  void markDurableResponseComplete();
  // Exceptional completion only: capture a dying generation before its calls are released.
  void snapshotAfterFailure() noexcept;
  void sqlClientDisconnected() noexcept;
  kj::Promise<void> rejectAfterCrash(kj::Exception&& error);
  kj::Promise<void> onExit();
  bool threadedDurableTestRole() const;
  bool threadedDurableRole() const;
  bool cpuLimitExceeded() const;
  bool memoryLimitExceeded() const;
  bool processMemoryPressure() const;
  void noteNativeAdmitted() const;
  void noteNativeSubmitted();
  void noteNativeRefused(PreExecutionRefusal reason, kj::StringPtr message);
  bool hasExecutionTracking() const { return executionTracked; }
  void discardUntrackedPreparation();
  std::shared_ptr<const ExecutionDestination> executionDestination() const;
  std::shared_ptr<const ExecutionClientState> executionClientState() const { return clientState; }
  const std::string processId;
  const uint64_t generation;
  std::string invocationId, treeId, workerId, versionId;
  uint64_t invocationSequence = 0;
  double invocationDeadlineMonotonicMs = 0;
  double startedAtMonotonicMs = 0;
  uint64_t startedAtUnixMs = 0;
  bool dispatched = false, memoryRefused = false;
  PreExecutionRefusal preExecutionRefusal = PreExecutionRefusal::NONE;
  void setWebSocketUpgraded(bool upgraded);
  // Only after an irreversible handoff. The HTTP exchange can outlive
  // the opening attempt. Native readers keep their own reference and
  // its charge until they observe the return to ordinary lease rules.
  void retireWebSocketBridge() {
    setWebSocketUpgraded(false);
    clientState.reset();
  }
  std::function<void(PreExecutionRefusal, kj::StringPtr)> onNativeRefused;
  // The open ended before any of it was submitted to the process: a refusal here in the node, or a failure on the way.
  std::function<void()> onNeverSent;
  std::shared_ptr<NativeInvocationOutcomes> nativeOutcomes;
  bool ordinaryCpuHeadroom = true;
private:
  friend class ProcessPool;
  explicit ProcessCall(std::shared_ptr<ProcessGeneration> process,
      kj::Own<NativeExecutionByteCredit> memory = {});
  std::shared_ptr<ProcessGeneration> process;
  kj::Own<NativeExecutionByteCredit> memory;
  bool finished = false;
  // nativeOpened reserves the one transport consumer; submission is a separate
  // receipt fact, including when a claimed grant is abandoned before any open.
  bool executionTracked = false, nativeOpened = false;
  uint64_t trackedLeaseGeneration = 0;
  bool durableResponseComplete = false;
  NativeExecutionLifetime nativeLifetime;
  std::shared_ptr<ExecutionClientState> clientState;
  std::weak_ptr<ControlNativeExecution<ProcessCall>> direct;
};

// The Server and its workerd processes talk only over descriptors the Server creates. Each
// generation inherits, under fixed numbers: 1 and 2, its output pipes; 3, the write end of
// its limit event pipe; 4, its listening Unix socket <stack>/run/<slot>-<generation>.sock (probes
// and the runtime RPC); 5, shared memory for its lifecycle snapshot. An ordinary process using the
// shared execution pool maps the usage counters from 6 and closes it at startup.
// The runtime calls back over <stack>/run/binding.sock and
// source.sock, which `bindingAddress` and `sourceAddress` name. With the sandbox the launcher
// also gets 7 (its status socket) and 8 (the workerd file); it closes both before workerd runs. For
// parent liveness, workerd inherits only the read end at 10; only this node keeps the
// close-on-exec write end, so every process class exits on EOF after node death.
// In the observe mode of the system call allowlist the launcher sends the filter's notification listener
// back over 7, and this Server is the supervisor that answers the notifications.
class ProcessPool final {
public:
  std::string memoryJson() const;
  ProcessPool(ProcessPoolConfig config,
      std::string directory, std::string bindingAddress, std::string sourceAddress,
      kj::AsyncIoProvider& provider, kj::UnixEventPort& eventPort, const kj::HttpHeaderTable& headers,
      Suspects& suspects, MemoryWatermark& memory, std::vector<std::string> bindingAddresses = {});
  ~ProcessPool() noexcept(false);
  kj::Promise<void> run();
  // The pool keeps the admission of a durable request until its open has a receipt. An admission ends with calls into
  // the node's server and its log, so whoever destroys those before the pool drops what is left first.
  void dropPendingAdmissions();
  bool available(const std::string& worker);
  bool quarantined(const std::string& worker) const;
  // Ready to take work: every ordinary process (a quarantine shard's state does not decide it).
  bool ready() const;
  // The quarantine shards that are not ready: [{"processId","state"}], for the state endpoint.
  std::string quarantineReadinessJson() const;
  uint32_t cpuLimitMs() const;
  uint32_t memoryLimitMiB() const;
  // The limits each Worker names: its own, else its tenant's default, 0 where this node's own values
  // apply. The node sets this once its tenant view exists. The processes apply them per isolate (the runtime
  // bridge puts them in the loader key and workerd's limits take them from there), so the pool uses them to
  // read the limit rows a process writes. Each row names the limit in force.
  struct WorkerLimitsView {
    std::function<WorkerLimits(const std::string&)> of;
  };
  void setWorkerLimits(WorkerLimitsView view);
  // Poll namespace removals from the node's catalog on the supervisor cadence.
  // Called again only after its answer.
  void setRootMaintenance(std::function<kj::Promise<void>()> maintain);
  void setExecutionIncarnation(std::shared_ptr<const ExecutionIncarnationPublication> incarnation);
  std::shared_ptr<const ExecutionIncarnationPublication> executionIncarnationPublication() const;
  // cgroup OOM counters have no victim identity: helper exposure makes a new
  // increment foreign, rather than evidence against a workerd SIGKILL exit.
  void setHostCheckOomGuard(std::function<bool()> guard);
  // The limits in force for one Worker here: what it names, else this node's own.
  void recordInstalledPeak(const std::string& worker, uint64_t memoryMiB, uint64_t peak);
  WorkerLimits effectiveLimits(const std::string& workerId, bool durable = false) const;
  bool hot(const std::string& worker, const std::string& hash, uint32_t idleMs) const;
  std::shared_ptr<ProcessCall> select(const std::string& worker);
  std::shared_ptr<InvocationSocketBudget> invocationSocketBudget() const;
  std::shared_ptr<NativeExecutionByteBudget> invocationMemoryBudget() const;
  // Scheduling hint only: no refresh, process admission, or dispatch commitment.
  std::optional<std::pair<std::string, uint64_t>> threadedGenerationHint(
      const std::string& worker) const;
  // A trial load's process: a quarantine process, the tenant's shard.
  std::shared_ptr<ProcessCall> selectTrial(const std::string& worker);
  // Durable Objects: the durable process of an object (by its key, <namespace id>/<object id>: the same one while the
  // durable slots are), whether it takes a call now, and a call on it.
  uint32_t durableProcesses() const;
  std::string durableProcessFor(const std::string& objectKey) const;
  bool durableCloseRecoveryPending(const std::string& objectKey) const;
  bool durableAvailable(const std::string& objectKey);
  std::shared_ptr<ProcessCall> selectDurable(const std::string& objectKey);
  std::shared_ptr<ProcessCall> selectReplacement(const ProcessCall& retired);
  // Whether the generation that was selected for this call is still the one that takes calls.
  bool takesCalls(const ProcessCall& call);
  // The calls in flight on the durable processes (every live generation).
  uint32_t durableInFlight();
  // The node no longer owns the objects its durable processes run (its membership expired): each live durable generation
  // is killed -- what it runs ends with it, the facets of every object among it -- and a new one starts at once, empty.
  // Not a failure of the process: no backoff, no culprit. Returns how many generations were killed.
  uint32_t resetDurable(const std::string& reason);
  // The tenant was deleted: every ordinary process is told on its control socket, and the tenant's copies leave it at
  // once with the calls that run in them (the kernel's NativeTenantGone). Durable processes are not told: the log
  // closes their objects. Returns how many processes were told; one whose socket takes no more is left to its idle rule.
  uint32_t tenantGone(const std::string& tenant);
  // The drain's close of the durable processes alone (as closeAll() closes every process), before the node lets its
  // shards go: no durable generation starts from then on. Resolves with the record once they exited. The log may still
  // read what they wrote last: its stop comes after that and has a limit, so nothing here waits for the log.
  kj::Promise<std::string> closeDurable(double deadlineMonotonicMs);
  // The Durable Object log channel (node/durable-log.h): a durable process inherits one end of a socket under
  // descriptor 9 and ships its objects' WAL frames over it. The settings the processes read come from the same block.
  struct DurableChannel {
    // The generation has exited. Resolves when the log has handled everything that it wrote; only then is the exit
    // told to anybody who waits for it.
    std::function<kj::Promise<void>(const std::string& processId)> ended;
    // Asked once for a generation that is to end: resolves when it holds no files any more.
    std::function<kj::Promise<void>(const std::string& processId)> drain;
    // The registered writer receiver checks the pid from posix_spawn
    // against HELLO. Only one receiver owns the inherited descriptor.
    std::function<void(const std::string&, uint64_t, uint32_t, kj::OwnFd)> spawned = {};
    // A channel stops accepting opens on drain or loss. Only loss means
    // the online close acknowledgement is impossible. Both require ended().
    std::function<bool(const std::string&, uint64_t)> current;
    std::function<bool(const std::string&, uint64_t)> lost;

    struct WalProbe {
      kj::StringPtr expected;
      uint32_t headers = 0;
      bool matched = false;

      void observe(kj::StringPtr value) {
        ++headers;
        matched = expected.size() && value == expected;
      }
      bool accepts(bool persistent) const {
        return persistent ? headers == 1 && matched : headers == 0;
      }
    };

    // The readiness header is fixed when the registered receiver gets
    // the descriptor and pid. The child cannot select another receiver.
    kj::StringPtr launch(const std::string& id, uint64_t generation, uint32_t pid, kj::OwnFd socket) const {
      spawned(id, generation, pid, kj::mv(socket));
      return "3";
    }
  };
  void setDurableChannel(kj::Maybe<DurableChannel> channel, const DurableLogConfig& settings);
  // Usage: the CPU nanoseconds of each tenant's executions since the last call (from the `completed` rows),
  // and how many isolates of each tenant are resident now (the lifecycle snapshots).
  std::map<std::string, uint64_t> takeCpuUsage();
  std::map<std::string, uint64_t> residentIsolatesByTenant() const;
  // Each live generation, for the secret dictionary: a native generation's lifecycle snapshot names the plan
  // revision of every isolate it holds (loading and retired ones included); any other generation, or a snapshot
  // that cannot be read, is not known.
  std::vector<SecretDictionary::Residents> residentPlans() const;
  // The quarantine process a tenant's trials and (when it is a suspect) calls go to first; "" without one.
  std::string quarantineShard(const std::string& tenant) const;
  // Control-only accounting before an owned grant leaves this owner. This does
  // not create a socket/capability or mark an attempt as submitted.
  void trackExecution(const std::shared_ptr<ProcessCall>& call, const ExecutionGrant& grant,
      const std::string* localDefinition = nullptr);
  std::optional<NativeStartReports::Sender> reserveNativeStart(
      const std::shared_ptr<ProcessCall>& call, uint64_t leaseGeneration);
  std::shared_ptr<ControlNativeExecution<ProcessCall>> prepareDirectExecution(
      const std::shared_ptr<ProcessCall>& call, uint64_t leaseGeneration);
  void bindExecutionHttp(const ExecutionGrant& grant, ExecutionHttpCallbacks callbacks, bool awaitReceipt = false);
  void cancelDirectExecution(std::shared_ptr<ControlNativeExecution<ProcessCall>> owner) noexcept;
  // CONTROL-only hold settlement. The callback stays here; the grant carries
  // its existing reserved terminal publisher. True means positive non-send.
  void bindExecutionTerminal(ExecutionReturnId id, std::function<void(bool)> callback);
  void detachExecutionHttp(ExecutionReturnId id);
  // CONTROL-only: consume already-published native facts before interpreting a
  // transport failure. Does not poll the transport or create retry authority.
  void drainExecutionReports();
  // Runs on CONTROL after a batch of durable budget tickets is returned.
  void setDurableBudgetWake(std::function<void()> wake);
  size_t pendingExecutionReports() const;
  // Final CONTROL-side claim before the grant leaves. Binds the lease once;
  // it neither creates a capability nor submits a native attempt.
  void claimTrackedExecution(const std::shared_ptr<ProcessCall>& call, const ExecutionGrant& grant,
      std::shared_ptr<RequestLease> requestLease);
  // CONTROL fallback for a mailbox grant after the same claim used by handoff.
  OpenEvent openClaimedExecution(std::shared_ptr<ProcessCall> call, ExecutionGrant grant,
      std::shared_ptr<capnp::MallocMessageBuilder> nativeProps = {},
      std::shared_ptr<RequestLease> requestLease = {});
  OpenEvent openTracked(std::shared_ptr<ProcessCall> call, ExecutionGrant grant,
      std::shared_ptr<capnp::MallocMessageBuilder> nativeProps = {},
      kj::Maybe<capnp::Capability::Client> budgetLifetime = kj::none,
      std::shared_ptr<RequestLease> requestLease = {}, std::shared_ptr<void> pendingDurableAdmission = {});
  // Load checks and trials have no published invocation lease/grant.
  OpenEvent open(std::shared_ptr<ProcessCall> call, kj::StringPtr descriptor,
      const std::string& definitionHash,
      std::shared_ptr<capnp::MallocMessageBuilder> nativeProps = {},
      kj::Maybe<capnp::Capability::Client> budgetLifetime = kj::none, bool threadedSql = false,
      std::shared_ptr<RequestLease> requestLease = {}, std::shared_ptr<void> pendingDurableAdmission = {});
  kj::Promise<std::string> stateJson(uint32_t idleMs, kj::Timer& timer) const;
  // Lightweight bounded summary for members/<nodeId>/<epoch>.summary: structural fingerprint (synchronous, excluding
  // moving residentBytes / inFlight) and off-loop RSS snapshot of slot processes plus configuration and sandbox.
  struct SummarySnapshot {
    std::string processesJson;
    std::string configurationJson;
    std::string sandboxJson;
  };
  std::string summaryFingerprint() const;
  kj::Promise<SummarySnapshot> summarySnapshot() const;
  void onSummaryChange(std::function<void()> callback);
  std::string culpritRecordsJson() const;
  std::string placementJson(const std::vector<std::string>& workers);
  // Attached managed sockets also need a terminal event when a durable child
  // dies without first entering recovery.
  enum class Retirement { RECOVERY, WRITER_LOST, CRASH };
  using RetirementCallback = std::function<void(const std::string&, uint64_t, Retirement)>;
  void setRetiring(RetirementCallback callback);
  // A delayed report for an earlier generation must never affect its successor.
  bool recover(const std::string& processId, uint64_t generation, const std::string& reason);

  // Tenant Workers' outbound requests (egress.h): before run(), the node's egress service at `address`
  // (unix:<stack>/run/egress.sock). Every workerd process then gets the external service "egress" (the proxy form)
  // and its own egress token (EGRESS_TOKEN), which the runtime sends with each request and only the runtime holds.
  // `roots`: the certificates each process gets as descriptor 12 (egress-roots.h). Without them TLS over raw connections
  // fails there.
  void enableEgress(std::string address, kj::Maybe<kj::OwnFd> roots);
  // The live generation (slot id, generation) a token belongs to, if any.
  std::optional<EgressSource> egressSource(const std::string& token) const;

  // beginShutdown() stops restarts while accepted trees drain. killBusy() ends
  // work still running at the deadline. closeAll() closes connections, signals
  // the children, escalates after the grace and waits for waitpid.
  // killAll(): the emergency exit, a kill of every live generation.
  struct DrainState {
    bool idle = false, contextsVisible = true;
    uint32_t inFlight = 0;
    size_t openContexts = 0, backgroundContexts = 0, liveGenerations = 0;
    uint64_t clearedContexts = 0;
    std::string json;
  };
  void beginShutdown();
  DrainState drainState(double sinceMonotonicMs, uint32_t periodMs);
  struct Killed { uint32_t calls = 0; size_t contexts = 0; uint32_t processes = 0; };
  Killed killBusy(double sinceMonotonicMs, uint32_t periodMs, const std::string& reason);
  kj::Promise<std::string> closeAll();
  Killed killAll(const std::string& reason);
private:
  void beginExecutionTracking(const std::shared_ptr<ProcessCall>& call, const std::string& definitionHash);
  void validateExecutionGrant(const std::shared_ptr<ProcessCall>& call, const ExecutionGrant& grant) const;
  OpenEvent openOwned(std::shared_ptr<ProcessCall> call, std::string descriptor,
      std::shared_ptr<capnp::MallocMessageBuilder> nativeProps,
      kj::Maybe<capnp::Capability::Client> budgetLifetime, bool threadedSql,
      std::shared_ptr<RequestLease> requestLease, std::shared_ptr<void> pendingDurableAdmission,
      ExecutionLoad load = {});

  std::shared_ptr<ProcessGeneration> ordinaryProcess(
      const std::string& worker, bool quarantine) const;
  std::shared_ptr<ProcessCall> admitDurableAttempt(std::shared_ptr<ProcessGeneration> process);
  class Impl;
  std::unique_ptr<Impl> impl;
};

}  // namespace coworkerd
