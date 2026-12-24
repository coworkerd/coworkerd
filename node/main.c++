#include "asset-layer.h"
#include "caller-lease.h"
#include "catalog/gateway-ingress.h"
#include "catalog/node-admission.h"
#include "catalog/node-deployment.h"
#include "catalog/registration-fence.h"
#include "catalog/usage-fence.h"
#include "catalog/trial-input.h"
#include "catalog/worker-loads.h"
#include "data/active-root.h"
#include "data/cached-position.h"
#include "data/restore-point.h"
#include "data/node-opening.h"
#include "data/departure-store.h"
#include "data/lazy-open.h"
#include "data/upload-scratch.h"
#include "data/writer-channels.h"
#include "invocation-contract.h"
#include "invocation-leases.h"
#include "websocket-handoff-progress.h"
#include "websocket-transport.h"
#include "ordinary-websocket-transport.h"
#include "admission-credits.h"
#include "admission-finish.h"
#include "event-loop.h"
#include "forwarding-loop.h"
#include "binding-rpc.h"
#include "binding-upgrade.h"
#include "http-relay.h"
#include "execution-http.h"
#include "request-counters.h"
#include "rpc-clock.h"
#include "tenant-line.h"
#include "trial-verdict.h"
#include "placement-contract.h"
#include "node-cpu.h"
#include "cpu-capacity.h"
#include "reasons.h"
#include "event-loop-trace.h"
#include "background-value.h"
#include "rpc-error.h"
#include "coworkerd.capnp.h"
#include "config.h"
#include "native-resource-plan.h"
#include "code-package.h"
#include "log-cleaning.h"
#include "log-sink.h"
#include "sql-http-cancellation.h"
#include "support.h"
#include "membership.h"
#include "durable-log.h"
#include "durable-log-port.h"
#include "alarm-schedule.h"
#include "durable-shards.h"
#include "durable-root-guard.h"
#include "parked-websocket.h"
#include "managed-websocket-delivery.h"
#include "object-response.h"
#include "platform-definition.h"
#include "object-state.h"
#include "deployment.h"
#include "desired-state.h"
#include "object-store.h"
#include "state/keys.h"
#include "state/node-bucket.h"
#include "process-pool.h"
#include "async-log.h"
#include "memory-watermark.h"
#include "host-check.h"
#include "memory-observation.h"
#include "egress.h"
#include "egress-lease.h"
#include "json.h"
#include "peer-auth.h"
#include "peer-avoidance.h"
#include "peer-execution.h"
#include "peer-liveness.h"
#include "peer-purpose-router.h"
#include "peer-session-budget.h"
#include "request-lease.h"
#include "tenancy.h"
#include "tenant-manifest.h"
#include "tenants.h"
#include "state/usage-retention.h"
#include "usage.h"
#include "v8-sandbox.h"

#include <capnp/compat/byte-stream.h>
#include <capnp/compat/http-over-capnp.h>
#include <capnp/compat/json.h>
#include <capnp/membrane.h>
#include <capnp/message.h>
#include <capnp/rpc-twoparty.h>
#include <capnp/schema.h>
#include <kj/async-io.h>
#include <kj/async-unix.h>
#include <kj/compat/http.h>
#include <openssl/sha.h>
#include <openssl/rand.h>

#include <algorithm>
#include <array>
#include <cctype>
#include <charconv>
#include <chrono>
#include <cmath>
#include <csignal>
#include <cstdio>
#include <cstdlib>
#include <deque>
#include <filesystem>
#include <fstream>
#include <functional>
#include <thread>
#include <iomanip>
#include <iostream>
#include <limits>
#include <map>
#include <memory>
#include <optional>
#include <random>
#include <netinet/in.h>
#include <unistd.h>
#include <sys/resource.h>
#ifdef __APPLE__
#include <sys/sysctl.h>
#endif
#include <sstream>
#include <cerrno>
#include <cstring>
#include <strings.h>
#include <fcntl.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <set>
#include <string>
#include <string_view>
#include <tuple>
#include <utility>
#include <vector>


namespace rpc = coworkerd::v1::rpc;
namespace fs = std::filesystem;

namespace coworkerd {
// `coworkerd check storage ENDPOINT BUCKET` (storage-probe.c++): the object store's self-check.
int runStorageCheck(int argc, char** argv);
std::function<void(bool)> deferPreparedCpuUsage(const std::shared_ptr<ProcessCall>& call);
}  // namespace coworkerd

namespace {

// The configuration, the helpers and the cleaning both daemons share (common/).
using coworkerd::CollectedResponse;
using coworkerd::DurableSocketResult;
using coworkerd::socketLimitCode;
using coworkerd::ServerConfig;
using coworkerd::SecretRedactions;
using coworkerd::bearerRefusal;
using coworkerd::cleanReason;
using coworkerd::clockOffsetMsForTest;
using coworkerd::executableArgument;
using coworkerd::executableDirectory;
using coworkerd::jsonEscape;
using coworkerd::launcherSha256;
using coworkerd::monotonicTimeMs;
using coworkerd::readFile;
using coworkerd::runLogClock;
using coworkerd::rpcFailureCode;
using coworkerd::safeName;
using coworkerd::secretRedactions;
using coworkerd::sendUnauthorized;
using coworkerd::sha256Hex;
using coworkerd::tagRpcError;
using coworkerd::trialClean;
using coworkerd::versionJson;
using coworkerd::versionText;
using coworkerd::wallTimeMsForTest;

class AsyncLogCallback final: public kj::ExceptionCallback {
public:
  void logMessage(kj::LogSeverity severity, const char* file, int line, int depth, kj::String&& text) override {
    // Match KJ's original stderr format, through the complete-line sink. An exception KJ logs may
    // carry what a Worker threw: secret values hidden, and one line (no forged line from a
    // newline in a Worker's message). Unlike a reason it keeps its length and paths: a diagnostic.
    auto message = kj::str(kj::repeat('_', depth), file, ":", line, ": ", severity, ": ", text);
    std::cerr << coworkerd::cleanLogDiagnostic(std::string(message.begin(), message.size())) << '\n';
  }
};

bool validSha256(const std::string& value) {
  return value.size() == SHA256_DIGEST_LENGTH * 2 &&
      std::all_of(value.begin(), value.end(), [](unsigned char ch) {
    return (ch >= '0' && ch <= '9') || (ch >= 'a' && ch <= 'f');
  });
}

// The path of a request to the source socket, without the scheme and authority and without its query (requestPath()
// below is the same for the request targets a Binding call carries; this one is needed before it).
std::string sourceRequestPath(kj::StringPtr rawUrl) {
  std::string path = std::string(rawUrl.cStr()).substr(0, std::string(rawUrl.cStr()).find('?'));
  auto scheme = path.find("://");
  if (scheme != std::string::npos) {
    auto pathStart = path.find('/', scheme + 3);
    path = pathStart == std::string::npos ? "/" : path.substr(pathStart);
  }
  return path;
}
std::string queryParameter(kj::StringPtr rawUrl, std::string_view name, bool required = true,
    std::string_view expectedPath = "/v1/source") {
  std::string url = rawUrl.cStr();
  auto queryStart = url.find('?');
  KJ_REQUIRE(queryStart != std::string::npos, "source request query is required");
  const auto path = sourceRequestPath(rawUrl);
  KJ_REQUIRE(path == expectedPath, "unknown source path", path.c_str());

  auto query = std::string_view(url).substr(queryStart + 1);
  while (!query.empty()) {
    auto separator = query.find('&');
    auto part = query.substr(0, separator);
    auto equals = part.find('=');
    if (equals != std::string_view::npos && part.substr(0, equals) == name) {
      // Percent-decoded: the runtime's URLSearchParams writes a full name's '/' as %2F.
      std::string value;
      const auto raw = part.substr(equals + 1);
      for (size_t i = 0; i < raw.size(); ++i) {
        auto hex = [](char c) { return c >= '0' && c <= '9' ? c - '0' : c >= 'a' && c <= 'f' ? c - 'a' + 10 : c >= 'A' && c <= 'F' ? c - 'A' + 10 : -1; };
        if (raw[i] == '%' && i + 2 < raw.size() && hex(raw[i + 1]) >= 0 && hex(raw[i + 2]) >= 0) {
          value += static_cast<char>(hex(raw[i + 1]) * 16 + hex(raw[i + 2]));
          i += 2;
        } else {
          value += raw[i];
        }
      }
      return value;
    }
    if (separator == std::string_view::npos) break;
    query.remove_prefix(separator + 1);
  }
  if (!required) return {};
  KJ_FAIL_REQUIRE("missing source query parameter", std::string(name).c_str());
}

uint64_t environmentUnsigned(
    const char* name,
    uint64_t defaultValue,
    uint64_t maximum) {
  const char* raw = std::getenv(name);
  if (raw == nullptr) return defaultValue;
  std::string value(raw);
  KJ_REQUIRE(!value.empty(), "environment value is empty", name);
  size_t parsed = 0;
  uint64_t result = 0;
  try {
    result = std::stoull(value, &parsed, 10);
  } catch (const std::exception&) {
    KJ_FAIL_REQUIRE("environment value is not an unsigned integer", name, value.c_str());
  }
  KJ_REQUIRE(parsed == value.size(), "environment value has trailing characters", name);
  KJ_REQUIRE(result <= maximum, "environment value is too large", name, result, maximum);
  return result;
}

std::optional<bool> placementReadingForTest(const char* name, uint32_t threshold) {
  const auto permille = environmentUnsigned(name, UINT64_MAX, 1000);
  if (permille == UINT64_MAX) return std::nullopt;
  return permille >= threshold;
}

enum class LeaseMode {
  NAIVE,
  CORRECT,
};

struct LeaseConfig {
  static constexpr uint64_t ALARM_WALL_MS = 15 * 60 * 1000;
  LeaseMode mode;
  uint32_t defaultSubrequests;
  uint64_t ttlMs;
  uint64_t alarmWallMs;

  // The naive lease is a test-only counterexample: only the explicit command-line switch
  // --experimental-naive-lease selects it. COWORKERD_LEASE_MODE may still say "correct".
  static LeaseConfig fromEnvironment(bool experimentalNaive) {
    const char* rawMode = std::getenv("COWORKERD_LEASE_MODE");
    std::string mode = rawMode == nullptr ? "correct" : rawMode;
    if (mode == "naive") {
      KJ_FAIL_REQUIRE("COWORKERD_LEASE_MODE=naive is no longer accepted: the naive lease is a test-only counterexample, "
          "selected by the command-line switch --experimental-naive-lease alone");
    }
    KJ_REQUIRE(mode == "correct", "COWORKERD_LEASE_MODE must be correct", mode.c_str());
    auto ttlMs = environmentUnsigned(
        "COWORKERD_LEASE_TTL_MS", 30'000, 86'400'000);
    KJ_REQUIRE(ttlMs > 0, "COWORKERD_LEASE_TTL_MS must be positive");
    auto alarmWallMs = coworkerd::alarmWallOverrideForTest(ALARM_WALL_MS).value_or(ALARM_WALL_MS);
    if (std::getenv("COWORKERD_SUBREQUEST_GRANT") != nullptr) {
      std::cerr << "[server] COWORKERD_SUBREQUEST_GRANT is ignored: calls use the callee's own subrequest limit\n";
    }
    return {
      experimentalNaive ? LeaseMode::NAIVE : LeaseMode::CORRECT,
      static_cast<uint32_t>(environmentUnsigned(
          "COWORKERD_SUBREQUEST_BUDGET", coworkerd::DEFAULT_SUBREQUEST_LIMIT, coworkerd::MAX_SUBREQUEST_LIMIT)),
      ttlMs,
      alarmWallMs,
    };
  }

  bool naive() const {
    return mode == LeaseMode::NAIVE;
  }
};

double remainingLeaseMs(double expiresAtMonotonicMs) {
  return coworkerd::remainingLeaseMs(expiresAtMonotonicMs, monotonicTimeMs());
}

bool requestLeaseEnded(const std::shared_ptr<coworkerd::RequestLease>& lease) {
  return lease && lease->remainingMs() == 0;
}

using coworkerd::VersionDefinition;
using coworkerd::VersionPin;
using coworkerd::catalog::WorkerSource;
using coworkerd::catalog::WorkerLoads;
using coworkerd::VersionPins;
using coworkerd::SharedVersionPins;

struct PeerDefinition {
  std::string serverId;
  std::string address;
};

struct PlacementDefinition {
  std::string workerId;
  std::string serverId;
};

using coworkerd::OpenEvent;
using coworkerd::InvocationLeaseGeneration;
using coworkerd::InvocationLeaseState;
// `reason`, when set, says why instead of "no ready ... process" (nothing was sent either way).
struct ProcessUnavailable {
  bool quarantine = false;
  std::string reason;
  bool secretDictionary = false;
  bool completionMemory = false;
};
// A trial probe that was never sent (TrialService::probe()).
constexpr kj::Exception::DetailTypeId TRIAL_NOT_SENT_DETAIL = 0x6f1c2e94a7d35b08ull;
struct DurableDispatchRefused { coworkerd::DurableLog::ObjectReady result; };

// Capture request stages without writing a log line at each measurement point.
// All timestamps use the Server's monotonic clock; output is flushed as one line.
struct PathTiming {
  std::string kind, target, invocationId, treeId;
  double started = monotonicTimeMs();
  std::vector<std::pair<std::string, double>> stages;
  bool emitted = false;
  explicit PathTiming(std::string kind): kind(std::move(kind)) { mark("received"); }
  void mark(std::string stage) { stages.emplace_back(std::move(stage), monotonicTimeMs()); }
  void emit() {
    if (emitted) return;
    emitted = true;
    std::ostringstream out;
    out << std::setprecision(17) << "[path-time] {\"kind\":\"" << kind
        << "\",\"target\":\"" << jsonEscape(target) << "\",\"invocationId\":\"" << invocationId
        << "\",\"treeId\":\"" << treeId << "\",\"startedMonotonicMicros\":" << started * 1000
        << ",\"observedAtUnixMs\":" << wallTimeMsForTest() << ",\"stages\":[";
    for (size_t i = 0; i < stages.size(); ++i) {
      if (i) out << ',';
      out << "{\"stage\":\"" << stages[i].first << "\",\"elapsedMicros\":" << (stages[i].second - started) * 1000 << '}';
    }
    out << "]}";
    std::cout << out.str() << std::endl;
  }
};
using SharedPathTiming = std::shared_ptr<PathTiming>;
SharedPathTiming pathTiming(std::string kind) {
  return std::getenv("COWORKERD_PATH_TIMING") ? std::make_shared<PathTiming>(std::move(kind)) : nullptr;
}
void pathMark(const SharedPathTiming& timing, const char* stage) { if (timing) timing->mark(stage); }

struct ExecutionRecord {
  uint64_t sequence;
  std::string processId;
  uint64_t processGeneration;
  std::string treeId;
  std::string invocationId;
  std::string target;
  std::string kind;
  std::string parentInvocationId;
  uint64_t callSequence;
  uint64_t orderSequence;
  uint32_t subrequestLimit;
  uint16_t depth;
  double expiresAtMonotonicMs;
  std::string ingressServerId;
  bool coldStart = false;
  bool dispatched = true;
  InvocationLeaseGeneration leaseGeneration{};
  std::shared_ptr<coworkerd::NativeInvocationOutcomes> nativeOutcomes;
};

const char* nativeOpenOutcomeName(coworkerd::NativeOpenAttempt::Outcome outcome) {
  using Outcome = coworkerd::NativeOpenAttempt::Outcome;
  switch (outcome) {
    case Outcome::QUEUED: return "queued";
    case Outcome::NOT_SENT: return "notSent";
    case Outcome::PENDING_RECEIPT: return "pendingReceipt";
    case Outcome::REFUSED: return "refused";
    case Outcome::PREPARED: return "prepared";
    case Outcome::UNCERTAIN: return "uncertain";
  }
  KJ_UNREACHABLE;
}

struct DebitRecord {
  uint64_t sequence;
  std::string treeId;
  std::string parentInvocationId;
  std::string target;
  std::string targetServerId;
  uint32_t charged;
  uint32_t remainingAfter;
  uint16_t depth;
  double expiresAtMonotonicMs;
};

class InvocationBudgetLifetime final: public rpc::InvocationBudgetLifetime::Server {
public:
  explicit InvocationBudgetLifetime(std::function<void()> release): release(std::move(release)) {}
  ~InvocationBudgetLifetime() noexcept { release(); }
private:
  std::function<void()> release;
};

using NativeProps = std::shared_ptr<capnp::MallocMessageBuilder>;
NativeProps copyNativeProps(capnp::AnyPointer::Reader value) {
  if (value.isNull()) return {};
  auto message = std::make_shared<capnp::MallocMessageBuilder>();
  message->initRoot<capnp::AnyPointer>().set(value);
  return message;
}

struct ChildAllocation {
  std::string treeId;
  std::string parentInvocationId;
  uint64_t callSequence;
  uint64_t orderSequence;
  uint32_t charged;
  uint32_t remainingAfter;
  uint16_t depth;
  double expiresAtMonotonicMs;
  SharedVersionPins pins;
  bool ingressRoot = false;
  std::string ingressServerId;
  SharedPathTiming timing;
  std::string entrypoint;
  NativeProps nativeProps;
  std::shared_ptr<coworkerd::RequestLease> requestLease;
  bool webSocketUpgrade = false;
  std::shared_ptr<const coworkerd::OutboundPolicyInvocation> outboundPolicy;
  // CONTROL-only fallback: props stay on the accepting loop for a local grant.
  // Fetch them only if an existing remote/compatibility adapter needs them.
  std::function<kj::Promise<NativeProps>()> fallbackProps;
  // Local placement attempts retain this across retries. The peer request
  // carries only stored pins and never a view of the sending node.
  std::shared_ptr<const WorkerSource> workerSource;
};

// A request to a Durable Object (docs/compatibility.md, section 7): the object's namespace, id and class, and how many
// Durable Object calls led to it (0 from a stateless Worker; a call from an object adds one to that object's). Once its
// shard's owner is known: the shard, the epoch the owner holds it at and the owner's data epoch for it
// (durable-shards.h).
struct DurableTarget {
  std::string namespaceId, objectId, className;
  uint16_t hops = 0;
  uint32_t shard = 0;
  uint64_t shardEpoch = 0, dataEpoch = 0;
  // A tenant's database (the D1 shape): its tenant and name. Its owner's backend selects the local SQL class.
  std::string tenant, database;
  // This request is the object's alarm, scheduled for this time (Unix milliseconds); 0 otherwise, with how many
  // times its handler has already been tried.
  uint64_t alarmAtUnixMs = 0;
  uint32_t alarmRetryCount = 0;
  uint32_t alarmFacetId = 1;
  bool clearAlarm = false;
  struct SocketEvent {
    std::string id;
    uint64_t frame;
    uint32_t facet;
    std::optional<uint64_t> autoResponseTime;
    coworkerd::ManagedWebSocketFrame metadata;
  };
  std::optional<SocketEvent> socket;
  std::optional<coworkerd::PlatformClassRef> platformClass;
  std::optional<double> sqlDeadline;
  std::optional<std::string> actorName;
  bool isDatabase() const { return !database.empty(); }
  std::string key() const { return namespaceId + "/" + objectId; }
};

struct DurableSocketEvent {
  coworkerd::DurableLog::ObjectIdentity object;
  DurableTarget::SocketEvent socket;
  std::optional<VersionPin> pin;
};
using DurableSocketDispatch = std::function<kj::Promise<DurableSocketResult>(
    coworkerd::ManagedWebSocketDelivery, kj::Own<coworkerd::ManagedWebSocketUpload>)>;
using coworkerd::waitForSocketTestGate;
constexpr auto MANAGED_SOCKET_HEADER = coworkerd::MANAGED_WEBSOCKET_HEADER;
constexpr auto SOCKET_HANDOFF_PREFIX = coworkerd::WEBSOCKET_HANDOFF_PREFIX;
constexpr auto SOCKET_HANDOFF_OFFER_LIFETIME = coworkerd::WEBSOCKET_HANDOFF_OFFER_LIFETIME;

struct SocketHandoffParent {
  std::string invocationId;
  InvocationLeaseGeneration generation;
  bool matches(std::string_view invocation, InvocationLeaseGeneration leaseGeneration) const {
    return invocationId == invocation && generation == leaseGeneration;
  }
};
struct PeerSocketHandoffOffer {
  std::string nonce;
  rpc::PeerSocketHandoff::Client receipt;
};
class PeerSocketHandoffSession {
public:
  explicit PeerSocketHandoffSession(const coworkerd::PeerAuth& auth)
      : auth(auth), signingGeneration(auth.signingGeneration()) {}
  bool isCurrent() const { return signingGeneration == auth.signingGeneration(); }

private:
  const coworkerd::PeerAuth& auth;
  const uint64_t signingGeneration;
};
class WebSocketRelay;
struct PeerSocketHandoffAttempt {
  bool sessionIsCurrent() const {
    if (loopOffer) return loopOffer->current(auth->signingGeneration());
    const auto current = peerSession.lock();
    return current && current->isCurrent();
  }

  std::string nonce, node;
  uint64_t nodeEpoch = 0;
  double expiresAt = 0;
  WebSocketRelay* binding = nullptr;
  kj::Own<void> session;
  std::weak_ptr<const PeerSocketHandoffSession> peerSession;
  std::shared_ptr<coworkerd::RemoteSocketOffer> loopOffer;
  const coworkerd::PeerAuth* auth = nullptr;
  kj::Maybe<rpc::IngressExecutionControl::AcceptingWebSocket::Client> loopBinding;
  rpc::PeerSocketHandoffTransport::Client home = nullptr;
  bool homeReady = false, committed = false;
  coworkerd::WebSocketHandoffProgress readiness;
  kj::PromiseFulfillerPair<void> retired = kj::newPromiseAndFulfiller<void>();
};
bool validSocketHandoffNonce(std::string_view nonce) {
  return nonce.size() == 32 && std::all_of(nonce.begin(), nonce.end(), [](char digit) {
    return (digit >= '0' && digit <= '9') || (digit >= 'a' && digit <= 'f');
  });
}
// More Durable Object calls than this in a row are refused (DO_HOP_LIMIT).
constexpr uint16_t MAX_DURABLE_HOPS = 8;
constexpr uint16_t MAX_BINDING_DEPTH = 8;
enum class SubrequestKind { worker, object, d1 };

using coworkerd::InvocationRejection;
using coworkerd::InvocationAttempt;

// A load failure is the version's own and the same everywhere -- except a code package
// this Server could not get or verify, which another Server (another cache) may have.
using coworkerd::PACKAGE_UNAVAILABLE;
bool rerouteAfter(const InvocationRejection& refusal) {
  if (refusal.code == "PROCESS_UNAVAILABLE" || coworkerd::placementSaturationRefusal(refusal.code))
    return refusal.status == 503 && refusal.notExecuted && refusal.retryable;
  return refusal.code != "PROCESS_MEMORY_PRESSURE" && coworkerd::placementRetryable(refusal.code, refusal.category);
}

class ServerCore;
struct AdmissionSlot {
  coworkerd::AdmissionCredits::Reservation credit;
  kj::Own<coworkerd::NativeExecutionByteCredit> memory;
  InvocationLeaseGeneration leaseGeneration{};
  std::shared_ptr<coworkerd::ProcessCall> process;
  std::shared_ptr<coworkerd::RequestLease> requestLease;
  std::shared_ptr<const WorkerSource> workerSource;
  bool closeLeaseOnFinish = false;
  bool outboundPolicy = false;
  SharedPathTiming timing;
  std::string entrypoint;
  // An ingress root's (here or forwarded from another ingress), and that ingress: its response may become a WebSocket
  // connection (AdmissionHttpService), which gives the slot back at the 101.
  ServerCore* server = nullptr;
  bool root = false;
  std::string ingressNodeId;
  // Presence means a peer ingress root. Older ingress nodes leave the hint false.
  std::optional<bool> peerIngressUpgrade;
  // The upgrade decision can outlive the process's request-finished report.
  kj::Own<void> pendingUpgrade;
  // A request to a Durable Object (DurableDispatch): its response may become a WebSocket connection too, and its outcome
  // -- the response's status, or the code of a failure before it -- goes to `outcome` once.
  bool durable = false;
  bool threadedSql = false;
  coworkerd::DurableLog::ObjectIdentity durableObject;
  coworkerd::DurableLogPort* durableLog = nullptr;
  coworkerd::DurableLogPort::ObjectHold objectHold;
  std::shared_ptr<coworkerd::DurableLogPort::ObjectHold> pendingObjectHold;
  struct ObjectActivity { std::string key; uint16_t hops; };
  std::optional<ObjectActivity> objectActivity;
  std::string durableDefinition;
  std::shared_ptr<const VersionPin> durablePin;
  std::optional<SocketHandoffParent> socketHandoffParent;
  kj::Own<coworkerd::ManagedSocketOutput> socketOutput;
  std::optional<PeerSocketHandoffOffer> peerSocketHandoff;
  std::function<void(uint status, const std::string& code)> outcome;
  // Only the platform runtime receives this receipt. A tenant response cannot
  // turn an uncertain execution into a refusal that placement may retry.
  std::string dispatchReceipt, rejectionReason, rejectionCode, rejectionCategory;
  double deadline = 0;
  bool decided = false, notExecuted = false, capacityRejected = false;
  std::function<void(bool)> executionDecision;
  void decide(bool executed) {
    if (decided) return;
    decided = true;
    notExecuted = !executed;
    if (notExecuted && process) process->dispatched = false;
    if (executionDecision) { auto callback = std::move(executionDecision); callback(executed); }
  }
  void report(uint status, const std::string& code) {
    if (status != 0 && process && process->nativeOutcomes && process->nativeOutcomes->httpStatus == 0) {
      process->nativeOutcomes->httpStatus = status;
      process->nativeOutcomes->resultUncertain = code == "RESULT_UNCERTAIN";
    }
    if (outcome) { auto callback = std::move(outcome); outcome = {}; callback(status, code); }
  }
  explicit AdmissionSlot(coworkerd::AdmissionCredits::Reservation credit,
      kj::Own<coworkerd::NativeExecutionByteCredit> memory)
      : credit(std::move(credit)), memory(kj::mv(memory)) {}
  ~AdmissionSlot() { finish(); report(0, ""); }
  void beginObjectActivity(std::string key, uint16_t hops);
  void markDurableResponseComplete() {
    process->markDurableResponseComplete();
    credit.returnAdmission();
  }
  void finish();
  NativeProps nativeProps;
};

std::string refusalBody(const InvocationRejection& refusal, double deadline, bool d1Error = false);

rpc::EventDispatcher::Client trackAdmission(rpc::EventDispatcher::Client dispatcher,
    std::shared_ptr<AdmissionSlot> slot, capnp::HttpOverCapnpFactory& factory, const kj::HttpHeaderTable& headers,
    capnp::CapabilityServerSet<rpc::EventDispatcher>& localDispatchers,
    coworkerd::ExecutionHttpCallbacks httpEvents = {});

// The outcome of the load check before a dispatch (ServerCore::loadCheck).
struct LoadCheck {
  std::optional<InvocationRejection> refusal;
  uint64_t sequence = 0;    // reserved for the call the check loaded for (0: no check ran)
  bool coldLoaded = false;  // the check loaded the version for that call
};

struct PendingThreadedLoad {
  PendingThreadedLoad(kj::Promise<void> signal, kj::Own<kj::PromiseFulfiller<void>> fulfiller)
      : done(kj::mv(signal).fork()), fulfiller(kj::mv(fulfiller)) {}
  kj::ForkedPromise<void> done;
  kj::Own<kj::PromiseFulfiller<void>> fulfiller;
  std::optional<LoadCheck> result;
};

// The shared trial verdict and the cleaning of its message (trialClean,
// log-cleaning.h); the load check before a dispatch classifies and cleans with them.
using coworkerd::TrialVerdict;
using coworkerd::classifyTrialFailure;
using coworkerd::classifyLoadRejection;
using coworkerd::callPathPlatformFailure;

void phaseTiming(const char* stage, double started, const std::shared_ptr<coworkerd::ProcessCall>& call = {});

// ---- Inbound WebSocket connections (docs/compatibility.md, section 7) ----
// A connection is a request whose Worker answered 101. It has a relay on the node whose ingress holds the client's
// connection and one on the node that executes the Worker. When both roles are local, a single relay can serve both.
// The registry lets a draining node or a retiring process generation tell its relays to go away (1001).
// Ingress upgrades share one allowance across all tenants.
class WebSocketRegistry final {
public:
  enum class Role { INGRESS, EXECUTION };
  static const char* roleName(Role role) { return role == Role::INGRESS ? "ingress" : "execution"; }
  class Relay {
  public:
    virtual void goAway(const std::string& cause) = 0;
    virtual const coworkerd::DurableLog::ObjectIdentity* durableIdentity() const = 0;
    virtual void continueHome(uint64_t term) {}
    virtual std::string_view managedId() const { return {}; }
    virtual const char* managedRoute() const { return "managed"; }
    virtual std::string_view peerNode() const = 0;
    virtual bool parked() const { return false; }
    virtual bool matchesDurableDefinition(const DurableTarget&, std::string_view) const { return false; }
    Role role = Role::INGRESS;
    bool alsoIngress = false;
    bool serves(Role requested) const { return role == requested || (alsoIngress && requested == Role::INGRESS); }
    std::string tenant, processId;
    uint64_t generation = 0;
  protected:
    ~Relay() = default;
  };
  struct HandoffProof {
    Relay* ready = nullptr;
    kj::Maybe<kj::Promise<std::string>> awaitingHome;
    double expiresAt = 0;
    std::shared_ptr<PeerSocketHandoffAttempt> peer;
  };
  // What a relay counted when it ended: the close code its outer side ended with (1006: no close frame), who closed
  // first, why the node ended it, its messages.
  struct Ended {
    uint16_t code = 1006;
    std::string direction, cause;
    uint64_t toWorker = 0, toClient = 0;
  };
  WebSocketRegistry(uint32_t ingressLimit, bool limitedByDescriptors, uint64_t frameLimit,
      std::shared_ptr<coworkerd::NativeExecutionByteBudget> frameMemory)
      : ingressLimit(ingressLimit), limitedByDescriptors(limitedByDescriptors), frames(std::make_shared<coworkerd::DurableSocketFrameBudget>(frameLimit)),
        frameMemory(std::move(frameMemory)) {}
  uint32_t limit() const { return ingressLimit; }
  uint32_t inUse() const { return ingressInUse; }
  const char* fullReason() const {
    return limitedByDescriptors ? "node descriptors" : "the node's ingress WebSocket capacity is full";
  }
  void noteRefusal(const std::string& tenant) { ++refusedByTenant[tenant]; }
  const std::shared_ptr<coworkerd::DurableSocketFrameBudget>& frameBudget() const { return frames; }
  kj::Maybe<kj::WebSocket::Message> copyOutput(rpc::ThreadedSocketFrame::Reader frame) {
    return coworkerd::copyManagedSocketOutput(frame, frameMemory);
  }
  void accountReceive(kj::WebSocket& socket) {
    KJ_REQUIRE(socket.setReceiveAllocator(coworkerd::webSocketReceiveAllocator(frameMemory)),
        "WebSocket endpoint lacks a budgeted decoder");
  }
  // Reserve before dispatch so that upgrades in progress and open connections both count.
  bool reserve(const std::string& tenant) {
    if (ingressInUse >= ingressLimit) {
      noteRefusal(tenant);
      return false;
    }
    ++places[tenant];
    ++ingressInUse;
    return true;
  }
  void release(const std::string& tenant) {
    auto found = places.find(tenant);
    KJ_ASSERT(found != places.end() && found->second > 0 && ingressInUse > 0, "WebSocket place underflow");
    if (--found->second == 0) places.erase(found);
    --ingressInUse;
  }
  void opened(Relay& relay) {
    relays.insert(&relay);
    if (const auto id = relay.managedId(); !id.empty()) {
      KJ_ASSERT(managed.emplace(std::string(id), &relay).second);
      auto& object = *relay.durableIdentity();
      byObject[{object.namespaceId, object.objectId}].insert(&relay);
    }
    for (auto role : {Role::INGRESS, Role::EXECUTION}) {
      if (!relay.serves(role)) continue;
      ++open[index(role)][relay.tenant];
      ++openedTotal[index(role)];
    }
  }
  void openLocalIngress(Relay& relay) {
    KJ_ASSERT(relays.contains(&relay) && !relay.serves(Role::INGRESS));
    relay.alsoIngress = true;
    ++open[index(Role::INGRESS)][relay.tenant];
    ++openedTotal[index(Role::INGRESS)];
  }
  void transferLocalIngress(Relay& from, Relay& to) {
    KJ_ASSERT(from.alsoIngress && !to.serves(Role::INGRESS) && from.tenant == to.tenant);
    from.alsoIngress = false;
    to.alsoIngress = true;
  }
  void splicePeerRelay(Relay& original, Relay& replacement) {
    KJ_ASSERT(original.tenant == replacement.tenant && original.managedId().empty() && replacement.managedId().empty());
    auto entry = relays.extract(&original);
    KJ_ASSERT(!entry.empty());
    entry.value() = &replacement;
    KJ_ASSERT(relays.insert(std::move(entry)).inserted);
    for (auto role : {Role::INGRESS, Role::EXECUTION}) {
      if (original.serves(role) && !replacement.serves(role)) {
        auto& tenants = open[index(role)];
        auto found = tenants.find(original.tenant);
        KJ_ASSERT(found != tenants.end());
        if (--found->second == 0) tenants.erase(found);
      } else if (replacement.serves(role) && !original.serves(role)) {
        ++open[index(role)][replacement.tenant];
        ++openedTotal[index(role)];
      }
    }
  }
  void closed(Relay& relay, const Ended& ended, const std::optional<Ended>& localIngress = {},
      bool handedOff = false) {
    relays.erase(&relay);
    if (const auto id = relay.managedId(); !id.empty()) {
      managed.erase(std::string(id));
      auto& object = *relay.durableIdentity();
      auto found = byObject.find({object.namespaceId, object.objectId});
      found->second.erase(&relay);
      if (found->second.empty()) byObject.erase(found);
    }
    for (auto role : {Role::INGRESS, Role::EXECUTION}) {
      if (!relay.serves(role)) continue;
      auto& tenants = open[index(role)];
      if (auto found = tenants.find(relay.tenant); found != tenants.end() && --found->second == 0) tenants.erase(found);
      if (handedOff) continue;
      auto& totals = closedTotals[index(role)];
      const auto& result = role == Role::INGRESS && localIngress ? *localIngress : ended;
      ++totals.codes[std::to_string(result.code)];
      if (!result.cause.empty()) ++totals.causes[result.cause];
      totals.toWorker += result.toWorker;
      totals.toClient += result.toClient;
    }
  }
  Relay* managedSocket(std::string_view id) {
    const auto found = managed.find(id);
    return found == managed.end() ? nullptr : found->second;
  }
  std::string offerHandoff(const SocketHandoffParent& parent, std::shared_ptr<PeerSocketHandoffAttempt> peer = {}) {
    std::array<unsigned char, coworkerd::WEBSOCKET_HANDOFF_NONCE_SIZE / 2> random;
    if (RAND_bytes(random.data(), random.size()) != 1) return {};
    static constexpr char HEX[] = "0123456789abcdef";
    std::string nonce;
    for (auto byte : random) {
      nonce += HEX[byte >> 4];
      nonce += HEX[byte & 15];
    }
    const auto expiresAt = monotonicTimeMs() + double(SOCKET_HANDOFF_OFFER_LIFETIME / kj::MILLISECONDS);
    if (peer) {
      peer->nonce = nonce;
      peer->expiresAt = expiresAt;
    }
    if (!handoffOffers.emplace(nonce, HandoffOffer{parent, expiresAt, std::move(peer)}).second) return {};
    return nonce;
  }
  void expireHandoff(std::string_view nonce) {
    if (auto found = handoffOffers.find(nonce); found != handoffOffers.end()) {
      ++handoffOutcomes["expired"];
      if (found->second.awaitingHome && found->second.awaitingHome->isWaiting()) {
        found->second.awaitingHome->fulfill(std::string());
      }
      handoffOffers.erase(found);
    }
  }
  void acknowledgeHandoffHome(std::string_view nonce, Relay& home) {
    auto offer = currentHandoff(nonce);
    if (offer == handoffOffers.end() || offer->second.peer) return;
    offer->second.home = &home;
    if (offer->second.awaitingHome && offer->second.awaitingHome->isWaiting()) {
      offer->second.awaitingHome->fulfill(std::string(home.managedId()));
    }
    recordHandoffProofs(offer);
  }
  void acknowledgePeerHandoffHome(std::string_view nonce, kj::Maybe<rpc::PeerSocketHandoffTransport::Client> transport) {
    auto offer = currentHandoff(nonce);
    if (offer == handoffOffers.end() || !offer->second.peer || offer->second.peerHome) return;
    offer->second.peerHome = true;
    KJ_IF_SOME(home, transport) {
      offer->second.peer->home = kj::mv(home);
      offer->second.peer->homeReady = true;
      offer->second.peer->readiness.notify();
    }
    recordHandoffProofs(offer);
  }
  bool canPrepareOrdinaryHandoff(
      std::string_view nonce, const std::string& invocation, InvocationLeaseGeneration generation) {
    if (nonce.empty()) return false;
    auto offer = currentHandoff(nonce);
    return offer != handoffOffers.end() && !offer->second.ordinary && offer->second.parent.matches(invocation, generation);
  }
  HandoffProof proveOrdinaryHandoff(
      std::string_view nonce, const std::string& invocation, InvocationLeaseGeneration generation) {
    auto offer = currentHandoff(nonce);
    if (offer == handoffOffers.end()) return {};
    if (!offer->second.parent.matches(invocation, generation)) {
      ++handoffOutcomes["ordinary-attempt-mismatch"];
      return {};
    }
    if (offer->second.ordinary) {
      ++handoffOutcomes["ordinary-replayed"];
      return {};
    }
    offer->second.ordinary = true;
    if (auto peer = offer->second.peer) {
      recordHandoffProofs(offer);
      HandoffProof proof;
      proof.peer = std::move(peer);
      return proof;
    }
    auto* home = offer->second.home;
    const auto expiresAt = offer->second.expiresAt;
    if (home == nullptr) {
      auto ready = kj::newPromiseAndFulfiller<std::string>();
      offer->second.awaitingHome = kj::mv(ready.fulfiller);
      return {nullptr, kj::mv(ready.promise), expiresAt};
    }
    recordHandoffProofs(offer);
    return {home, kj::none, expiresAt};
  }
  void checkReplayedHandoffForTest(std::string_view nonce, const std::string& invocation,
      InvocationLeaseGeneration generation) {
    if (const auto* test = std::getenv("COWORKERD_DO_TEST_LIFECYCLE_DIR")) {
      std::error_code error;
      if (fs::exists(fs::path(test) / "check-replayed-socket-proof", error)) {
        auto noHandoff = [](const HandoffProof& proof) {
          KJ_REQUIRE(proof.ready == nullptr && proof.awaitingHome == kj::none && !proof.peer,
              "a test replay created a second handoff");
        };
        auto previous = std::exchange(ordinaryHandoffProofForTest, std::string(nonce));
        if (!previous.empty() && previous != nonce) noHandoff(proveOrdinaryHandoff(previous, invocation, generation));
        noHandoff(proveOrdinaryHandoff(nonce, invocation, generation));
      }
    }
  }
  void recordHandoffDisposition(std::string_view disposition) { ++handoffDispositions[std::string(disposition)]; }
  std::optional<std::string> managedSocketState(std::string_view id) const {
    const auto found = managed.find(id);
    if (found == managed.end()) return std::nullopt;
    const auto& relay = *found->second;
    return "{\"id\":\"" + jsonEscape(std::string(id)) + "\",\"route\":\"" + relay.managedRoute() + "\",\"parked\":" +
        (relay.parked() ? "true" : "false") + ",\"peerNodeId\":\"" +
        jsonEscape(std::string(relay.peerNode())) + "\",\"processId\":\"" +
        jsonEscape(relay.processId) + "\"}";
  }
  const std::set<Relay*>& managedObject(const std::string& ns, const std::string& object) const {
    static const std::set<Relay*> empty;
    auto found = byObject.find({ns, object});
    return found == byObject.end() ? empty : found->second;
  }
  bool validateSocketDefinition(const DurableTarget& target, std::string_view definition) {
    bool valid = !target.socket;
    for (auto* relay : managedObject(target.namespaceId, target.objectId)) {
      if (relay->matchesDurableDefinition(target, definition)) {
        if (target.socket && relay->managedId() == target.socket->id) valid = true;
      } else {
        relay->goAway("definition-changed");
      }
    }
    return valid;
  }
  void goAwayNamespaces(const std::vector<std::string>& namespaces) {
    goAwayWhere("definition-changed", [&](const Relay& relay) {
      auto* object = relay.durableIdentity();
      return object && std::find(namespaces.begin(), namespaces.end(), object->namespaceId) != namespaces.end();
    });
  }
  // Every relay here (the drain), or those executing on one process generation (its rotation), told to go away.
  uint32_t goAway(const std::string& cause) { return goAwayWhere(cause, [](const Relay&) { return true; }, true); }
  // Those executing on the durable processes (d0, ...): this node no longer owns their objects.
  uint32_t goAwayDurable(const std::string& cause) {
    return goAwayWhere(cause, [](const Relay& relay) { return relay.role == Role::EXECUTION && relay.processId.starts_with("d"); });
  }
  uint32_t goAwayGeneration(const std::string& processId, uint64_t generation, const std::string& cause) {
    return goAwayWhere(cause, [&](const Relay& relay) {
      return relay.role == Role::EXECUTION && relay.processId == processId && relay.generation == generation;
    });
  }
  void continueShard(const std::string& ns, uint32_t shard, uint64_t term, uint64_t prior, uint64_t dataEpoch) {
    for (auto* relay: relays) {
      auto* object = relay->durableIdentity();
      if (object && object->namespaceId == ns && object->shard == shard &&
          object->shardEpoch == prior && object->dataEpoch == dataEpoch) relay->continueHome(term);
    }
  }
  uint32_t goAwayShard(const std::string& namespaceId, uint32_t shard) {
    return goAwayWhere("owner-expired", [&](const Relay& relay) {
      const auto* object = relay.durableIdentity();
      return object && object->namespaceId == namespaceId && object->shard == shard;
    });
  }
  void retireSockets(const coworkerd::DurableLog::ObjectIdentity& root,
      const std::string& process, uint64_t generation) {
    goAwayWhere("actor-reset", [&](const Relay& relay) {
      auto* object = relay.durableIdentity();
      return object && !relay.parked() && relay.processId == process && relay.generation == generation &&
          object->namespaceId == root.namespaceId && object->objectId == root.objectId &&
          object->dataEpoch == root.dataEpoch && object->shardEpoch == root.shardEpoch;
    });
  }
  uint32_t goAwayObject(const auto& target, const std::string& cause = "definition-changed") {
    return goAwayWhere(cause, [&](const Relay& relay) {
      const auto* object = relay.durableIdentity();
      return object && object->namespaceId == target.namespaceId &&
          object->objectId == target.objectId && object->dataEpoch == target.dataEpoch &&
          object->shardEpoch == target.shardEpoch;
    });
  }
  void keepManagedTransport(kj::Promise<void> transport) {
    managedTransports.add(kj::mv(transport));
  }
  void stopManagedTransports() { managedTransports.clear(); }
  void recordHandoffPrepare() { ++handoffPrepareAttempts; }
  void recordSocketWake() { ++socketWakes; }
  size_t openCount() const { return relays.size(); }
  size_t openCount(Role role) const {
    return static_cast<size_t>(std::count_if(relays.begin(), relays.end(), [role](const Relay* relay) { return relay->serves(role); }));
  }
  std::string json() const {
    auto counts = [](const std::map<std::string, uint64_t>& values) {
      std::string out = "{";
      for (const auto& [key, count] : values) out += (out.size() > 1 ? "," : "") + ("\"" + jsonEscape(key) + "\":") + std::to_string(count);
      return out + "}";
    };
    std::string out = "{\"limitPerNode\":" + std::to_string(ingressLimit) + ",\"inUse\":" + std::to_string(ingressInUse) +
        ",\"open\":" + std::to_string(relays.size());
    for (auto role : {Role::INGRESS, Role::EXECUTION}) {
      const auto i = index(role);
      uint64_t total = 0;
      for (const auto& [tenant, count] : open[i]) total += count;
      out += ",\"" + std::string(roleName(role)) + "\":{\"open\":" + std::to_string(total) + ",\"tenants\":" + counts(open[i]) +
          ",\"opened\":" + std::to_string(openedTotal[i]) + ",\"closeCodes\":" + counts(closedTotals[i].codes) +
          ",\"endedBy\":" + counts(closedTotals[i].causes) + ",\"messages\":{\"toWorker\":" + std::to_string(closedTotals[i].toWorker) +
          ",\"toClient\":" + std::to_string(closedTotals[i].toClient) + "}}";
    }
    const auto parked = std::count_if(managed.begin(), managed.end(),
        [](const auto& entry) { return entry.second->parked(); });
    return out + ",\"places\":" + counts({places.begin(), places.end()}) + ",\"refused\":" + counts(refusedByTenant) +
        ",\"toldToGoAway\":" + counts(goneAway) + ",\"parked\":" + std::to_string(parked) +
        ",\"handoffProofs\":" + counts(handoffOutcomes) +
        ",\"handoffDispositions\":" + counts(handoffDispositions) +
        ",\"handoffPrepareAttempts\":" + std::to_string(handoffPrepareAttempts) +
        ",\"socketWakes\":" + std::to_string(socketWakes) +
        ",\"homeFrames\":{\"limitBytes\":" + std::to_string(frames->limitBytes()) +
        ",\"reservedBytes\":" + std::to_string(frames->usedBytes()) +
        ",\"refused\":" + std::to_string(frames->refusals()) + "}}";
  }

private:
  struct HandoffOffer {
    SocketHandoffParent parent;
    double expiresAt;
    std::shared_ptr<PeerSocketHandoffAttempt> peer;
    bool ordinary = false;
    bool peerHome = false;
    Relay* home = nullptr;
    kj::Own<kj::PromiseFulfiller<std::string>> awaitingHome;
  };
  std::string ordinaryHandoffProofForTest;
  using HandoffOffers = std::map<std::string, HandoffOffer, std::less<>>;
  HandoffOffers::iterator currentHandoff(std::string_view nonce) {
    auto offer = handoffOffers.find(nonce);
    if (offer != handoffOffers.end() && offer->second.expiresAt <= monotonicTimeMs()) {
      expireHandoff(nonce);
      return handoffOffers.end();
    }
    return offer;
  }
  void recordHandoffProofs(HandoffOffers::iterator offer) {
    if (!offer->second.ordinary) return;
    if (offer->second.peer) {
      if (!offer->second.peerHome) return;
      ++handoffOutcomes["peer-matched"];
    } else {
      if (!offer->second.home) return;
      ++handoffOutcomes["matched"];
    }
    handoffOffers.erase(offer);
  }
  HandoffOffers handoffOffers;
  std::map<std::string, uint64_t> handoffOutcomes, handoffDispositions;
  static size_t index(Role role) { return role == Role::INGRESS ? 0 : 1; }
  template <typename Which>
  uint32_t goAwayWhere(const std::string& cause, Which which, bool countBothRoles = false) {
    std::vector<Relay*> chosen;
    for (auto* relay : relays) if (which(*relay)) chosen.push_back(relay);
    uint32_t notified = 0;
    for (auto* relay : chosen) {
      notified += 1 + (countBothRoles && relay->alsoIngress);
      relay->goAway(cause);
    }
    goneAway[cause] += notified;
    return notified;
  }
  struct Totals { std::map<std::string, uint64_t> codes, causes; uint64_t toWorker = 0, toClient = 0; };
  const uint32_t ingressLimit;
  const bool limitedByDescriptors;
  const std::shared_ptr<coworkerd::DurableSocketFrameBudget> frames;
  const std::shared_ptr<coworkerd::NativeExecutionByteBudget> frameMemory;
  uint32_t ingressInUse = 0;
  std::set<Relay*> relays;
  std::map<std::string, Relay*, std::less<>> managed;
  std::map<std::pair<std::string, std::string>, std::set<Relay*>> byObject;
  uint64_t socketWakes = 0, handoffPrepareAttempts = 0;
  std::map<std::string, uint32_t> places;
  std::array<std::map<std::string, uint64_t>, 2> open;
  std::array<uint64_t, 2> openedTotal{};
  std::array<Totals, 2> closedTotals;
  std::map<std::string, uint64_t> refusedByTenant, goneAway;
  struct ManagedTransportErrors final: kj::TaskSet::ErrorHandler {
    void taskFailed(kj::Exception&&) override {}
  } managedTransportErrors;
  kj::TaskSet managedTransports{managedTransportErrors};
};

using coworkerd::binding_rpc::JS_RPC_TARGET_TYPE_ID;
using coworkerd::binding_rpc::JS_RPC_BIND_METHOD;
using coworkerd::binding_rpc::copyCallParams;
using coworkerd::binding_rpc::LeaseMembrane;
using coworkerd::binding_rpc::RpcDescriptorDispatcher;

class ServerCore final {
  // Control-owned preparation. Only grant is transferable: process, slot,
  // capabilities, timing, and the rollback authority stay on this owner.
  struct PreparedExecution {
    ServerCore* owner;
    std::weak_ptr<int> lifetime;
    coworkerd::ExecutionGrant grant;
    std::shared_ptr<const VersionDefinition> localDefinition;
    const uint64_t leaseGeneration;
    std::shared_ptr<coworkerd::ProcessCall> process;
    std::shared_ptr<AdmissionSlot> slot;
    kj::Maybe<capnp::Capability::Client> durableBudget;
    bool threadedDurable;
    double started;
    SharedPathTiming timing;
    std::function<void(bool)> deferredDecision;

    PreparedExecution(ServerCore& owner, coworkerd::ExecutionGrant grant,
        std::shared_ptr<coworkerd::ProcessCall> process, std::shared_ptr<AdmissionSlot> slot,
        kj::Maybe<capnp::Capability::Client> durableBudget, bool threadedDurable,
        double started, SharedPathTiming timing, std::function<void(bool)> deferredDecision,
        std::shared_ptr<const VersionDefinition> localDefinition = {})
        : owner(&owner), lifetime(owner.executionLifetime), grant(std::move(grant)), localDefinition(std::move(localDefinition)),
          leaseGeneration(this->grant.leaseGeneration),
          process(std::move(process)), slot(std::move(slot)), durableBudget(kj::mv(durableBudget)),
          threadedDurable(threadedDurable), started(started), timing(std::move(timing)),
          deferredDecision(std::move(deferredDecision)) {}
    PreparedExecution(PreparedExecution&& other) noexcept
        : owner(std::exchange(other.owner, nullptr)), lifetime(std::move(other.lifetime)),
          grant(std::move(other.grant)), localDefinition(std::move(other.localDefinition)), leaseGeneration(other.leaseGeneration), process(std::move(other.process)), slot(std::move(other.slot)),
          durableBudget(kj::mv(other.durableBudget)), threadedDurable(other.threadedDurable),
          started(other.started), timing(std::move(other.timing)), deferredDecision(std::move(other.deferredDecision)) {}
    PreparedExecution(const PreparedExecution&) = delete;
    PreparedExecution& operator=(const PreparedExecution&) = delete;
    ~PreparedExecution() noexcept(false) {
      if (owner != nullptr && !lifetime.expired()) owner->cancelPreparedExecution(*this);
    }
  };
  using ExecutionPreparation = kj::OneOf<PreparedExecution, OpenEvent>;

public:
  // A control-owner handle. This includes admission/capabilities and must never
  // be delivered to a forwarding loop; only its owned grant may cross.
  using RootPreparation = ExecutionPreparation;
  static constexpr size_t MAX_EXECUTION_RECORDS = 1024;
  static constexpr uint64_t LEASE_REAPER_INTERVAL_MS = 100;

  ServerCore(
      coworkerd::DesiredState& desiredState,
      coworkerd::ProcessPool& runtime,
      coworkerd::MemoryWatermark& memory,
      LeaseConfig leaseConfig,
      ServerConfig serverConfig,
      coworkerd::Membership& membership,
      capnp::HttpOverCapnpFactory& factory, const kj::HttpHeaderTable& headers, kj::Timer& timer)
      : desiredState(desiredState),
        ingressRouting(desiredState.ingressRoutingReader()),
        runtime(runtime),
        memory(memory),
        leaseConfig(leaseConfig),
        serverConfig(std::move(serverConfig)),
        membership(membership), factory(factory), headers(headers), timer(timer) {
    // Every cleaning hides the values of the secrets this Server's deployment view holds.
    auto& redactions = secretRedactions();
    redactions.stamp = [this]() {
      if (tenantCatalog) return std::pair<uint64_t, uint64_t>{tenantCatalog->currentSecrets().revision(), 0};
      const auto& state = this->desiredState.state();
      return std::pair<uint64_t, uint64_t>(state.revision(), state.generation());
    };
    redactions.values = [this]() {
      if (tenantCatalog) return tenantCatalog->currentSecrets().redactions();
      std::vector<std::string> values;
      for (const auto& [worker, names] : this->desiredState.state().secrets())
        for (const auto& [name, secret] : names) if (!secret.value.empty()) values.push_back(secret.value);
      return values;
    };
    redactions.earlierRevision = [this]() { syncSecretDictionary(); return secretDictionary.earlierRevision(); };
    redactions.earlierValues = [this]() { return secretDictionary.earlierValues(); };
    if (leaseConfig.naive()) {
      std::cout << "[server] {\"event\":\"experimental-naive-lease\",\"warning\":\"the test-only naive lease "
                   "requires Binding calls in sequence and skips their subrequest debits\"}" << std::endl;
    }
    std::cout << "[server] lease mode=" << (leaseConfig.naive() ? "naive" : "correct")
              << " default-subrequests=" << leaseConfig.defaultSubrequests
              << " ttl-ms=" << leaseConfig.ttlMs
              << " node-id=" << this->serverConfig.serverId
              << " placements=" << this->serverConfig.placements.size()
              << " membership=" << membership.view().backend
              << " epoch=" << membership.view().epoch
              << " load-check=" << (this->serverConfig.loadCheck ? "on" : "off") << std::endl;
  }

  std::optional<coworkerd::PlatformClassRef> platformClassFor(const std::string& workerId,
      const DurableTarget& target) const {
    const auto owner = namespaceOwner(target.namespaceId);
    return owner ? coworkerd::platformClassFor(*owner, workerId, target.className) : std::nullopt;
  }

  // A platform implementation can replace the code for an active class.
  // Its execution identity never replaces the declaring Worker in the catalog.
  std::optional<coworkerd::DeploymentState::NamespaceOwner> catalogClass(const WorkerSource& source,
      const std::string& workerId, const DurableTarget& target) const {
    auto owner = coworkerd::data::activeRootOwner(tenantCatalog->installedRuntime(), source,
        workerId, target.className, target.namespaceId);
    if (owner && !platformDefinitions.fixtureClasses.empty())
      owner->platformClass = platformDefinitions.fixtureClassFor(*owner);
    return owner;
  }

  const coworkerd::PlatformDefinition* platformDefinition(const std::string& name) const {
    return platformDefinitions.definition(name);
  }
  ~ServerCore() noexcept(false) {
    executionLifetime.reset();
    admissionCredits.stop();
    auto& redactions = secretRedactions();
    redactions.stamp = nullptr;
    redactions.values = nullptr;
    redactions.earlierRevision = nullptr;
    redactions.earlierValues = nullptr;
  }

  // ---- Tenants: their records (being deleted, or gone: not served) and their usage here ----
  void setTenancy(coworkerd::TenantView* view, coworkerd::catalog::UsageDriver* counters) { tenants = view; usage = counters; }
  bool tenantDeleting(const std::string& tenant) const { return tenants && tenants->deleting(tenant); }
  // Why a tenant's Workers start nothing here ("" when they may): its record says deleting, or there is none.
  std::string tenantUnavailable(const std::string& tenant) const { return tenants ? tenants->unavailable(tenant) : std::string(); }
  coworkerd::InvocationBudget invocationBudget(const VersionDefinition& version,
      const WorkerSource* source = nullptr) const {
    if (source) return {source->bound().limits.subrequests, source->bound().limits.d1Queries};
    const auto* tenant = tenants ? tenants->tenant(coworkerd::tenantOf(version.workerId)) : nullptr;
    return {
      version.subrequestLimit.value_or(tenant && tenant->defaultLimits.subrequests
          ? tenant->defaultLimits.subrequests : leaseConfig.defaultSubrequests),
      tenant && tenant->defaultLimits.d1Queries ? tenant->defaultLimits.d1Queries : coworkerd::DEFAULT_D1_QUERY_LIMIT,
    };
  }
  struct OutboundContext {
    std::shared_ptr<const coworkerd::OutboundPolicyAttachment> attachment;
    std::shared_ptr<const coworkerd::OutboundPolicyInvocation> role;
    std::shared_ptr<const WorkerSource> source;
    bool privateNetwork = false;
    bool unavailable = false;
  };
  OutboundContext outboundContext(const coworkerd::EgressInvocation& invocation) const {
    OutboundContext result;
    const auto* lease = leases.find(invocation.invocationId);
    const bool matches = lease && lease->matchesExecution(invocation.execution);
    if (matches && lease->hasActiveBudget(monotonicTimeMs()) &&
        (!lease->requestLease || !lease->requestLease->isClosed())) result.role = lease->outboundPolicy;
    if (workerLoads) {
      if (matches) result.source = lease->workerSource;
      // A native actor callback may outlive its governing lease. A
      // mismatched lease must still fail the execution identity check.
      if (!lease && invocation.actorOwned && invocation.durable && tenantCatalog)
        result.source = tenantCatalog->actorSource(invocation.execution.worker, invocation.execution.version);
      if (!result.source) {
        result.unavailable = true;
        return result;
      }
      result.privateNetwork = result.source->tenant()->manifest.privateNetwork;
      if (!result.role) {
        result.attachment = result.source->attached();
        result.unavailable = result.source->needsPolicy();
      }
      return result;
    }
    const auto tenant = coworkerd::tenantOf(invocation.execution.worker);
    const auto* record = tenants ? tenants->tenant(tenant) : nullptr;
    result.privateNetwork = record && record->privateNetwork;
    if (!result.role && tenants) result.attachment = tenants->outbound(tenant);
    result.unavailable = tenants && tenants->outboundUnavailable(tenant);
    return result;
  }

  coworkerd::EgressCharge chargeEgress(const coworkerd::EgressInvocation& invocation,
      const OutboundContext& context) {
    const bool attached = context.attachment || context.unavailable;
    if (invocation.actorOwned) {
      std::optional<coworkerd::InvocationBudget> rootBudget;
      if (context.attachment) {
        if (context.source) {
          rootBudget = invocationBudget(context.source->version(), context.source.get());
        } else {
          auto source = desiredState.state().definition(
              invocation.execution.worker + "@" + invocation.execution.version);
          if (source) rootBudget = invocationBudget(*source);
        }
      }
      auto result = coworkerd::debitEgressActor(invocation, leases.find(invocation.invocationId),
          attached, context.unavailable ||
              (!workerLoads && !tenantUnavailable(coworkerd::tenantOf(invocation.execution.worker)).empty()),
          monotonicTimeMs(), rootBudget);
      if (result.result == coworkerd::EgressDebit::exhausted) ++budgetRejections;
      return result;
    }
    const auto* current = leases.find(invocation.invocationId);
    if (current && current->held && current->matchesExecution(invocation.execution)) {
      if (auto found = socketReports.find(invocation.invocationId); found != socketReports.end()) {
        const auto& report = found->second;
        receiveSocketMessage(invocation.invocationId, report.generation, report.source->publishedFrame(), true);
      }
    }
    const auto result = coworkerd::debitEgressEvent(invocation, leases.find(invocation.invocationId),
        attached, context.unavailable, monotonicTimeMs());
    if (result == coworkerd::EgressDebit::expired) ++expiredLeaseRejections;
    if (result == coworkerd::EgressDebit::exhausted) ++budgetRejections;
    return result;
  }
  struct OutboundActorRoot {
    std::shared_ptr<AdmissionSlot> slot;
    std::function<void()> release;
    ~OutboundActorRoot() { if (release) release(); }
  };
  struct OutboundSelection {
    std::shared_ptr<const VersionDefinition> version;
    ChildAllocation allocation;
    std::shared_ptr<OutboundActorRoot> actorRoot;
    double headerDeadline;
  };
  OutboundSelection allocateOutbound(const coworkerd::EgressInvocation& invocation,
      const OutboundContext& context,
      std::shared_ptr<coworkerd::OutboundEgressOperation> operation, double deadline,
      const coworkerd::EgressCharge& charged) {
    auto unavailable = [](const char* reason) -> void {
      kj::throwFatalException(coworkerd::tagRpcError(KJ_EXCEPTION(FAILED, reason), "OUTBOUND_UNAVAILABLE"));
    };
    const auto now = monotonicTimeMs();
    const auto egressDeadline = deadline;
    const auto& attachment = context.attachment;
    if (!attachment || context.unavailable || context.role || !operation)
      unavailable("missing outbound policy admission");
    auto parentId = invocation.invocationId;
    std::shared_ptr<OutboundActorRoot> actorRoot;
    if (invocation.actorOwned) {
      if (!invocation.durable || !charged.actorBudget) unavailable("invalid actor-owned outbound source");
      std::shared_ptr<const VersionDefinition> source;
      if (workerLoads) {
        if (!context.source) unavailable("the actor has no admitted Worker source");
        source = std::shared_ptr<const VersionDefinition>(context.source, &context.source->version());
      } else {
        const auto tenant = coworkerd::tenantOf(invocation.execution.worker);
        if (!tenantUnavailable(tenant).empty()) unavailable("the outbound source tenant is unavailable");
        source = desiredState.state().definition(invocation.execution.worker + "@" + invocation.execution.version);
        if (!source) unavailable("the outbound source version is unavailable");
      }
      // Do not inspect or debit the named event again: it may have ended since
      // admission, and it never owns or cancels this actor operation.
      auto budget = *charged.actorBudget;
      auto reserved = reserve(true, invocation.execution.worker);
      if (reserved.refused) kj::throwFatalException(coworkerd::tagRpcError(
          KJ_EXCEPTION(OVERLOADED, reserved.refused->reason.c_str()), "OUTBOUND_LIMIT"));
      actorRoot = std::make_shared<OutboundActorRoot>();
      actorRoot->slot = std::move(reserved.slot);
      deadline = std::min(deadline, now + leaseConfig.ttlMs);
      auto sourcePins = std::make_shared<const VersionPins>(
          VersionPins{{source->workerId, coworkerd::versionPin(*source)}});
      auto root = allocateRoot(std::move(sourcePins), deadline);
      parentId = invocationId(nextSequence++);
      InvocationLeaseState lease{root.treeId, budget, 0, deadline, root.pins, root.ingressServerId};
      lease.executionSource = invocation.execution;
      lease.workerSource = context.source;
      lease.requestLease = std::make_shared<coworkerd::RequestLease>(timer);
      const auto generation = leases.add(parentId, std::move(lease));
      KJ_ON_SCOPE_FAILURE(leases.discard(parentId, generation));
      actorRoot->release = [this, lifetime = std::weak_ptr<int>(executionLifetime), parentId, generation] {
        if (!lifetime.expired()) leases.discard(parentId, generation);
      };
    }
    const auto* parent = leases.find(parentId);
    if (!parent || !parent->matchesExecution(invocation.execution) || !parent->hasActiveBudget(now) ||
        (parent->requestLease && parent->requestLease->isClosed())) unavailable("the outbound caller has ended");
    if (parent->depth >= MAX_BINDING_DEPTH) {
      kj::throwFatalException(coworkerd::tagRpcError(
          KJ_EXCEPTION(FAILED, "outbound policy exceeds the invocation depth"), "BINDING_HOP_LIMIT"));
    }
    // A policy begins a fresh pinned subtree. The caller has already
    // paid its fetch debit. Never resample a provider after admission.
    std::shared_ptr<const WorkerSource> source;
    std::shared_ptr<const VersionDefinition> version;
    SharedVersionPins pins;
    if (workerLoads) {
      if (!context.source || parent->workerSource != context.source) unavailable("the outbound caller changed");
      auto target = context.source->policyTarget(*attachment);
      if (!target) unavailable("the selected outbound policy is unavailable");
      source = std::move(target->source);
      version = std::shared_ptr<const VersionDefinition>(source, &source->version());
      pins = std::move(target->pins);
    } else {
      const auto* target = desiredState.state().worker(attachment->config.worker);
      if (!target || !target->valid || !target->version || !target->closure ||
          !tenantUnavailable(coworkerd::tenantOf(attachment->config.worker)).empty())
        unavailable("the active outbound policy is unavailable");
      version = target->version;
      pins = target->closure;
    }
    if (coworkerd::outboundBindingCollision(attachment->environmentNames, *version))
      unavailable("the active outbound policy bindings conflict with its parameters");
    const auto depth = static_cast<uint16_t>(parent->depth + 1);
    const auto parentRequest = invocation.actorOwned ? nullptr : parent->requestLease;
    const auto ingress = parent->ingressServerId;
    const auto deadlines = coworkerd::outboundDeadlines(invocation, *parent, now, leaseConfig.ttlMs, egressDeadline);
    deadline = deadlines.preparation;
    auto allocation = allocateRoot(std::move(pins), deadline);
    allocation.ingressRoot = false;
    allocation.parentInvocationId = parentId;
    allocation.depth = depth;
    allocation.ingressServerId = ingress;
    allocation.workerSource = std::move(source);
    allocation.entrypoint = attachment->config.entrypoint;
    allocation.outboundPolicy = std::make_shared<const coworkerd::OutboundPolicyInvocation>(
        coworkerd::OutboundPolicyInvocation{attachment,
          {coworkerd::tenantOf(invocation.execution.worker), invocation.execution.worker, invocation.execution.version},
          std::move(operation)});
    auto childRequest = std::make_shared<coworkerd::RequestLease>(timer);
    if (parentRequest) {
      std::weak_ptr<coworkerd::RequestLease> weak = childRequest;
      auto closing = parentRequest->whenClosing().then([parentRequest, weak] {
        if (auto child = weak.lock()) child->abandon(
            static_cast<int64_t>(std::min(30'000.0, parentRequest->remainingMs())) * kj::MILLISECONDS);
      });
      auto closed = parentRequest->whenClosed().then([weak] {
        if (auto child = weak.lock()) child->close();
      });
      childRequest->watchCaller(kj::joinPromises(kj::arr(kj::mv(closing), kj::mv(closed))));
    }
    // A fixed event's deadline bounds admission and response headers. Once
    // answered, this operation's body or socket owns the child request lease.
    allocation.requestLease = std::move(childRequest);
    return {std::move(version), std::move(allocation), std::move(actorRoot), deadlines.headers};
  }

  // Each tenant this node knows of: its record's status and log quota, its Workers here (valid of all), whether it
  // is a suspect and which quarantine process is its shard, and the limits its Workers name (their own, else the
  // tenant's default, else this node's).
  // What one Worker's executions are limited to, as the control plane stored it: the Worker's own
  // value, else its tenant's default, and 0 for each limit neither names -- this node's own value applies
  // there. The invocation descriptor applies the ordinary CPU ceiling; durable
  // processes retain the declared limits and their own node default.
  coworkerd::WorkerLimits namedLimits(const std::string& workerId) const {
    if (tenantCatalog) return tenantCatalog->namedLimits(workerId);
    coworkerd::WorkerLimits named;
    const auto* record = tenants ? tenants->tenant(coworkerd::tenantOf(workerId)) : nullptr;
    if (record) named = record->defaultLimits;
    const auto* worker = desiredState.state().worker(workerId);
    if (worker) {
      if (worker->limits.cpuMs) named.cpuMs = worker->limits.cpuMs;
      if (worker->limits.memoryMiB) named.memoryMiB = worker->limits.memoryMiB;
    }
    return named;
  }
  // The largest memory limit any Worker here names, for the process-wide WebAssembly memory cap.
  uint32_t maxNamedMemoryMiB() const {
    if (tenantCatalog) return tenantCatalog->installedRuntime().maxNamedMemoryMiB();
    uint32_t largest = 0;
    for (const auto& [id, worker] : desiredState.state().workers()) largest = std::max(largest, namedLimits(id).memoryMiB);
    return largest;
  }
  std::string tenantsJson() const {
    struct Summary { size_t workers = 0, valid = 0; std::vector<std::string> limits; };
    std::map<std::string, Summary> summary;
    auto add = [&](const std::string& id, const coworkerd::WorkerLimits& own, bool valid) {
      auto& entry = summary[coworkerd::tenantOf(id)];
      ++entry.workers;
      if (valid) ++entry.valid;
      if (entry.limits.size() >= 256) return;
      const auto named = namedLimits(id);
      if (!named.cpuMs && !named.memoryMiB) return;
      const auto source = own.cpuMs || own.memoryMiB ? "worker" : "tenant";
      const coworkerd::WorkerLimits effective{named.cpuMs ? named.cpuMs : runtime.cpuLimitMs(),
          named.memoryMiB ? named.memoryMiB : runtime.memoryLimitMiB()};
      // The pool applies the ordinary CPU ceiling to the installed limits.
      const auto applied = runtime.effectiveLimits(id);
      entry.limits.push_back(R"({"workerId":")" + jsonEscape(id) + R"(","named":)" + coworkerd::workerLimitsJson(effective) +
          R"(,"source":")" + source + R"(","applied":)" + coworkerd::workerLimitsJson(applied) +
          R"(,"namedByWorkerOrTenant":)" + coworkerd::workerLimitsJson(named) + "}");
    };
    if (tenantCatalog) {
      tenantCatalog->installedRuntime().visitActiveWorkers([&](const auto& id, const auto& limits) {
        add(id, limits, true);
      });
    } else {
      for (const auto& [id, worker]: desiredState.state().workers()) add(id, worker.limits, worker.valid);
    }
    std::string out = "{\"view\":" + (tenants ? tenants->json() : std::string("null")) + ",\"tenants\":{";
    size_t index = 0;
    for (const auto& [tenant, entry] : summary) {
      const bool suspect = runtime.quarantined(tenant + "/-");
      out += std::string(index++ ? "," : "") + "\"" + jsonEscape(tenant) + "\":{\"workers\":" + std::to_string(entry.workers) +
          ",\"validWorkers\":" + std::to_string(entry.valid) + ",\"deleting\":" + (tenantDeleting(tenant) ? "true" : "false") +
          ",\"suspect\":" + (suspect ? "true" : "false") + ",\"quarantineShard\":\"" + runtime.quarantineShard(tenant) + "\"" +
          ",\"workerLimits\":[";
      for (size_t i = 0; i < entry.limits.size(); ++i) out += (i ? "," : "") + entry.limits[i];
      out += "]}";
    }
    return out + "}}";
  }
  std::string usageJson() const { return usage ? usage->json() : "null"; }
  // The last minute's usage, written while this node is still allowed to (the drain's step `usage-flushed`).
  kj::Promise<std::string> flushUsage() {
    if (usage == nullptr) return kj::Promise<std::string>(std::string("null"));
    return usage->flushNow();
  }

  bool usageSettled() const { return usage && usage->settledForExit(); }

  // ---- The effective configuration and the management token ----
  void setConfiguration(std::string json, std::string launchJson) { configuration = std::move(json); launch = std::move(launchJson); }
  const std::string& configurationJson() const { return configuration; }
  bool managementTokenSet() const { return !serverConfig.managementToken.empty(); }
  // With a token set, every /__coworkerd/ path but ready and probe takes `Authorization: Bearer <token>`.
  // Empty when the request may proceed, else what was wrong: "missing", "malformed" or "wrong".
  std::string managementRefusal(kj::StringPtr url, const kj::HttpHeaders& headers) const {
    if (serverConfig.managementToken.empty()) return {};
    std::string_view path(url.cStr());
    if (auto query = path.find('?'); query != std::string_view::npos) path = path.substr(0, query);
    if (!path.starts_with("/__coworkerd/") || path == "/__coworkerd/ready" || path == "/__coworkerd/probe") return {};
    return bearerRefusal(serverConfig.managementToken, headers);
  }
  // One line per refused request: listener, method, path (no query), what was wrong; never a token.
  void managementRefused(const char* listener, kj::HttpMethod method, kj::StringPtr url, const std::string& kind) {
    ++managementUnauthorized[kind];
    std::string path = url.cStr();
    if (auto query = path.find('?'); query != std::string::npos) path.resize(query);
    if (path.size() > 200) path.resize(200);
    std::cout << "[management] {\"nodeId\":\"" << jsonEscape(serverConfig.serverId) << "\",\"event\":\"unauthorized\",\"listener\":\""
              << listener << "\",\"method\":\"" << kj::str(method).cStr() << "\",\"path\":\"" << jsonEscape(path)
              << "\",\"authorization\":\"" << kind << "\",\"observedAtUnixMs\":" << wallTimeMsForTest() << "}" << std::endl;
  }
  std::string managementJson() const {
    return "{\"tokenSet\":" + std::string(managementTokenSet() ? "true" : "false") + ",\"unauthorized\":" + countsJson(managementUnauthorized) + "}";
  }

  // The route and the root's closure come from one revision of the state; a hostname registered to a tenant is
  // routed among that tenant's routes only.
  coworkerd::DeploymentState::Selection route(const std::string& host, const std::string& path) const {
    const auto* view = ingressRouting.get();
    KJ_REQUIRE(view != nullptr, "ingress routing requires a published view");
    auto selection = view->select(host, path);
    if (selection.kind != coworkerd::DeploymentState::Selection::Kind::SELECTED) ++routeRejections[selection.kind];
    return selection;
  }

  void noteSelectedRoute(const coworkerd::DeploymentState::Selection& selection) {
    if (selection.kind != coworkerd::DeploymentState::Selection::Kind::SELECTED) ++routeRejections[selection.kind];
  }
  std::pair<std::string, std::string> selectedIngressRefusal(
      const coworkerd::DeploymentState::Selection& selected) const {
    return coworkerd::selectedIngressRefusal(desiredState.state(), tenants, selected);
  }

  std::shared_ptr<const VersionDefinition> exact(const std::string& key, const std::string& hash = {}) const {
    return desiredState.exact(key, hash);
  }

  bool perCallForTest() const {
    return desiredState.config().versionResolutionForTest == "per-call";
  }

  kj::Promise<std::shared_ptr<const VersionDefinition>> availableVersion(
      const std::string& workerId, const SharedVersionPins& pins, std::string& reason, double deadline) {
    VersionPin pin;
    if (perCallForTest()) {
      // Control mode: each executing Server resolves its own current pointer.
      const auto* worker = desiredState.state().worker(workerId);
      if (!worker || !worker->valid) { reason = coworkerd::reasons::detail(coworkerd::reasons::DEFINITION_UNKNOWN, "Worker absent from version pins"); co_return nullptr; }
      pin = coworkerd::versionPin(*worker->version);
    } else {
      auto found = pins->find(workerId);
      if (found == pins->end()) { reason = coworkerd::reasons::detail(coworkerd::reasons::DEFINITION_UNKNOWN, "Worker absent from version pins"); co_return nullptr; }
      pin = found->second;
    }
    co_return co_await desiredState.resolve(std::move(pin), deadline - monotonicTimeMs(), reason);
  }

  // Called in the same CONTROL turn as liveAssetPin or allocateChild.
  std::optional<coworkerd::catalog::BoundTarget> bindingTarget(
      const std::string& parentId, const VersionPin& pin, bool assetsOnly) const {
    auto* parent = leases.find(parentId);
    if (!parent || !parent->workerSource || !parent->live(monotonicTimeMs())) return {};
    return parent->workerSource->binding(pin, assetsOnly);
  }

  std::optional<coworkerd::catalog::BoundTarget> loopbackTarget(
      const std::string& parentId, const VersionPin& loaderPin) const {
    auto* parent = leases.find(parentId);
    if (!parent || !parent->workerSource || !parent->live(monotonicTimeMs())) return {};
    const auto& source = parent->workerSource;
    if (!source->matchesLoopbackPin(loaderPin) || !pinMatches(parent->pins, source->bound().pin)) return {};
    return coworkerd::catalog::BoundTarget{
        std::shared_ptr<const VersionDefinition>(source, &source->version()), source, nullptr};
  }

  bool pinMatches(const SharedVersionPins& pins, const VersionPin& value) const {
    auto found = pins->find(value.workerId);
    return found != pins->end() && found->second == value;
  }

  // Common to direct roots and every local placement attempt. An admitted
  // catalog closure already owns the verified bytes, including private pins.
  kj::Promise<std::string> prepareWorkerCode(const VersionDefinition& version, double deadline,
      AdmissionSlot& slot, const std::shared_ptr<const WorkerSource>& source) {
    if (!workerLoads) {
      KJ_REQUIRE(!source, "catalog source on file deployment");
      return ensureCode(version, deadline);
    }
    if (!source || &source->version() != &version) return std::string("missing admitted Worker source");
    slot.workerSource = source;
    return std::string();
  }

  kj::Promise<std::string> ensureCode(const VersionDefinition& version, double deadline, bool durable = false) {
    if (!durable) return desiredState.ensureCode(version, deadline - monotonicTimeMs());
    if (auto known = preparationBytes.find(version.contentHash); known != preparationBytes.end()) {
      known->second.used = ++preparationByteSequence;
      preparationByteFlights.erase(version.contentHash);
      return desiredState.ensureCode(version, deadline - monotonicTimeMs());
    }
    return ensurePreparationMemory(version, deadline);
  }
  kj::Promise<std::string> ensurePreparationMemory(VersionDefinition version, double deadline) {
    if (deadline <= monotonicTimeMs()) co_return coworkerd::reasons::detail(coworkerd::reasons::CODE_UNAVAILABLE, "fetch timed out (call deadline)");
    auto found = preparationByteFlights.find(version.contentHash);
    std::shared_ptr<kj::ForkedPromise<std::string>> shared;
    if (found == preparationByteFlights.end()) {
      if (preparationByteFlights.size() >= 16384) co_return coworkerd::reasons::detail(coworkerd::reasons::CODE_UNAVAILABLE, "package metadata capacity reached");
      shared = std::make_shared<kj::ForkedPromise<std::string>>(preparationMemory(version, monotonicTimeMs() + 30000).fork());
      preparationByteFlights.emplace(version.contentHash, shared);
      // This node-owned branch survives every caller's cancellation. Holding the
      // wrapper also prevents its address being reused before cleanup runs.
      auto finish = [this, hash = version.contentHash, shared] {
        auto current = preparationByteFlights.find(hash);
        if (current != preparationByteFlights.end() && current->second == shared) preparationByteFlights.erase(current);
      };
      preparationByteTasks.add(shared->addBranch().then(
          [finish](std::string&&) { finish(); }, [finish](kj::Exception&&) { finish(); }));
    } else { shared = found->second; }
    co_return co_await shared->addBranch().exclusiveJoin(timer.afterDelay(
        static_cast<int64_t>(std::max(0.0, deadline - monotonicTimeMs()) * 1000) * kj::MICROSECONDS)
        .then([] { return coworkerd::reasons::detail(coworkerd::reasons::CODE_UNAVAILABLE, "fetch timed out (call deadline)"); }));
  }
  kj::Promise<std::string> preparationMemory(VersionDefinition version, double deadline) {
    try {
      auto unavailable = co_await desiredState.ensureCode(version, deadline - monotonicTimeMs());
      if (!unavailable.empty()) co_return unavailable;
      const auto& config = desiredState.config();
      const bool stored = config.backend == "objectStore";
      uint64_t bytes = 0;
      if (version.format == "v2") {
        const auto path = stored ? config.cache.directory / "packages" / version.contentHash
            : version.packagePath.empty() ? config.codeDirectory / coworkerd::workerNameOf(version.workerId) / version.versionId / "package.json"
            : version.packagePath;
        // Read only the verified manifest, never rebuild/base64/parse the code payload.
        const auto manifest = readFile(path);
        KJ_REQUIRE(coworkerd::deploymentSha256(manifest) == version.contentHash, "package manifest changed after verification");
        for (const auto& module : coworkerd::readCodePackage(manifest)) bytes += 8 * module.bytes;
      } else {
        const auto path = stored ? config.cache.directory / version.contentHash
            : config.codeDirectory / coworkerd::workerNameOf(version.workerId) / version.versionId / version.mainModule;
        // Count the actual JSON representation in bounded pieces. A legal large
        // ASCII v1 package must not be charged as all-control-character input.
        std::ifstream input(path, std::ios::binary);
        KJ_REQUIRE(input.good(), "cannot read package metadata");
        std::array<char, 16384> chunk;
        uint64_t sourceBytes = 0, escapedBytes = 2;
        while (input) {
          input.read(chunk.data(), chunk.size());
          const auto count = input.gcount();
          KJ_REQUIRE(!input.bad(), "cannot read package metadata");
          if (count) {
            sourceBytes += count;
            escapedBytes += jsonEscape(std::string(chunk.data(), static_cast<size_t>(count))).size();
            co_await timer.afterDelay(1 * kj::MICROSECONDS);
            if (monotonicTimeMs() >= deadline) co_return coworkerd::reasons::detail(coworkerd::reasons::CODE_UNAVAILABLE, "package metadata computation timed out");
          }
        }
        KJ_REQUIRE(input.eof(), "cannot read package metadata");
        bytes = 2 * sourceBytes + 2 * escapedBytes;
      }
      if (preparationBytes.size() == 16384) {
        auto oldest = std::min_element(preparationBytes.begin(), preparationBytes.end(),
            [](const auto& a, const auto& b) { return a.second.used < b.second.used; });
        preparationBytes.erase(oldest);
      }
      ++preparationByteComputations;
      preparationBytes[version.contentHash] = {std::max<uint64_t>(1, bytes), ++preparationByteSequence};
      co_return std::string();
    } catch (const kj::Exception&) {
      co_return coworkerd::reasons::detail(coworkerd::reasons::CODE_UNAVAILABLE, "package metadata unavailable");
    } catch (const std::exception&) {
      co_return coworkerd::reasons::detail(coworkerd::reasons::CODE_UNAVAILABLE, "package metadata unavailable");
    }
  }

  // The executing Server gives a version its secrets from its own deployment
  // view, whatever the caller saw: without a usable value for every declared
  // name nothing executes (explicit, retryable elsewhere). Names only.
  // `durable`: a call to a Durable Object (its process names no isolates).
  std::optional<InvocationRejection> secretRefusal(const VersionDefinition& version, bool root,
      bool durable = false, const WorkerSource* source = nullptr) {
    // bindRuntime already authenticated each declared value in the closure.
    auto missing = source ? std::vector<std::string>() : desiredState.state().missingSecrets(version);
    if (missing.empty()) {
      // Its values must fit in this node's secret dictionary before any descriptor carries them.
      auto refused = admitSecrets(version, durable, source);
      if (!refused) return std::nullopt;
      auto reason = *refused + " (Worker " + version.workerId + ")";
      ++secretUnavailableRejections;
      lastRejection = reason;
      return refusal("SECRET_UNAVAILABLE", std::move(reason), 503, root);
    }
    std::string reason = missing.size() == 1 ? "missing secret on this Server: " : "missing secrets on this Server: ";
    for (size_t i = 0; i < missing.size(); ++i) reason += (i ? ", " : "") + missing[i];
    reason += " (Worker " + version.workerId + ")";
    ++secretUnavailableRejections;
    lastRejection = reason;
    return refusal("SECRET_UNAVAILABLE", std::move(reason), 503, root);
  }
  // The current values of the version's secrets (each one has a value: missingSecrets() is empty).
  std::set<std::string> secretValues(const VersionDefinition& version) const {
    std::set<std::string> values;
    const auto& state = desiredState.state();
    for (const auto& name : version.secrets)
      if (const auto* secret = state.secret(version.workerId, name); secret && !secret->value.empty()) values.insert(secret->value);
    return values;
  }
  void syncSecretDictionary() const {
    // In catalog mode the dictionary observes the resident sets directly.
    if (tenantCatalog) return;
    const auto& state = desiredState.state();
    const std::pair<uint64_t, uint64_t> view{state.revision(), state.generation()};
    if (view == secretDictionaryView) return;
    std::map<std::string, std::set<std::string>> current;
    for (const auto& [worker, names] : state.secrets())
      for (const auto& [name, secret] : names) if (!secret.value.empty()) current[coworkerd::tenantOf(worker)].insert(secret.value);
    secretDictionary.setCurrent(std::move(current));
    secretDictionaryView = view;
  }
  // A call (or a trial) that carries the version's secrets may start here: nullopt, or why not on this node.
  // Its values are held until the lease's time to live has passed; the descriptor holds them from then on.
  std::optional<std::string> admitSecrets(const VersionDefinition& version, bool durable = false,
      const WorkerSource* source = nullptr) {
    if (version.secrets.empty()) return std::nullopt;
    syncSecretDictionary();
    const auto now = monotonicTimeMs();
    auto refused = secretDictionary.admit(coworkerd::tenantOf(version.workerId),
        source ? source->secretValues() : secretValues(version), now,
        now + std::max<double>(leaseConfig.ttlMs, 30000), durable);
    if (refused) ++secretDictionaryRefusals;
    return refused;
  }

  // Static assets: answered by the asset layer without workerd, a lease or
  // placement, for the ingress, Service Bindings to a Worker with assets and the
  // ASSETS Binding.
  coworkerd::AssetLayer assetLayer(const kj::HttpHeaderTable& headers) {
    return coworkerd::AssetLayer(desiredState, assetStats, timer, leaseConfig.ttlMs, headers);
  }
  coworkerd::AssetReader& assetReader() { return desiredState; }
  coworkerd::AssetStats& assetStatistics() { return assetStats; }
  double assetTtlMs() const { return leaseConfig.ttlMs; }
  // A version by its exact identity (the caller's own, for an ASSETS Binding call).
  kj::Promise<std::shared_ptr<const VersionDefinition>> resolveVersion(VersionPin pin, double deadline, std::string& reason) {
    return desiredState.resolve(std::move(pin), deadline - monotonicTimeMs(), reason);
  }
  // ASSETS runs no child invocation and takes no subrequest budget. Check the
  // presented deadline before bounding preparation by the live caller's remaining time.
  std::optional<VersionPin> liveAssetPin(const std::string& treeId, const std::string& parentInvocationId,
      const VersionPin& caller, double& deadline) {
    const auto nowMonotonicMs = monotonicTimeMs();
    expireLeases(nowMonotonicMs);
    auto* parent = leases.find(parentInvocationId);
    if (!coworkerd::validBindingParent(parent, treeId, deadline, nowMonotonicMs)) {
      ++expiredLeaseRejections;
      lastRejection = "lease expired before execution for parent=" + parentInvocationId + " tree=" + treeId +
          " (ASSETS Binding) nowMonotonicMs=" + std::to_string(nowMonotonicMs) +
          " presentedExpiresAtMonotonicMs=" + std::to_string(deadline);
      std::cerr << "[server] reject " << cleanReason(lastRejection) << std::endl;
      KJ_FAIL_REQUIRE(lastRejection.c_str());
    }
    deadline = parent->childDeadline(nowMonotonicMs, leaseConfig.ttlMs);
    if (catalogIngress()) {
      if (!parent->workerSource || !parent->pins) return {};
      return parent->workerSource->assetPin(caller, *parent->pins);
    }
    if (!perCallForTest() && !pinMatches(parent->pins, caller)) return {};
    return caller;
  }
  double rootDeadline() const { return monotonicTimeMs() + leaseConfig.ttlMs; }

  std::optional<SocketHandoffParent> socketHandoffParent(const ChildAllocation& allocation) {
    auto* parent = leases.find(allocation.parentInvocationId);
    if (parent == nullptr || parent->treeId != allocation.treeId || parent->depth != 0 || !parent->webSocketUpgrade ||
        !parent->live(monotonicTimeMs())) return std::nullopt;
    return SocketHandoffParent{allocation.parentInvocationId, parent->generation};
  }
  void markSocketHandoffParent(AdmissionSlot& slot) {
    const auto& invocation = slot.process->invocationId;
    const auto generation = slot.leaseGeneration;
    auto* lease = leases.find(invocation);
    if (!lease || lease->generation != generation || lease->webSocketUpgrade) return;
    // A preparation can disappear without an explicit decline. Tie the
    // undecided record to its owner, independently of admission credit.
    slot.pendingUpgrade = kj::heap(kj::defer(
        [this, lifetime = std::weak_ptr<int>(executionLifetime), invocation, generation] {
      if (!lifetime.expired()) leases.cancelUpgrade(invocation, generation);
    }));
    lease->webSocketUpgrade = true;
  }
  bool liveSocketHandoffParent(const SocketHandoffParent& parent) {
    auto* lease = leases.find(parent.invocationId);
    return lease != nullptr && lease->generation == parent.generation && lease->live(monotonicTimeMs());
  }

  const ServerConfig& placementConfig() const {
    return serverConfig;
  }

  const coworkerd::Member* member(const std::string& serverId) const {
    const auto& members = membership.view().members;
    auto found = members.find(serverId);
    return found == members.end() ? nullptr : &found->second;
  }

  const std::string& epoch() const { return membership.view().epoch; }

  bool holdsEpoch(const std::string& candidate) const {
    return membership.view().heldEpochs.contains(candidate);
  }

  std::string invocationId(uint64_t sequence) const {
    return coworkerd::invocationName(serverConfig.serverId, membership.view().epoch, "-invocation-", sequence);
  }

  std::string targetServer(const std::string& workerId) const {
    return serverConfig.targetServer(workerId);
  }

  bool shouldForward(const std::string& workerId, bool alreadyPlaced) const {
    return !alreadyPlaced && targetServer(workerId) != serverConfig.serverId;
  }

  bool hot(const std::string& hash) const {
    auto found = desiredState.byHash(hash);
    return found && runtime.hot(found->workerId, hash, serverConfig.idleMs);
  }

  std::vector<std::string> candidates(const std::string& workerId) const {
    // Draining peers take no new work. If we are draining or our epoch expired,
    // rank this node last so the trees and ingress it still serves can finish.
    return coworkerd::rankPlacementMembers(workerId, membership.view().members, serverConfig.serverId, lastResort());
  }

  // This Server places work on itself only when no other member takes it: draining, or its epoch expired by its own
  // clock (candidates() ranks it last for the same reason).
  bool lastResort() const { return drain.draining || membership.view().selfExpired; }
  std::string processPlacement(const std::vector<std::string>& workers) { return runtime.placementJson(workers); }
  // Ready to take work: the ordinary processes (a quarantine shard restarting after its tenant's crash takes nothing from
  // the others; its state is in the state endpoint's processes and readiness).
  bool processesReady() const { return runtime.ready(); }
  // Process rotation: queue slots (all when empty) and report progress.
  std::string requestRotation(const std::vector<std::string>& processes) { return runtime.requestRotation(processes, "manual"); }
  std::string rotationJson(const std::vector<uint64_t>& requests) const { return runtime.rotationJson(requests); }

  // ---- Inbound WebSocket connections ----
  WebSocketRegistry& webSockets() { return webSocketRegistry; }
  kj::Own<kj::HttpService> openLocalRootHttp(rpc::EventDispatcher::Client& dispatcher,
      std::optional<double> localUpgradeAt);
  void setDurableSocketDispatch(DurableSocketDispatch dispatch) { durableSocketDispatch = std::move(dispatch); }
  const DurableSocketDispatch& socketDispatch() const { return durableSocketDispatch; }
  const kj::HttpHeaderTable& responseHeaders() const { return headers; }
  kj::Timer& clock() { return timer; }

  // ---- Where a stateless subcall executes (placement.subcalls) ----
  // What the policy point knows about the call: the node its caller runs on, and the Worker it is addressed to. A
  // future rule may read a Worker's own preference from the definition; nothing else about the call is needed.
  struct SubcallHint {
    std::string callerNodeId;
    std::string workerId;
  };
  std::vector<std::string> subcallOrder(const SubcallHint& hint, std::vector<std::string> ordered) {
    if (serverConfig.subcalls != "local") return ordered;
    const bool known = std::find(ordered.begin(), ordered.end(), hint.callerNodeId) != ordered.end();
    if (!known) return ordered;  // the caller's node takes no calls of this Worker: the order stands
    decision("localSubcall", false);
    ordered.erase(std::remove(ordered.begin(), ordered.end(), hint.callerNodeId), ordered.end());
    ordered.insert(ordered.begin(), hint.callerNodeId);
    return ordered;
  }

  // ---- JS RPC (docs/compatibility.md, section 7) ----
  std::shared_ptr<coworkerd::RequestLease> requestLeaseFor(const std::string& invocationId) const {
    auto* found = leases.find(invocationId);
    return found ? found->requestLease : nullptr;
  }

  // The call tree's lease, as a promise that fails when it runs out: a capability this node handed a caller for a
  // method call is revoked with it, so a stub or a stream of the target cannot outlive the tree it was made in.
  kj::Promise<void> whenLeaseExpires(double expiresAtMonotonicMs,
      std::shared_ptr<coworkerd::RequestLease> requestLease = {}) {
    const auto remaining = expiresAtMonotonicMs - monotonicTimeMs();
    auto ends = requestLease ? requestLease->whenClosed().attach(std::move(requestLease))
        : timer.afterDelay(static_cast<int64_t>(remaining > 0 ? remaining : 0) * kj::MILLISECONDS);
    return kj::mv(ends)
        .then([]() -> kj::Promise<void> {
      // A failure, not a disconnection: the caller is told why, and `jsg.` is what carries the message through
      // workerd rather than the "Network connection lost." a broken connection gives (docs/guide/errors.md).
      return tagRpcError(KJ_EXCEPTION(FAILED,
          "jsg.Error: LEASE_EXPIRED: the call tree's lease expired, so the capabilities of its method calls are gone"),
          "LEASE_EXPIRED");
    });
  }
  void observeRpcSession(bool durableObject) {
    ++rpcSessions;
    if (durableObject) ++rpcDurableSessions;
  }
  void observeRpcCall(bool durableObject, uint64_t count = 1) {
    rpcCalls += count;
    if (durableObject) rpcDurableCalls += count;
  }
  void observeRpcFailure(const std::string& code, uint64_t count = 1) { rpcFailures[code] += count; }
  // A capability the node proxies for a caller: the target's entrypoint, and everything reached through it, which
  // the same membrane wraps. Held until the caller has let go of all of them.
  void observeRpcProxied() { ++rpcProxied; ++rpcHeld; }
  void observeRpcReleased() { if (rpcHeld) --rpcHeld; }
  std::string jsRpcJson() const {
    std::ostringstream out;
    out << "{\"sessions\":" << rpcSessions << ",\"calls\":" << rpcCalls
        << ",\"durableObjectSessions\":" << rpcDurableSessions << ",\"durableObjectCalls\":" << rpcDurableCalls
        << ",\"proxiedCapabilities\":" << rpcProxied << ",\"heldCapabilities\":" << rpcHeld
        << ",\"failures\":{";
    size_t index = 0;
    for (const auto& [code, count] : rpcFailures) {
      if (index++) out << ',';
      out << '"' << jsonEscape(code) << "\":" << count;
    }
    out << "}}";
    return out.str();
  }
  void observeRpcProxied(uint64_t capabilities) { rpcProxied += capabilities; }
  // The execution relay owns the connection lease. Each message refills both
  // balances; overlapping callbacks charge the current balance. Every Binding
  // call has a fresh preparation bound and presents the original descriptor.
  void holdLease(const std::string& invocationId, InvocationLeaseGeneration generation) {
    leases.holdSocket(invocationId, generation, monotonicTimeMs() + static_cast<double>(leaseConfig.ttlMs),
        std::make_shared<coworkerd::RequestLease>(timer));
  }
  void receiveSocketMessage(const std::string& invocationId, InvocationLeaseGeneration generation,
      coworkerd::WebSocketFrameObservation frame, bool coalesced = false) {
    if (coalesced && applyPublishedSocketEnd(invocationId)) return;
    const auto delay = kj::max(timer.now() - frame.observedAt, 0 * kj::NANOSECONDS);
    const auto deadline = monotonicTimeMs() - (delay / kj::NANOSECONDS) / 1'000'000.0 + leaseConfig.ttlMs;
    auto startLogEvent = [&] {
      if (coalesced) advanceSocketLogEvent(invocationId, generation, frame.sequence);
      else nextLogEvent(invocationId);
    };
    const auto result = coalesced
        ? leases.receiveSocketProgress(invocationId, generation, frame.sequence, deadline, startLogEvent)
        : leases.receiveSocketMessage(invocationId, generation, frame.sequence, deadline, startLogEvent);
    if (result == coworkerd::InvocationLeases::SocketMessage::RENEWED) ++renewedLeases;
  }
  // A connection ends like HTTP: registered work has one bounded drain.
  void releaseLease(const std::string& invocationId, InvocationLeaseGeneration generation,
      kj::TimePoint observedAt, bool abandoned) {
    leases.releaseSocket(invocationId, generation, observedAt, monotonicTimeMs(), abandoned);
  }
  bool holdsSocketLease(const std::string& invocationId, InvocationLeaseGeneration generation) {
    const auto* lease = leases.find(invocationId);
    return lease != nullptr && lease->generation == generation && lease->held;
  }
  void registerSocketReports(const std::string& id,
      const coworkerd::WebSocketPolicyReports& source, InvocationLeaseGeneration generation) {
    KJ_REQUIRE(socketReports.emplace(id, SocketReportSource{&source, generation}).second,
        "duplicate accepting WebSocket reports");
  }
  void unregisterSocketReports(const std::string& id) { socketReports.erase(id); }
  bool applyPublishedSocketEnd(const std::string& id) {
    auto found = socketReports.find(id);
    if (found == socketReports.end()) return false;
    return leases.applyPublishedSocketEnd(id, found->second.generation,
        *found->second.source, monotonicTimeMs(), [&](uint64_t through) {
      advanceSocketLogEvent(id, found->second.generation, through);
    });
  }
  void applySocketBindingObservation(const std::string& id, const coworkerd::WebSocketBindingObservation& observation) {
    auto found = socketReports.find(id);
    if (found != socketReports.end() && found->second.source == observation.source.get()) {
      receiveSocketMessage(id, found->second.generation, observation.through, true);
    }
  }

  void observeSocketLogEvents(const std::string& id) {
    auto found = socketReports.find(id);
    if (found == socketReports.end()) return;
    const auto& report = found->second;
    const auto* lease = leases.find(id);
    if (lease == nullptr || lease->generation != report.generation || !lease->held || lease->requestLease->isClosed()) return;
    // Source HTTP uses a different connection from Binding and progress RPCs.
    // Advance only the log cursor here. The next Binding must still see the
    // budget refill at the point where it was queued by the accepting loop.
    advanceSocketLogEvent(id, report.generation, report.source->publishedThrough());
  }
  void advanceSocketLogEvent(const std::string& id, InvocationLeaseGeneration generation, uint64_t through) {
    auto found = socketReports.find(id);
    if (found == socketReports.end() || generation != found->second.generation || through <= found->second.logThrough) return;
    found->second.logThrough = through;
    nextLogEvent(id);
  }

  // ---- A Worker's log lines: 256 KB an event ----
  // workerd sends the event's console lines to the node, which
  // keeps the cap, per event: a request, or a message of a WebSocket connection toward the Worker (nextLogEvent, from
  // the connection's relay). An object's events are the object's: workerd records an object's lines under its latest
  // request, whichever of its requests or connections wrote them, so a request to an object (startObjectLogEvent) and a
  // message on any of its connections start the object's next event. The lines of an event past it are cut, one
  // warning line in their place (SourceService::log). A line that names no invocation counts against its post's own
  // budget.
  static constexpr uint64_t LOG_EVENT_BYTES = 256 * 1024;
  struct LogBudget { uint64_t bytes = 0; bool warned = false; double lastAt = 0; };
  // The budget an invocation's lines count against: its object's, or its own.
  std::string logEventKey(const std::string& invocationId) const {
    auto object = logObjects.find(invocationId);
    return object == logObjects.end() ? invocationId : object->second.first;
  }
  void startObjectLogEvent(const std::string& invocationId, const std::string& objectKey) {
    pruneLogEvents();
    const auto now = monotonicTimeMs();
    logObjects[invocationId] = {"object:" + objectKey, now};
    logEvents["object:" + objectKey] = {0, false, now};
  }
  void nextLogEvent(const std::string& invocationId) {
    if (auto found = logEvents.find(logEventKey(invocationId)); found != logEvents.end()) found->second = {0, false, monotonicTimeMs()};
  }
  // Events quiet for ten minutes are over: their invocations ended long ago, or lines no longer come.
  void pruneLogEvents() {
    const auto now = monotonicTimeMs();
    // The lease reaper also calls this while idle. A size threshold left small expired tables alive forever;
    // scanning at most once a second also avoids walking a full table on every request near the old threshold.
    if (now - lastLogPrune < 1000) return;
    lastLogPrune = now;
    std::erase_if(logEvents, [&](const auto& item) { return now - item.second.lastAt > 600000; });
    // A quiet held connection still needs its invocation-to-object attribution when its next message arrives.
    std::erase_if(logObjects, [&](const auto& item) {
      return now - item.second.second > 600000 && !leases.find(item.first);
    });
  }
  // Whether a line of `bytes` fits in its event's budget; `warn` is set for the first line of an event that does not.
  bool chargeLogLine(const std::string& invocationId, uint64_t bytes, LogBudget& own, bool& warn) {
    LogBudget* budget = &own;
    if (!invocationId.empty()) {
      pruneLogEvents();
      const auto now = monotonicTimeMs();
      if (auto object = logObjects.find(invocationId); object != logObjects.end()) object->second.second = now;
      budget = &logEvents[logEventKey(invocationId)];
      budget->lastAt = now;
    }
    warn = false;
    if (budget->bytes + bytes <= LOG_EVENT_BYTES) {
      budget->bytes += bytes;
      return true;
    }
    if (!budget->warned) {
      budget->warned = warn = true;
      ++logEventsOverBudget;
    }
    return false;
  }
  uint64_t logEventsOverBudgetCount() const { return logEventsOverBudget; }

  // ---- The Server's exit ----
  // Once draining: new roots at the ingress and every invocation arriving from another
  // Server are refused before execution (SERVER_DRAINING, retryable elsewhere); what is in
  // flight continues. The DrainController (run()) drives the steps and keeps the record here.
  struct DrainStep { std::string step; uint64_t atUnixMs; };
  struct DrainRecord {
    bool draining = false, finished = false;
    std::string trigger, phase = "serving", outcome, emergency;
    double startedAt = 0;
    uint64_t startedAtUnixMs = 0, drainedAtUnixMs = 0, processesClosedAtUnixMs = 0, exitAtUnixMs = 0, emergencyAtUnixMs = 0;
    std::string inFlightAtStart = "null", inFlightAtDeadline = "null", inFlightAtEmergency = "null", progress = "null";
    std::string close = "null", usage = "null";
    uint32_t killedCalls = 0, killedProcesses = 0, emergencyKilledCalls = 0, emergencyKilledProcesses = 0;
    uint64_t killedContexts = 0, emergencyKilledContexts = 0, cutIngress = 0;
    // The WebSocket connections at the start, all told to go away (1001) then: those whose client this node's ingress
    // held, and those it executed (a connection of this node's own ingress executed here is in both).
    uint32_t webSocketsIngress = 0, webSocketsExecution = 0, webSocketsToldToGoAway = 0;
    // The Durable Object shards this node let go: how many, the requests to its objects that were in flight, when its
    // durable processes closed, the release markers written (DrainController::releaseShards).
    std::string durableObjects = "null";
    std::map<std::string, uint64_t> refused;
    int exitCode = -1;
    uint64_t deploymentRevisionAtStart = 0, deploymentGenerationAtStart = 0;
    std::vector<DrainStep> steps;
  };
  bool draining() const { return drain.draining; }
  DrainRecord& drainRecord() { return drain; }
  uint32_t drainTimeoutMs() const { return serverConfig.drainTimeoutMs; }
  void onDrainRequested(std::function<void(std::string)> callback) { drainRequested = std::move(callback); }
  void onSummaryChange(std::function<void()> callback) { summaryChangeCallback = std::move(callback); }
  std::string summaryFingerprint() const {
    std::ostringstream out;
    out << serverBinarySha256 << '|';
    if (tenantCatalog) {
      // A cold writer advance and an outstanding refresh both matter,
      // even when neither changed a single loaded Worker.
      auto deployment = tenantCatalog->memberDeployment(0);
      out << "catalog:" << (deployment ? coworkerd::deploymentSha256(*deployment) : "stopped");
    } else {
      const auto& ds = desiredState.state();
      out << ds.revision() << ':' << ds.generation() << ':' << ds.workers().size() << ':'
          << ds.validCount() << ':' << ds.invalidWorkerCount() << ':' << ds.routes().size() << ':'
          << ds.effectiveRouteCount() << ':' << (desiredState.watchConnected() ? 1 : 0);
    }
    out << '|' << (drain.draining ? 1 : 0) << ':' << drain.phase << '|' << runtime.summaryFingerprint();
    return out.str();
  }
  kj::Promise<coworkerd::BuiltNodeSummary> buildNodeSummary() const {
    auto proc = co_await runtime.summarySnapshot();
    const auto& mv = membership.view();
    std::string fp = summaryFingerprint();
    std::ostringstream body;
    body << "{\"nodeId\":\"" << jsonEscape(serverConfig.serverId)
         << "\",\"epoch\":" << mv.epoch
         << ",\"instance\":\"" << jsonEscape(mv.instance)
         << "\",\"version\":" << versionJson()
         << ",\"storage\":{\"appliedTenantsRevision\":"
         << (tenantCatalog ? "null" : "\"" + std::to_string(desiredState.state().revision()) + "\"") << "}"
         << ",\"server\":{\"binarySha256\":\"" << serverBinarySha256
         << "\",\"pid\":" << ::getpid()
         << ",\"startedAtUnixMs\":" << serverStartedAtUnixMs << "}"
         << ",\"drain\":{\"draining\":" << (drain.draining ? "true" : "false")
         << ",\"phase\":\"" << jsonEscape(drain.phase) << "\"}"
         << ",\"deployment\":";
    std::string tail = ",\"processes\":" + proc.processesJson + ",\"configuration\":" + proc.configurationJson +
        ",\"sandbox\":" + proc.sandboxJson + ",\"rotation\":" + proc.rotationJson + "}";
    if (tenantCatalog) {
      auto deployment = tenantCatalog->memberDeployment(body.view().size() + tail.size());
      KJ_REQUIRE(deployment.has_value(), "node summary cannot report catalog progress");
      body << *deployment;
    } else {
      const auto& ds = desiredState.state();
      body << "{\"revision\":\"" << ds.revision()
           << "\",\"generation\":" << ds.generation()
           << ",\"workerCount\":" << ds.workers().size()
           << ",\"validWorkerCount\":" << ds.validCount()
           << ",\"invalidWorkerCount\":" << ds.invalidWorkerCount()
           << ",\"routeCount\":" << ds.routes().size()
           << ",\"effectiveRouteCount\":" << ds.effectiveRouteCount()
           << ",\"watchConnected\":" << (desiredState.watchConnected() ? "true" : "false") << "}";
    }
    body << tail;
    KJ_REQUIRE(body.view().size() <= coworkerd::NODE_SUMMARY_MAX_BYTES, "node summary exceeds size limit");
    co_return coworkerd::BuiltNodeSummary{std::move(fp), std::move(body).str()};
  }
  std::optional<std::string> armRestart() {
    const auto& view = membership.view();
    if (!managementTokenSet() || !runtime.durableProcesses() || usesDisposableDurableStorage() ||
        !drainTimeoutMs() || draining() || !processesReady() ||
        view.backend != "objectStore" || view.selfExpired || view.identityTaken || view.draining ||
        view.leaseStatus != "active" || view.epoch.empty() || view.heartbeatFailures ||
        coworkerd::data::CachedPosition::boot().empty()) return {};
    restartArm.arm(view.epoch, monotonicTimeMs());
    return "{\"armed\":true,\"nodeId\":\"" + jsonEscape(serverConfig.serverId) +
        "\",\"epoch\":\"" + view.epoch + "\",\"expiresAtUnixMs\":" +
        std::to_string(coworkerd::realClockUnixMs() + coworkerd::RestartArm::LIFETIME_MS) + "}";
  }
  bool consumeRestart(const std::string& trigger) {
    return restartArm.consume(epoch(), monotonicTimeMs(), trigger == "SIGTERM");
  }

  // Explicit drain always releases.
  void requestDrain(const std::string& trigger) { if (drainRequested) drainRequested(trigger); }
  uint64_t ingressInFlight() const {
    return ingressRequests + runtime.invocationSocketBudget()->forwardingIngressInFlight();
  }
  uint32_t executionInFlight() const { return admissionCredits.activeTotal(); }
  void ingressBegin() { ++ingressRequests; }
  void ingressEnd() { KJ_ASSERT(ingressRequests > 0, "ingress count underflow"); --ingressRequests; }
  std::string inFlightJson(const std::string& processes) const {
    return "{\"ingress\":" + std::to_string(ingressInFlight()) + ",\"proxyingIngress\":" + std::to_string(proxyingIngress) +
        ",\"roots\":" + std::to_string(admissionCredits.activeRoots()) +
        ",\"nested\":" + std::to_string(admissionCredits.activeNested()) +
        ",\"processes\":" + processes + "}";
  }
  void drainStep(const std::string& step, const std::string& detail = {}) {
    const auto at = wallTimeMsForTest();
    drain.steps.push_back({step, at});
    std::cout << std::setprecision(17) << "[server-drain] {\"nodeId\":\"" << jsonEscape(serverConfig.serverId)
              << "\",\"event\":\"" << step << "\",\"phase\":\"" << drain.phase << "\",\"atUnixMs\":" << at
              << ",\"sinceStartMs\":" << (drain.startedAt > 0 ? monotonicTimeMs() - drain.startedAt : 0.0)
              << (detail.empty() ? "" : ",") << detail << "}" << std::endl;
    if (summaryChangeCallback) summaryChangeCallback();
  }
  void beginDrain(const std::string& trigger, const std::string& processes) {
    runtime.invocationSocketBudget()->beginIngressDrain();
    drain.draining = true;
    drain.trigger = trigger;
    drain.phase = "draining";
    drain.startedAt = monotonicTimeMs();
    drain.startedAtUnixMs = wallTimeMsForTest();
    drain.inFlightAtStart = inFlightJson(processes);
    if (!tenantCatalog) drain.deploymentRevisionAtStart = desiredState.state().revision();
    drain.deploymentGenerationAtStart = deploymentGeneration();
    // The WebSocket connections end now, with 1001 (going away): the clients reconnect through the platform's front, which
    // no longer sends them here; a connection forwarded here from another ingress ends there with the same code.
    drain.webSocketsIngress = static_cast<uint32_t>(webSocketRegistry.openCount(WebSocketRegistry::Role::INGRESS));
    drain.webSocketsExecution = static_cast<uint32_t>(webSocketRegistry.openCount(WebSocketRegistry::Role::EXECUTION));
    drain.webSocketsToldToGoAway = webSocketRegistry.goAway("drain");
    drainStep("announce", "\"trigger\":\"" + jsonEscape(trigger) + "\",\"timeoutMs\":" + std::to_string(serverConfig.drainTimeoutMs) +
        ",\"inFlight\":" + drain.inFlightAtStart + ",\"webSockets\":" + std::to_string(drain.webSocketsToldToGoAway));
  }
  InvocationRejection drainingRefusal(bool root) {
    auto value = refusal("SERVER_DRAINING", "the Server is draining for its exit; nothing new starts here", 503, root);
    // The Server is leaving: other Servers avoid it as long as they may (they also drop it
    // from their candidates once their member table shows it draining).
    value.avoidMs = serverConfig.avoidMaxMs;
    return value;
  }
  void countDrainRefusal(const std::string& source) { ++drain.refused[source]; }
  // At the deadline, the ingress requests still in flight are cut (the ones executing here
  // are lost with their processes first): RESULT_UNCERTAIN, counted apart.
  kj::Promise<void> ingressCutoff() { return cutoff.addBranch(); }
  void cutIngress() { if (cutoffFulfiller) cutoffFulfiller->reject(coworkerd::tagRpcError(KJ_EXCEPTION(DISCONNECTED, DRAIN_CUT), "INGRESS_DRAIN_CUT")); }
  static bool drainCut(const kj::Exception& error) { return rpcFailureCode(error) == "INGRESS_DRAIN_CUT" || error.getDescription().startsWith(DRAIN_CUT); }
  void countCutIngress() { ++drain.cutIngress; }
  uint64_t cutIngressCount() const {
    return drain.cutIngress + runtime.invocationSocketBudget()->ingressAssetsCut();
  }
  // GET /__coworkerd/drain?wait=1 answers once the lease is revoked, just before the exit.
  kj::Promise<std::string> waitForDrainEnd() {
    if (drain.finished) return drainJson();
    auto paf = kj::newPromiseAndFulfiller<std::string>();
    drainWaiters.push_back(kj::mv(paf.fulfiller));
    return kj::mv(paf.promise);
  }
  void releaseDrainWaiters() {
    drain.finished = true;
    for (auto& waiter : drainWaiters) waiter->fulfill(drainJson());
    drainWaiters.clear();
  }
  uint32_t pendingDrainResponses = 0;
  void setServerBinary(std::string path, std::string sha256) { serverBinaryPath = std::move(path); serverBinarySha256 = std::move(sha256); }
  std::string serverJson() const {
    return "{\"binaryPath\":\"" + jsonEscape(serverBinaryPath) + "\",\"binarySha256\":\"" + serverBinarySha256 +
        "\",\"pid\":" + std::to_string(::getpid()) + ",\"startedAtUnixMs\":" + std::to_string(serverStartedAtUnixMs) +
        ",\"drainTimeoutMs\":" + std::to_string(serverConfig.drainTimeoutMs) + "}";
  }
  uint64_t deploymentGeneration() const {
    return tenantCatalog ? tenantCatalog->deploymentStatus(false).generation : desiredState.state().generation();
  }
  std::string drainJson() const {
    const auto& r = drain;
    std::ostringstream out;
    out << std::setprecision(17) << "{\"draining\":" << (r.draining ? "true" : "false") << ",\"phase\":\"" << r.phase
        << "\",\"trigger\":\"" << jsonEscape(r.trigger) << "\",\"timeoutMs\":" << serverConfig.drainTimeoutMs
        << ",\"startedAtUnixMs\":" << r.startedAtUnixMs << ",\"announce\":{\"status\":\"" << jsonEscape(membership.view().drainAnnounce)
        << "\",\"announcedAtUnixMs\":" << membership.view().drainAnnouncedAtUnixMs << ",\"attempts\":" << membership.view().drainAnnounceAttempts
        << "},\"outcome\":\"" << r.outcome << "\",\"drainedAtUnixMs\":" << r.drainedAtUnixMs
        << ",\"inFlightAtStart\":" << r.inFlightAtStart << ",\"inFlightNow\":" << inFlightJson(r.progress)
        << ",\"inFlightAtDeadline\":" << r.inFlightAtDeadline << ",\"killedCalls\":" << r.killedCalls
        << ",\"killedContexts\":" << r.killedContexts << ",\"killedProcesses\":" << r.killedProcesses
        << ",\"cutIngress\":" << cutIngressCount() << ",\"webSockets\":{\"ingress\":" << r.webSocketsIngress
        << ",\"execution\":" << r.webSocketsExecution << ",\"toldToGoAway\":" << r.webSocketsToldToGoAway << "},\"durableObjects\":"
        << r.durableObjects << ",\"refused\":{";
    size_t n = 0;
    for (const auto& [source, count] : r.refused) out << (n++ ? "," : "") << "\"" << source << "\":" << count;
    out << "},\"processesClosedAtUnixMs\":" << r.processesClosedAtUnixMs << ",\"close\":" << r.close << ",\"usage\":" << r.usage
        << ",\"revokeStatus\":\"" << jsonEscape(membership.view().revokeStatus) << "\",\"revokedAtUnixMs\":" << membership.view().revokedAtUnixMs
        << ",\"exitAtUnixMs\":" << r.exitAtUnixMs << ",\"exitCode\":" << r.exitCode
        << ",\"deployment\":{\"revisionAtStart\":" << (tenantCatalog ? "null" : std::to_string(r.deploymentRevisionAtStart))
        << ",\"generationAtStart\":" << r.deploymentGenerationAtStart
        << ",\"revisionNow\":" << (tenantCatalog ? "null" : std::to_string(desiredState.state().revision()))
        << ",\"generationNow\":" << deploymentGeneration() << "}"
        << ",\"emergency\":";
    if (r.emergency.empty()) out << "null";
    else out << "{\"trigger\":\"" << jsonEscape(r.emergency) << "\",\"atUnixMs\":" << r.emergencyAtUnixMs
             << ",\"inFlight\":" << r.inFlightAtEmergency << ",\"killedCalls\":" << r.emergencyKilledCalls
             << ",\"killedContexts\":" << r.emergencyKilledContexts << ",\"killedProcesses\":" << r.emergencyKilledProcesses << "}";
    out << ",\"steps\":[";
    for (size_t i = 0; i < r.steps.size(); ++i)
      out << (i ? "," : "") << "{\"step\":\"" << r.steps[i].step << "\",\"atUnixMs\":" << r.steps[i].atUnixMs << "}";
    out << "]}";
    return out.str();
  }
  static uint32_t requiredMemory(const WorkerSource* source) {
    return source ? source->bound().limits.memoryMiB : 0;
  }
  std::shared_ptr<coworkerd::ProcessCall> selectProcess(const std::string& worker,
      const AdmissionSlot* slot, const coworkerd::ProcessCall* retired = nullptr) {
    auto started = monotonicTimeMs();
    const auto memoryMiB = requiredMemory(slot ? slot->workerSource.get() : nullptr);
    auto call = retired ? runtime.selectReplacement(*retired, memoryMiB) : runtime.select(worker, memoryMiB);
    phaseTiming("process-selection", started);
    if (!call) throw ProcessUnavailable{runtime.quarantined(worker)};
    return call;
  }

  InvocationRejection refusal(std::string code, std::string reason, uint status = 503, bool = false) {
    return {status, std::move(code), std::move(reason),
        admissionCredits.total(), 0,
        std::min(serverConfig.rejectionAvoidMs, serverConfig.avoidMaxMs)};
  }

  std::optional<InvocationRejection> nodeDaemonMemoryRefusal(bool root, bool upgrade = false) {
    const auto* reason = upgrade ? memory.webSocketDaemonRefusal() : memory.ordinaryDaemonRefusal();
    if (reason == nullptr) return std::nullopt;
    auto value = refusal("OVERLOADED", reason, 503, root);
    value.notExecuted = value.retryable = true;
    if (upgrade) value.avoidMs = 0;
    return value;
  }

  InvocationRejection durableStartRefusal(coworkerd::PreExecutionRefusal reason, std::string capacityReason = {}) {
    const auto contract = coworkerd::durableStartRefusalContract(reason);
    auto value = refusal(contract.code, capacityReason.empty() ? contract.reason : std::move(capacityReason),
        contract.status);
    value.notExecuted = contract.notExecuted;
    value.retryable = contract.retryable;
    value.category = contract.category;
    return value;
  }

  std::optional<InvocationRejection> durableCloseRecoveryRefusal(const std::string& objectKey) {
    if (!runtime.durableCloseRecoveryPending(objectKey)) return std::nullopt;
    auto value = refusal("DO_UNAVAILABLE", "the durable process of this object (" +
        runtime.durableProcessFor(objectKey) + ") is being replaced after an unconfirmed storage close");
    value.notExecuted = value.retryable = true;
    return value;
  }

  void observeRefusal(const InvocationRejection& refusal, const std::string& source = "localBinding",
      uint64_t count = 1) {
    placementRejections[refusal.code] += count;
    if (refusal.code == "QUARANTINE_UNAVAILABLE") {
      for (uint64_t i = 0; i < count; ++i) {
        decision("quarantineUnavailable", source == "localIngress" || source == "peerIngress");
      }
    }
    placementRejectionReasons[cleanReason(refusal.reason)] += count;
    observeLocalRefusal(refusal, source, count);
  }

  void observeLocalRefusal(const InvocationRejection& refusal, const std::string& source,
      uint64_t count = 1) {
    counters.refuse(std::cout, serverConfig.serverId, source, refusal.code,
        monotonicTimeMs(), wallTimeMsForTest(), count);
  }

  InvocationRejection processRefusal(const ProcessUnavailable& error, bool root = false) {
    if (error.completionMemory) return nodeResourceRefusal("node completion memory", root);
    auto value = refusal(error.quarantine ? "QUARANTINE_UNAVAILABLE" : "PROCESS_UNAVAILABLE", !error.reason.empty() ? error.reason :
        error.quarantine ? "no ready quarantine process before dispatch" : "no ready workerd process before dispatch", 503, root);
    value.notExecuted = value.retryable = true;
    return value;
  }

  std::optional<InvocationRejection> admission(const std::string& worker, bool root, double deadline,
      bool record = true, bool forwardedRoot = false, const DurableTarget* durable = nullptr,
      bool checkProcess = true, bool preferIdle = false) {
    auto started = monotonicTimeMs();
    auto timing = kj::defer([&] { phaseTiming("admission", started); });
    auto rejected = [&](std::string code, std::string reason, uint status = 503) {
      auto value = refusal(std::move(code), std::move(reason), status, root);
      if (record) observeRefusal(value, root ? (forwardedRoot ? "peerIngress" : "localIngress") : "localBinding");
      return std::optional<InvocationRejection>(std::move(value));
    };
    if (remainingLeaseMs(deadline) <= 0) {
      if (record) rejectExpiredLease("lease expired before admission");
      return rejected("LEASE_EXPIRED", "lease expired before admission", 410);
    }
    if (!durable) if (auto value = nodeDaemonMemoryRefusal(root)) {
      if (record) observeRefusal(*value, root ? (forwardedRoot ? "peerIngress" : "localIngress") : "localBinding");
      return value;
    }
    if (!checkProcess || (durable ? runtime.durableAvailable(durable->key()) : runtime.available(worker))) {
      if (preferIdle && root && !durable) {
        const auto now = monotonicTimeMs();
        const bool cpuFull = placementCpuFullForTest.value_or(nodeCpu.full(now));
        if (cpuFull) {
          auto value = refusal(coworkerd::NODE_CPU_SATURATED, "node CPU full", 503, root);
          value.avoidMs = 0;
          value.notExecuted = value.retryable = true;
          if (record) observeRefusal(value, forwardedRoot ? "peerIngress" : "localIngress");
          return value;
        }
      }
      return std::nullopt;
    }
    if (durable) if (auto value = durableCloseRecoveryRefusal(durable->key())) {
      if (record) observeRefusal(*value, root ? (forwardedRoot ? "peerIngress" : "localIngress") : "localBinding");
      return value;
    }
    auto value = durable ? refusal("DO_UNAVAILABLE", "the durable process of this object (" +
        runtime.durableProcessFor(durable->key()) + ") is not ready", 503, root) : processRefusal({runtime.quarantined(worker)}, root);
    if (record) observeRefusal(value, root ? (forwardedRoot ? "peerIngress" : "localIngress") : "localBinding");
    return value;
  }

  void sampleNodeCpu() {
    if (!placementCpuFullForTest) nodeCpu.sample(monotonicTimeMs());
  }

  struct Admission {
    std::optional<InvocationRejection> refused;
    std::shared_ptr<AdmissionSlot> slot;
  };
  kj::Promise<Admission> admit(const std::string& worker, bool root, double deadline,
      bool record = true, bool forwardedRoot = false, const DurableTarget* durable = nullptr,
      std::shared_ptr<AdmissionSlot> slot = {}, bool preferIdle = false) {
    auto check = [&] {
      return admission(worker, root, deadline, false, forwardedRoot, durable, true, preferIdle);
    };
    auto failure = check();
    // Only the post-preparation checks have a selected source. Retain
    // that slot and its admission credits while the pool changes over.
    if (!failure && slot && slot->workerSource) {
      const auto needed = requiredMemory(slot->workerSource.get());
      if (needed && !(durable ? runtime.durableAvailable(durable->key(), needed) : runtime.available(worker, needed))) {
        auto ready = co_await runtime.waitForMemory(worker, needed, deadline, durable ? durable->key() : "");
        if (!ready || monotonicTimeMs() >= deadline) {
          failure = processRefusal({!durable && runtime.quarantined(worker)}, root);
        } else {
          failure = check();
        }
      }
    }
    if (!failure) {
      if (slot) co_return Admission{std::nullopt, std::move(slot)};
      auto reserved = reserve(root, worker);
      if (reserved.slot) co_return reserved;
      failure = std::move(reserved.refused);
    }
    if (coworkerd::placementSaturationRefusal(failure->code)) failure->avoidMs = 0;
    else if (failure->category != "process-capacity") failure->category.clear();
    if (record) observeRefusal(*failure, root ? (forwardedRoot ? "peerIngress" : "localIngress") : "localBinding");
    co_return Admission{std::move(failure), {}};
  }

  InvocationRejection nodeResourceRefusal(const char* reason, bool root) {
    auto rejected = refusal("OVERLOADED", reason, 503, root);
    rejected.notExecuted = rejected.retryable = true;
    return rejected;
  }

  kj::Own<coworkerd::NativeExecutionByteCredit> reserveRequestMemory(bool root, uint64_t bytes) {
    auto credit = kj::heap<coworkerd::NativeExecutionByteCredit>(runtime.invocationMemoryBudget(),
        root ? coworkerd::NativeExecutionBytes::INGRESS : coworkerd::NativeExecutionBytes::BINDING, bytes);
    if (!credit->isAcquired()) return {};
    return credit;
  }

  bool requestDescriptorsOverBudget() const {
    return runtime.invocationSocketBudget()->acceptedOverBudget();
  }

  Admission reserve(bool root, const std::string& worker) {
    if (requestDescriptorsOverBudget()) return {nodeResourceRefusal("node descriptors", root), {}};
    // Keep a dispatch's metadata for the lifetime of its slot, even after the
    // foreground response returns its active admission counter.
    auto memory = reserveRequestMemory(root, 4096 + worker.size());
    if (memory.get() == nullptr) return {nodeResourceRefusal("node invocation memory", root), {}};
    auto slot = std::make_shared<AdmissionSlot>(
        admissionCredits.reserve(root), kj::mv(memory));
    slot->server = this;
    slot->root = root;
    return {std::nullopt, std::move(slot)};
  }

  void decision(const std::string& kind, bool ingress = false) {
    ++placementDecisions[kind];
    ++decisionsByKind[ingress ? "ingress" : "binding"][kind];
    std::cout << "[decision] {\"nodeId\":\"" << serverConfig.serverId << "\",\"kind\":\""
              << (ingress ? "ingress" : "binding") << "\",\"decision\":\"" << kind
              << "\",\"observedAtUnixMs\":" << wallTimeMsForTest() << "}" << std::endl;
  }
  void proxyIngress(bool begin) {
    if (begin) ++proxyingIngress;
    else { KJ_ASSERT(proxyingIngress > 0); --proxyingIngress; }
  }
  void observeAttempt(const std::string& target, bool ingress, const std::optional<InvocationRejection>& failure) {
    observeCounter(ingress ? "ingressAttempt" : "bindingAttempt", target, "");
    if (failure && failure->code != "RESULT_UNCERTAIN")
      observeCounter(ingress ? "ingressRejected" : "bindingRejected", target, failure->code);
  }
  void observeStaticAttempt(const std::string& target, const std::optional<InvocationRejection>& failure) {
    observeAttempt(target, false, failure);
    std::cout << "[static-attempt] {\"nodeId\":\"" << target
              << "\",\"kind\":\"binding\",\"failure\":" << (failure ? failure->json() : "null")
              << ",\"observedAtUnixMs\":" << wallTimeMsForTest() << "}" << std::endl;
  }
  bool drawHome() { return std::generate_canonical<double, 53>(random) < serverConfig.homeProbability; }
  void decisionTiming(double started) {
    auto us = (monotonicTimeMs() - started) * 1000;
    if (decisionTimes.size() == MAX_EXECUTION_RECORDS) decisionTimes.pop_front();
    decisionTimes.push_back(us);
    std::cout << "[decision-time] " << std::setprecision(17) << us << std::endl;
  }
  std::string nextPlacementId() { return invocationId(nextPlacementSequence++) + "-placement"; }
  ChildAllocation allocateRoot(SharedVersionPins pins, double deadline) {
    auto tree = coworkerd::invocationName(serverConfig.serverId, epoch(), "-tree-", nextTreeSequence++);
    std::cout << "[root] {\"nodeId\":\"" << serverConfig.serverId << "\",\"treeId\":\"" << tree
              << "\",\"remainingMs\":" << remainingLeaseMs(deadline)
              << ",\"expiresAtMonotonicMs\":" << std::setprecision(17) << deadline
              << ",\"observedAtUnixMs\":" << wallTimeMsForTest() << "}" << std::endl;
    return {tree, {}, 0, 0, 0, 0, 0, deadline,
        std::move(pins), true, serverConfig.serverId};
  }
  void reroute(const std::string& code) { ++placementReroutes[code]; }

  std::string debugPlacement(const std::vector<std::string>& workers) const {
    std::ostringstream out; out << "[";
    size_t n = 0;
    for (const auto& worker : workers) {
      auto order = candidates(worker);
      if (n++) out << ',';
      out << "{\"workerId\":\"" << jsonEscape(worker) << "\",\"home\":\""
          << (order.empty() ? "" : order.front()) << "\",\"candidates\":[";
      for (size_t i = 0; i < order.size(); ++i) { if (i) out << ','; out << "\"" << order[i] << "\""; }
      out << "]}";
    }
    out << "]"; return out.str();
  }

  std::string placementJson() const {
    std::ostringstream out; out << std::setprecision(17) << "{\"inFlight\":{\"roots\":" << admissionCredits.roots()
        << ",\"nested\":" << admissionCredits.nested() << ",\"total\":" << admissionCredits.total()
        << "},\"active\":{\"roots\":" << admissionCredits.activeRoots()
        << ",\"nested\":" << admissionCredits.activeNested()
        << "}"
        << ",\"p\":" << serverConfig.homeProbability
        << ",\"idleMs\":" << serverConfig.idleMs << ",\"hotVersions\":[";
    size_t n = 0;
    for (const auto& [hash, when] : lastExecution) if (hot(hash)) {
      if (n++) out << ',';
      out << "{\"definitionHash\":\"" << hash << "\",\"lastExecutionMonotonicMs\":" << when << "}";
    }
    out << "],\"hotVersionCount\":" << n << ",\"lastExecutionSize\":" << lastExecution.size();
    auto counts = [&out](const char* key, const auto& values) {
      out << ",\"" << key << "\":{"; size_t n = 0;
      // Keys are codes, decisions and refusal reasons; a reason may hold any text (a load failure's).
      for (const auto& [k, v] : values) { if (n++) out << ','; out << "\"" << jsonEscape(k) << "\":" << v; }
      out << "}";
    };
    counts("decisions", placementDecisions); counts("reroutes", placementReroutes); counts("rejections", placementRejections); counts("rejectionsByReason", placementRejectionReasons);
    out << ",\"ingressPlacement\":" << (serverConfig.ingressPlacement ? "true" : "false")
        << ",\"proxyingIngress\":" << proxyingIngress
        << ",\"observability\":" << countersJson()
        << ",\"coldStarts\":{";
    size_t coldIndex = 0;
    for (const auto& [key, count] : coldStarts) {
      if (coldIndex++) out << ',';
      out << "\"" << jsonEscape(key) << "\":" << count;
    }
    out << "},\"decisionsByKind\":{";
    size_t kindIndex = 0;
    for (const auto& [kind, decisions] : decisionsByKind) {
      if (kindIndex++) out << ',';
      out << "\"" << kind << "\":{"; size_t decisionIndex = 0;
      for (const auto& [name, count] : decisions) {
        if (decisionIndex++) out << ',';
        out << "\"" << name << "\":" << count;
      }
      out << '}';
    }
    out << '}';
    out << ",\"decisionMicros\":[";
    for (size_t i = 0; i < decisionTimes.size(); ++i) { if (i) out << ','; out << decisionTimes[i]; }
    out << "]}"; return out.str();
  }

  // ---- The load check ----
  // Before a version's first dispatch to a workerd process -- and again once the last check there is
  // older than the placement idle period (bounded by the idle eviction period), so that an isolate
  // evicted meanwhile is checked when it loads again -- the Server loads the version there as a trial
  // load does (the runtime loads it, its bridge reports the exports, no tenant handler runs and no
  // Binding is given) and dispatches the call only if it loads and the entrypoint the call names can be
  // dispatched to. A failure is an explicit refusal before anything of the call executed, LOAD_FAILED,
  // with a category -- package-unavailable (the code package could not be fetched or verified here:
  // another Server, another cache, may have it), evaluation (syntax, imports, a top-level throw, a
  // missing entrypoint, compatibility flags), limit (CPU or memory while loading) or secret-missing --
  // and a reason cleaned as a trial's message is. The check has its own invocation id (its process
  // call, limit rows and culprit are its own, as a trial's) and fetches the code for the call it
  // precedes: that call's sequence is reserved here, and the cold start, if the check loaded the
  // version, is that call's. A process that exits during the check with the check as its culprit is
  // a limit failure; one that exits without a culprit gives RESULT_UNCERTAIN, as without the
  // check: the version may be what killed it, so the call is never tried elsewhere.
  double loadCheckFreshMs() const {
    const auto evict = serverConfig.processPool.idleEvictMs;
    return evict > 0 ? std::min<double>(evict, serverConfig.idleMs) : serverConfig.idleMs;
  }
  std::string loadRevision(const VersionDefinition& version, const WorkerSource* source = nullptr) const {
    if (source) return source->loadRevision();
    return version.definitionHash + ":" + coworkerd::plainEnvironmentRevision(desiredState.state(), version);
  }
  static std::string loadKey(const std::string& processId, uint64_t generation, const std::string& hash, const std::string& entrypoint) {
    return processId + ":" + std::to_string(generation) + ":" + hash + "#" + (entrypoint.empty() ? "default" : entrypoint);
  }
  static std::string loadKey(const coworkerd::ProcessCall& process, const std::string& hash, const std::string& entrypoint) {
    return loadKey(process.processId, process.generation, hash, entrypoint);
  }
  void confirmLoaded(const coworkerd::ProcessCall& process, const std::string& hash, const std::string& entrypoint) {
    loadConfirmed[loadKey(process, hash, entrypoint)] = monotonicTimeMs();
  }
  std::string beginThreadedColdRoute(const VersionDefinition& version, const WorkerSource* source = nullptr) {
    if (!version.hasCode() || !serverConfig.loadCheck ||
        runtime.quarantined(version.workerId)) return {};
    auto process = runtime.threadedGenerationHint(version.workerId, requiredMemory(source));
    if (!process) return {};
    // A scheduling hint only. Actual confirmation and admission select and
    // validate again; the hint itself consumes no process ticket.
    std::string key;
    if (source) {
      key = loadKey(process->first, process->second, source->loadRevision(), "");
    } else {
      const auto& catalog = desiredState.state();
      auto revision = std::pair{catalog.generation(), catalog.revision()};
      if (threadedHintRevision != revision) {
        threadedHintRevision = revision;
        threadedHintLoads.clear();
      }
      auto [hint, inserted] = threadedHintLoads.try_emplace(version.definitionHash);
      if (inserted) hint->second = loadRevision(version);
      key = loadKey(process->first, process->second, hint->second, "");
    }
    auto found = loadConfirmed.find(key);
    if (!threadedColdRoutes.contains(key) && found != loadConfirmed.end() &&
        monotonicTimeMs() - found->second <= loadCheckFreshMs()) return {};
    ++threadedColdRoutes[key];
    return key;
  }
  void endThreadedColdRoute(const std::string& key) {
    if (key.empty()) return;
    auto found = threadedColdRoutes.find(key);
    KJ_ASSERT(found != threadedColdRoutes.end() && found->second > 0);
    if (--found->second == 0) threadedColdRoutes.erase(found);
  }
  // One load probe on a selected process: what the runtime reported, or how the probe failed.
  struct LoadProbe {
    std::string checkId, processId, report, failure, culprit, workerId;
    std::string notSent;  // why the probe was not sent (nothing reached the process)
    uint64_t generation = 0;
    bool timedOut = false, exited = false, cpuExceeded = false, memoryExceeded = false;
    double elapsedMs = 0;
  };
  kj::Promise<LoadProbe> loadProbe(const VersionDefinition& version, std::shared_ptr<coworkerd::ProcessCall> process,
      const std::string& entrypoint, double deadline, const std::string& forInvocation,
      std::shared_ptr<const WorkerSource> source) {
    LoadProbe probe;
    probe.checkId = serverConfig.serverId + "." + epoch() + "-load-" + std::to_string(nextLoadCheckSequence++);
    probe.workerId = version.workerId;
    process->workerId = version.workerId; process->versionId = version.versionId;
    process->invocationId = probe.checkId; process->treeId = probe.checkId;
    probe.processId = process->processId;
    probe.generation = process->generation;
    std::optional<WorkerLoads::Probe> load;
    if (source) {
      KJ_REQUIRE(workerLoads.has_value(), "missing Worker catalog");
      load.emplace(*workerLoads, probe.checkId, forInvocation, probe.processId, probe.generation, deadline, source);
    }
    kj::String descriptor;
    try {
      descriptor = encodeDescriptor(version, probe.checkId, probe.checkId, 0, 0, 0, deadline, std::make_shared<const VersionPins>(),
          *process, serverConfig.serverId, entrypoint, true, true, source ? std::string() : forInvocation,
          false, nullptr, nullptr, {}, nullptr, nullptr, source.get());
    } catch (const ProcessUnavailable& error) {
      // The secret dictionary could not take the values: nothing is sent, the call may go elsewhere.
      probe.notSent = error.reason;
      process->finish();
      co_return probe;
    }
    const auto started = monotonicTimeMs();
    auto opened = runtime.open(process, descriptor, version.definitionHash);
    // Kept until the probe ends: dropping it would cancel the dispatch.
    auto ready = kj::mv(opened.ready);
    auto remaining = [deadline]() { return static_cast<int64_t>(std::max(0.0, deadline - monotonicTimeMs()) * 1000) * kj::MICROSECONDS; };
    try {
      auto getHttp = opened.dispatcher.getHttpServiceRequest().send();
      auto service = factory.capnpToKj(getHttp.getHttp());
      auto client = kj::newHttpClient(*service);
      kj::HttpHeaders requestHeaders(headers);
      auto call = client->request(kj::HttpMethod::GET, "http://coworkerd-load/", requestHeaders, uint64_t(0));
      auto exit = process->onExit().then([]() -> kj::HttpClient::Response { KJ_UNREACHABLE; });
      auto response = co_await timer.timeoutAfter(remaining(), kj::mv(call.response).exclusiveJoin(kj::mv(exit)));
      auto body = co_await timer.timeoutAfter(remaining(), response.body->readAllText(65536));
      KJ_REQUIRE(response.statusCode == 200, "the runtime answered the load check with an HTTP error", response.statusCode);
      probe.report = body.cStr();
    } catch (const kj::Exception& error) {
      probe.failure = error.getDescription().cStr();
      probe.timedOut = monotonicTimeMs() >= deadline;
    }
    if (!probe.failure.empty() && !probe.timedOut) {
      // The connection to workerd failed: let the pool observe the exit (it reads the culprit then), bounded.
      std::string ended;
      try { co_await timer.timeoutAfter(1000 * kj::MILLISECONDS, process->onExit()); }
      catch (const kj::Exception& error) { ended = error.getDescription().cStr(); }
      probe.exited = ended.find("exited") != std::string::npos;
      if (probe.exited) probe.culprit = culpritOf(probe.checkId);
    }
    // Rows of this probe's own identity: the limits its load (or its request) hit.
    probe.cpuExceeded = process->cpuLimitExceeded();
    probe.memoryExceeded = process->memoryLimitExceeded();
    process->finish();
    probe.elapsedMs = monotonicTimeMs() - started;
    co_return probe;
  }
  kj::Promise<LoadCheck> loadCheck(std::shared_ptr<const VersionDefinition> version, std::string entrypoint,
      double deadline, bool root, std::optional<uint64_t> replacementSequence = std::nullopt,
      std::shared_ptr<const WorkerSource> source = {}) {
    if (!serverConfig.loadCheck || !version->hasCode()) co_return LoadCheck{};
    const auto memoryMiB = requiredMemory(source.get());
    if (const auto hint = runtime.threadedGenerationHint(version->workerId, memoryMiB)) {
      const auto key = loadKey(hint->first, hint->second, loadRevision(*version, source.get()), entrypoint);
      // A cached check sends nothing to the process. It must not acquire and
      // immediately release a call ticket, which would wake its tenant queue.
      if (const auto found = loadConfirmed.find(key); found != loadConfirmed.end() &&
          monotonicTimeMs() - found->second <= loadCheckFreshMs()) co_return LoadCheck{};
    }
    // The process the dispatch will select (the same selection, made again there); none: the
    // dispatch refuses.
    auto process = runtime.select(version->workerId, memoryMiB);
    if (!process) co_return LoadCheck{};
    auto key = loadKey(*process, loadRevision(*version, source.get()), entrypoint);
    if (auto found = loadConfirmed.find(key); found != loadConfirmed.end() && monotonicTimeMs() - found->second <= loadCheckFreshMs())
      co_return LoadCheck{};
    std::shared_ptr<PendingThreadedLoad> shared;
    const auto pendingKey = key;
    auto complete = kj::defer([this, &shared, &pendingKey] {
      if (shared) {
        threadedLoads.erase(pendingKey);
        shared->fulfiller->fulfill();
      }
    });
    if (auto found = threadedLoads.find(key); found != threadedLoads.end()) {
      auto pending = found->second;
      // The shared check owns its own process admission. A waiter keeps no
      // extra process ticket, invocation number, or another caller's deadline.
      process.reset();
      bool expired = false;
      try {
        auto remaining = static_cast<int64_t>(std::max(0.0, deadline - monotonicTimeMs()) * 1000) * kj::MICROSECONDS;
        co_await timer.timeoutAfter(remaining, pending->done.addBranch());
        // A completed load can release hundreds of waiters. Let ready I/O
        // and existing RPC continuations run before opening their calls.
        co_await coworkerd::yieldForIngress(timer);
      } catch (const kj::Exception&) { expired = true; }
      if (expired || monotonicTimeMs() >= deadline) {
        LoadCheck result;
        result.refusal = refusal("LEASE_EXPIRED", "lease expired during the load check", 410, root);
        co_return result;
      }
      if (pending->result) {
        const auto& result = *pending->result;
        if (!result.refusal) co_return LoadCheck{};
        if (result.refusal->code != "LEASE_EXPIRED") {
          LoadCheck failed;
          failed.refusal = refusal(result.refusal->code, result.refusal->reason, result.refusal->status, root);
          failed.refusal->category = result.refusal->category;
          failed.refusal->notExecuted = result.refusal->notExecuted;
          failed.refusal->retryable = result.refusal->retryable;
          co_return failed;
        }
      }
      // Cancellation or the initiating caller's deadline cannot poison a
      // later caller's check. Select the current generation again.
      co_return co_await loadCheck(std::move(version), std::move(entrypoint), deadline, root,
          replacementSequence, std::move(source));
    }
    auto signal = kj::newPromiseAndFulfiller<void>();
    shared = std::make_shared<PendingThreadedLoad>(kj::mv(signal.promise), kj::mv(signal.fulfiller));
    threadedLoads.emplace(key, shared);
    LoadCheck result;
    result.sequence = replacementSequence ? *replacementSequence : nextSequence++;
    const auto forInvocation = invocationId(result.sequence);
    const std::string entrypointName = entrypoint.empty() ? "default" : entrypoint;
    std::string category, detail, message;
    bool coldLoad = false;
    LoadProbe probe;
    for (int attempt = 0;; ++attempt) {
      probe = co_await loadProbe(*version, std::move(process), entrypoint, deadline, forInvocation, source);
      category.clear(); detail.clear(); message.clear(); coldLoad = false; result.refusal.reset();
      bool limitWithoutEvidence = false;
      if (!probe.notSent.empty()) {
        result.refusal = processRefusal(ProcessUnavailable{false, probe.notSent}, root);
      } else if (probe.timedOut) {
        result.refusal = refusal("LEASE_EXPIRED", "lease expired during the load check", 410, root);
      } else if (probe.culprit == "fatal") {
        category = "evaluation"; detail = "V8_FATAL";
        message = "the workerd process ended with a V8 fatal error attributed to this load";
      } else if (!probe.culprit.empty()) {
        category = "limit"; detail = "LIMIT_EXCEEDED";
        message = probe.culprit == "memory"
            ? "memory limit exceeded while loading: the workerd process died of a fatal out-of-memory and this load was its culprit"
            : "CPU limit exceeded while loading: the workerd process was killed and this load was its culprit";
      } else if (!probe.failure.empty()) {
        // Nothing of the call ran, but the cause is unknown: as without the check, never tried elsewhere.
        result.refusal = refusal("RESULT_UNCERTAIN", probe.exited ? "the workerd process exited during the load check (no culprit recorded)"
            : "the load check could not reach the runtime", 503, root);
      } else {
        capnp::MallocMessageBuilder arena;
        auto json = arena.initRoot<capnp::JsonValue>();
        capnp::JsonCodec().decodeRaw(kj::arrayPtr(probe.report.data(), probe.report.size()), json);
        using coworkerd::json::field;
        auto flag = [&](const char* name) { auto value = field(json, name); return value.isBoolean() && value.getBoolean(); };
        auto string = [&](const char* name) { auto value = field(json, name); return value.isString() ? std::string(value.getString().cStr()) : std::string(); };
        coldLoad = flag("coldLoad");
        if (flag("ok")) {
          if (!flag("entrypointUsable")) {
            category = "evaluation"; detail = "ENTRYPOINT_MISSING";
            message = entrypointName == "default" ? (flag("hasDefault") ? "the default export has no fetch handler" : "there is no default export")
                : "the entrypoint " + entrypointName + " is missing or has no fetch handler";
          }
        } else if (flag("capacityRejected")) {
          result.refusal = refusal("OVERLOADED", "process admission budget is full", 503, root);
          result.refusal->notExecuted = result.refusal->retryable = true;
        } else if (string("stage") == "code") {
          const auto codeStage = string("codeStage"), text = string("message");
          if (codeStage == "secrets") { category = "secret-missing"; detail = "SECRET_MISSING"; message = text; }
          else if (codeStage == "decode") { category = "evaluation"; detail = "INVALID_MODULE"; message = "a module or variable cannot be decoded: " + string("name") + ": " + text; }
          else { category = PACKAGE_UNAVAILABLE; detail = "PACKAGE_UNAVAILABLE"; message = "the code package could not be fetched or verified: " + text; }
        } else if (string("message").starts_with("Trusted ")) {
          // Our own loader failed in a load another call started (they share the isolate): the package.
          category = PACKAGE_UNAVAILABLE; detail = "PACKAGE_UNAVAILABLE"; message = "the code package could not be fetched or verified: " + string("message");
        } else if (auto platform = callPathPlatformFailure(string("stage"), string("message"))) {
          // The process could not get the call's plan from this node: nothing ran, another node may take it, and
          // it is no load failure of the version (no category, so not counted in loadFailures).
          result.refusal = refusal(platform->code, platform->reason, 503, root);
          result.refusal->category = platform->category;
          result.refusal->notExecuted = result.refusal->retryable = true;
        } else {
          const auto applied = runtime.effectiveLimits(probe.workerId);
          auto verdict = classifyLoadRejection(string("stage"), string("name"), string("message"), probe.cpuExceeded, probe.memoryExceeded,
              applied.cpuMs, applied.memoryMiB, coworkerd::nodeCompatibilityEnabled(version->compatibilityDate, version->compatibilityFlags));
          category = verdict.category == "LIMIT_EXCEEDED" ? "limit" : "evaluation";
          detail = verdict.category.empty() ? "LOAD_FAILED" : verdict.category;
          message = verdict.message;
          // A limit without a row of this probe's identity was another request's: the isolate this probe
          // entered had just been condemned. A fresh one is loaded by the next probe.
          limitWithoutEvidence = category == "limit" && !probe.cpuExceeded && !probe.memoryExceeded;
        }
      }
      if (!limitWithoutEvidence || attempt > 0) break;
      process = runtime.select(version->workerId, memoryMiB);
      if (!process) break;
      key = loadKey(*process, loadRevision(*version, source.get()), entrypoint);
    }
    if (!category.empty()) {
      auto [secrets, variables] = trialRedactions(*version, source.get());
      auto value = refusal("LOAD_FAILED", trialClean(message, secrets, variables), 503, root);
      value.category = category;
      result.refusal = std::move(value);
      ++loadFailures[category];
      ++loadFailureDetails[detail];
    }
    ++loadChecks;
    if (coldLoad) ++loadCheckColdLoads;
    if (!result.refusal) {
      loadConfirmed[key] = monotonicTimeMs();
      result.coldLoaded = coldLoad;
    } else {
      loadConfirmed.erase(key);
    }
    auto quoted = [](const std::string& value) { return value.empty() ? std::string("null") : "\"" + jsonEscape(value) + "\""; };
    std::cout << std::setprecision(17) << "[load-check] {\"nodeId\":\"" << jsonEscape(serverConfig.serverId) << "\",\"invocationId\":\""
              << probe.checkId << "\",\"forInvocationId\":\"" << forInvocation << "\",\"target\":\"" << jsonEscape(version->key())
              << "\",\"definitionHash\":\"" << version->definitionHash << "\",\"entrypoint\":\"" << jsonEscape(entrypointName)
              << "\",\"processId\":\"" << probe.processId << "\",\"processGeneration\":" << probe.generation
              << ",\"ok\":" << (result.refusal ? "false" : "true") << ",\"code\":" << quoted(result.refusal ? result.refusal->code : "")
              << ",\"category\":" << quoted(category) << ",\"detail\":" << quoted(detail)
              << ",\"reasonBytes\":" << (result.refusal ? result.refusal->reason.size() : 0) << ",\"coldLoad\":" << (coldLoad ? "true" : "false")
              << ",\"elapsedMs\":" << probe.elapsedMs << ",\"observedAtUnixMs\":" << wallTimeMsForTest() << "}" << std::endl;
    if (shared) shared->result = result;
    co_return result;
  }
  // One line per load failure, on the Server that decided what follows: where it failed, its category
  // and cleaned reason, and whether the call was tried on another candidate.
  void loadFailed(const VersionDefinition& version, const InvocationRejection& failure, const std::string& servedBy,
      const std::string& source, bool rerouted) {
    if (rerouted) ++loadFailureReroutes;
    std::cout << "[load-failed] {\"nodeId\":\"" << jsonEscape(serverConfig.serverId) << "\",\"servedBy\":\"" << jsonEscape(servedBy)
              << "\",\"workerId\":\"" << jsonEscape(version.workerId) << "\",\"versionId\":\"" << jsonEscape(version.versionId)
              << "\",\"definitionHash\":\"" << version.definitionHash << "\",\"category\":\"" << jsonEscape(failure.category)
              << "\",\"reason\":\"" << jsonEscape(cleanReason(failure.reason)) << "\",\"source\":\"" << source
              << "\",\"rerouted\":" << (rerouted ? "true" : "false") << ",\"observedAtUnixMs\":" << wallTimeMsForTest() << "}" << std::endl;
  }
  void drainExecutionReports() { runtime.drainExecutionReports(); }
  void recordHttpForward(bool direct) {
    ++(direct ? directHttpRequests : bridgedHttpRequests);
  }

  // A backend result that arrived after its ingress response was complete: recorded only.
  void lateBackendFailure(const std::string& target, const kj::Exception& error, uint64_t completedAtUnixMs) {
    ++lateBackendFailures;
    // Cleaned before it is shortened: a cut must not leave part of a secret value.
    const std::string detail = cleanReason(error.getDescription().cStr());
    std::cout << "[late-backend-failure] {\"nodeId\":\"" << jsonEscape(serverConfig.serverId) << "\",\"target\":\"" << jsonEscape(target)
              << "\",\"type\":\"" << kj::str(error.getType()).cStr() << "\",\"detail\":\"" << jsonEscape(detail)
              << "\",\"responseCompletedAtUnixMs\":" << completedAtUnixMs << ",\"failedAtUnixMs\":" << wallTimeMsForTest()
              << ",\"lateBackendFailures\":" << lateBackendFailures << "}" << std::endl;
  }

  OpenEvent open(std::shared_ptr<const VersionDefinition> version, std::string kind,
      SharedVersionPins pins, double deadline = 0, std::shared_ptr<AdmissionSlot> slot = {}, const LoadCheck& check = {},
      std::shared_ptr<coworkerd::RequestLease> requestLease = {}) {
    return startExecutionPreparation(prepareRequest(std::move(version), std::move(kind), std::move(pins),
        deadline, std::move(slot), check, std::move(requestLease)));
  }

  RootPreparation prepareRequest(std::shared_ptr<const VersionDefinition> version, std::string kind,
      SharedVersionPins pins, double deadline = 0, std::shared_ptr<AdmissionSlot> slot = {}, const LoadCheck& check = {},
      std::shared_ptr<coworkerd::RequestLease> requestLease = {}, bool mailbox = false) {
    const bool abandonForTest = !abandonedPreparationForTest && kind == "ingress" &&
        version->workerId == platformDefinitions.abandonPreparationWorkerForTest;
    // Exclude already queued terminal reports from this fixture's baseline.
    if (abandonForTest) runtime.drainExecutionReports();
    const auto reportsBefore = abandonForTest ? runtime.pendingExecutionReports() : 0;
    const auto attemptBytesBefore = abandonForTest ? runtime.invocationMemoryBudget()->snapshot()[
        static_cast<size_t>(coworkerd::NativeExecutionBytes::ATTEMPT)] : 0;
    auto preparation = prepareRoot(std::move(version), std::move(kind), std::move(pins),
        deadline, std::move(slot), check, std::move(requestLease), mailbox);
    if (abandonForTest) {
      abandonedPreparationForTest = true;
      // Only the fixture executable installs this target. Retain the actual
      // call AND admission slot while destroying the untracked preparation:
      // a weak receiver that only works after call destruction misses this.
      auto heldSlot = preparation.get<PreparedExecution>().slot;
      auto heldCall = preparation.get<PreparedExecution>().process;
      auto refused = std::make_shared<bool>(false);
      auto originalRefusal = std::exchange(heldCall->onNativeRefused,
          [refused](auto, auto) { *refused = true; });
      {
        auto abandoned = kj::mv(preparation.get<PreparedExecution>());
      }
      runtime.drainExecutionReports();
      expireLeases(monotonicTimeMs());
      KJ_REQUIRE(heldSlot->process == heldCall && !heldCall->hasExecutionTracking());
      KJ_REQUIRE(!*refused && heldCall->preExecutionRefusal == coworkerd::PreExecutionRefusal::UNAVAILABLE,
          "untracked cancellation keeps its reason without a native refusal callback");
      KJ_REQUIRE(runtime.pendingExecutionReports() == reportsBefore &&
          runtime.invocationMemoryBudget()->snapshot()[static_cast<size_t>(coworkerd::NativeExecutionBytes::ATTEMPT)] ==
              attemptBytesBefore && leases.find(heldCall->invocationId) == nullptr,
          "retained untracked call must leave no report, byte reservation or lease");
      heldCall->onNativeRefused = std::move(originalRefusal);
      throw ProcessUnavailable{false, "execution preparation abandoned before submission"};
    }
    return kj::mv(preparation);
  }

  OpenEvent startExecutionPreparation(ExecutionPreparation preparation) {
    if (preparation.is<OpenEvent>()) return kj::mv(preparation.get<OpenEvent>());
    return startPreparedExecution(kj::mv(preparation.get<PreparedExecution>()));
  }

  // Only this owned result may leave CONTROL. The preparation still contains
  // control-only state and must be destroyed here. Refusal/fixture adapters and
  // calls carrying native capabilities are not transferable through this API.
  std::optional<coworkerd::ExecutionGrant> releaseIngressExecution(RootPreparation& preparation) {
    if (!preparation.is<PreparedExecution>()) return {};
    auto& prepared = preparation.get<PreparedExecution>();
    KJ_REQUIRE(prepared.owner == this, "ingress preparation was already released or has another owner");
    if (!transferableIngress(prepared)) return {};
    return releasePreparedIngress(prepared);
  }

  std::optional<coworkerd::ExecutionGrant> releaseBindingExecution(RootPreparation& preparation) {
    if (!preparation.is<PreparedExecution>()) return {};
    auto& prepared = preparation.get<PreparedExecution>();
    KJ_REQUIRE(prepared.owner == this, "binding preparation was already released or has another owner");
    if ((!transferableOrdinary(prepared) && !transferableDurable(prepared)) || prepared.slot->root) return {};
    auto grant = releasePreparedBinding(prepared);
    // A subcall owns its transport lease, not the parent's request deadline.
    grant.reportRequestLease = false;
    return grant;
  }

  // A managed frame is a new object event with its own admission. While the
  // relay lives here, consume the same owned grant on the local transport.
  OpenEvent openManagedSocketEvent(RootPreparation preparation, std::shared_ptr<AdmissionSlot> slot) {
    KJ_REQUIRE(slot->durable && !slot->requestLease && !slot->threadedSql);
    auto grant = releaseBindingExecution(preparation);
    KJ_REQUIRE(grant.has_value(), "managed socket event requires a native object grant");
    auto opened = runtime.openClaimedExecution(slot->process, std::move(*grant), {}, nullptr);
    opened.dispatcher = trackAdmission(kj::mv(opened.dispatcher), std::move(slot), factory, headers,
        localDispatchers, std::exchange(opened.httpEvents, {}));
    return opened;
  }

  void takeBindingHttpOwnership(const std::shared_ptr<AdmissionSlot>& slot) {
    auto state = slot->process->executionClientState();
    KJ_REQUIRE(state != nullptr && state->controlOwnsHttp(), "Binding HTTP was not handed off");
    // No await or new allocation between ownership and its CONTROL resources.
    if (slot->pendingObjectHold) {
      slot->objectHold = std::move(*slot->pendingObjectHold);
      slot->pendingObjectHold.reset();
    }
    runtime.detachExecutionHttp(state->identity());
  }

  std::optional<coworkerd::ExecutionGrant> releasePeerExecution(RootPreparation& preparation) {
    if (!preparation.is<PreparedExecution>()) return {};
    auto& prepared = preparation.get<PreparedExecution>();
    KJ_REQUIRE(prepared.owner == this, "peer preparation was already released or has another owner");
    KJ_REQUIRE(!prepared.grant.direct, "a preparation for another loop needs the mailbox grant");
    if (!transferablePeer(prepared)) return {};
    return releasePreparedPeer(prepared);
  }

  // This performs the control-plane part of a root dispatch without opening a
  // native socket or constructing a native capability. It remains control-owned
  // until its owned grant and reserved returns are delivered to a transport.
  ExecutionPreparation prepareRoot(std::shared_ptr<const VersionDefinition> version, std::string kind,
      SharedVersionPins pins, double deadline = 0, std::shared_ptr<AdmissionSlot> slot = {}, const LoadCheck& check = {},
      std::shared_ptr<coworkerd::RequestLease> requestLease = {}, bool mailbox = false) {
    auto process = selectProcess(version->workerId, slot.get());
    const auto nowMonotonicMs = monotonicTimeMs();
    expireLeases(nowMonotonicMs);
    auto sequence = check.sequence ? check.sequence : nextSequence++;
    auto id = invocationId(sequence);
    if (slot && kind == "ingress" && version->workerId == platformDefinitions.dispatchGenerationWorkerForTest) {
      if (dispatchGenerationFixture.oldSlot) {
        id = dispatchGenerationFixture.id;
        const auto* previous = leases.find(id);
        KJ_REQUIRE(previous && !dispatchGenerationFixture.oldSlot->decided, "fixture needs the first dispatch pending");
        leases.discard(id, previous->generation);
      } else if (!dispatchGenerationFixture.id.empty()) {
        KJ_REQUIRE(!pendingDispatchDecisions.contains(dispatchGenerationFixture.id),
            "the replacement's normal decision must clear its pending dispatch");
      }
    }
    auto expires = deadline > 0 ? deadline : nowMonotonicMs + static_cast<double>(leaseConfig.ttlMs);
    KJ_REQUIRE(std::isfinite(expires), "lease deadline overflow");
    auto source = slot ? std::move(slot->workerSource) : nullptr;
    const auto budget = invocationBudget(*version, source.get());
    InvocationLeaseState lease{id, budget, 0, expires, pins, serverConfig.serverId};
    lease.workerSource = std::move(source);
    lease.requestLease = std::move(requestLease);
    leases.add(id, std::move(lease));
    return prepareExecution(std::move(version), sequence, id, id, std::move(kind), {}, 0, 0,
        budget.subrequestLimit, 0, expires, pins, std::move(slot), std::move(process), serverConfig.serverId,
        check.coldLoaded, nullptr, nullptr, mailbox);
  }

  // ---- Durable Objects ----
  bool durableReady(const std::string& objectKey) { return runtime.durableAvailable(objectKey); }
  bool usesDisposableDurableStorage() const { return serverConfig.processPool.threadedDurableTestStorage; }
  std::string durableProcessFor(const std::string& objectKey) const { return runtime.durableProcessFor(objectKey); }
  std::string durableNotReadyReason(const DurableTarget& target) const {
    return "the durable process of this object (" + durableProcessFor(target.key()) + ") is not ready";
  }
  // How many Durable Object calls led to an object's requests: the most of those in flight, else its latest one's. A call
  // the object makes counts one more (DO_HOP_LIMIT beyond MAX_DURABLE_HOPS): the node's own count, whatever the tenant's
  // code sends.
  struct ObjectActivity { std::multiset<uint16_t> inFlight; uint16_t latest = 0; double lastAt = 0; };
  uint16_t objectHops(const std::string& objectKey) const {
    auto found = objects.find(objectKey);
    if (found == objects.end()) return 0;
    return found->second.inFlight.empty() ? found->second.latest : *found->second.inFlight.rbegin();
  }
  void objectBegin(const std::string& objectKey, uint16_t hops) {
    auto& entry = objects[objectKey];
    entry.inFlight.insert(hops); entry.latest = hops; entry.lastAt = monotonicTimeMs();
    // Bounded: objects without requests in flight are forgotten after ten minutes, or sooner beyond 65536 entries.
    if (objects.size() > 65536 || monotonicTimeMs() - lastObjectPrune > 60000) {
      lastObjectPrune = monotonicTimeMs();
      const double keep = objects.size() > 65536 ? 60000 : 600000;
      std::erase_if(objects, [&](const auto& item) { return item.second.inFlight.empty() && lastObjectPrune - item.second.lastAt > keep; });
    }
  }
  void objectEnd(const std::string& objectKey, uint16_t hops) {
    auto found = objects.find(objectKey);
    if (found == objects.end()) return;
    if (auto at = found->second.inFlight.find(hops); at != found->second.inFlight.end()) found->second.inFlight.erase(at);
    found->second.lastAt = monotonicTimeMs();
  }
  // A tenant's database by name, as the deployment state holds it (null when it has none).
  const coworkerd::DurableObjectNamespace* database(const std::string& tenant, const std::string& name) const {
    return desiredState.state().database(tenant, name);
  }
  const std::map<std::string, coworkerd::DurableObjectNamespace>* databases(const std::string& tenant) const {
    return desiredState.state().databases(tenant);
  }
  // Whose namespace this is: a Worker's class, or a tenant's database (none when no key names it).
  std::optional<coworkerd::DeploymentState::NamespaceOwner> namespaceOwner(const std::string& namespaceId) const {
    auto owner = desiredState.state().namespaceOwner(namespaceId);
    if (!owner) return std::nullopt;
    if (owner->isDatabase()) {
      if (owner->active())
        owner->platformClass = coworkerd::PlatformClassRef{platformDefinitions.product.name, "SqlDatabase"};
    } else if (!owner->platformClass && !platformDefinitions.fixtureClasses.empty()) {
      owner->platformClass = platformDefinitions.fixtureClassFor(*owner);
    }
    return owner;
  }
  std::optional<coworkerd::DeploymentState::NamespaceOwner> databaseNamespace(const DurableTarget& target) const {
    if (tenantCatalog) {
      auto count = coworkerd::data::activeDatabaseShards(tenantCatalog->installedRuntime(),
          target.tenant, target.database, target.namespaceId, target.objectId);
      if (!count || target.className != coworkerd::DATABASE_CLASS_NAME) return {};
      return coworkerd::DeploymentState::NamespaceOwner{target.tenant,
          coworkerd::workerFullId(target.tenant, coworkerd::DATABASE_WORKER_NAME), target.className,
          target.database, "active", *count, coworkerd::PlatformClassRef{platformDefinitions.product.name, "SqlDatabase"}};
    }
    auto owner = namespaceOwner(target.namespaceId);
    if (!owner || !owner->active() || !owner->isDatabase() || owner->tenant != target.tenant ||
        owner->database != target.database || owner->className != target.className ||
        target.objectId != coworkerd::durableObjectIdFromName(target.namespaceId, coworkerd::DATABASE_OBJECT_NAME))
      return std::nullopt;
    return owner;
  }
  // How many shards the class's namespace has (fixed when it was made).
  uint32_t durableShardCount(const std::string& workerId, const std::string& className) const {
    const auto* space = desiredState.state().durableNamespace(workerId, className);
    return space && space->shards ? space->shards : 1024;
  }
  // The version a request to an object runs: its Worker's active one, whose definition declares the class, with the
  // class's namespace active and the one the request names. Null with a code and a reason.
  std::shared_ptr<const VersionDefinition> durableVersion(const std::string& workerId, const DurableTarget& target,
      std::string& code, std::string& reason) const {
    const auto* worker = desiredState.state().worker(workerId);
    if (!worker || !worker->valid || !worker->version) {
      code = "WORKER_INVALID";
      reason = "Worker " + workerId + " has no valid active version" + (worker && !worker->reason.empty() ? ": " + worker->reason : std::string());
      return nullptr;
    }
    const auto* space = desiredState.state().durableNamespace(workerId, target.className);
    if (!worker->version->declares(target.className) || !space || space->id != target.namespaceId || space->status != "active") {
      code = "DO_NAMESPACE_UNAVAILABLE";
      reason = "Durable Object class " + target.className + " of Worker " + workerId + ": " +
          (!worker->version->declares(target.className) ? "the active version " + worker->version->versionId + " does not declare it"
              : !space ? std::string("it has no namespace")
              : space->id != target.namespaceId ? std::string("the request names another namespace")
              : std::string("its namespace is being deleted"));
      return nullptr;
    }
    return worker->version;
  }
  // The "version" a request to a database's object runs. A database's class is the platform's own SQL Worker class,
  // selected by a platform root plan: there is no tenant code and no package, so this definition
  // carries only the identity the node's accounting, its leases and the runtime's descriptor need. Its Worker name
  // cannot be a tenant's (a Worker name never begins with an underscore), so the databases of a tenant have their
  // own lines, their own usage rows and their own admission.
  std::shared_ptr<const VersionDefinition> databaseVersion(const std::string& tenant) const {
    auto found = databaseVersions.find(tenant);
    if (found != databaseVersions.end()) return found->second;
    auto version = std::make_shared<VersionDefinition>();
    version->workerId = tenant + "/" + coworkerd::DATABASE_WORKER_NAME;
    version->versionId = "databases";
    version->compatibilityDate = "2026-08-27";
    version->format = "v2";
    // Not a content hash of anything: no package is ever fetched for it. It is the identity of "this tenant's
    // databases" and must be the same on every node, so it is derived from the name alone.
    version->contentHash = coworkerd::sha256Hex(version->workerId + "/databases/content");
    version->definitionHash = coworkerd::sha256Hex(version->workerId + "/databases/definition");
    version->declaredClasses.push_back(coworkerd::DATABASE_CLASS_NAME);
    databaseVersions.emplace(tenant, version);
    return version;
  }

  // A request to an object that needs only its place with the object to go (DurableLogPort::reserveObject).
  struct PreparedDurable {
    std::shared_ptr<coworkerd::ProcessCall> process;
    coworkerd::RootDispatch root;
    std::pair<uint64_t, uint64_t> catalog;  // of which `root` was made
    // Recheck the binding after the log wait. Never give the tenant's
    // source, secrets or bindings to a platform implementation.
    std::shared_ptr<const WorkerSource> platformBinding;
  };
  PreparedDurable prepareDurable(const VersionDefinition& version, const DurableTarget& target, AdmissionSlot& slot,
      const coworkerd::ProcessCall* retired, std::shared_ptr<const WorkerSource> platformBinding) {
    std::shared_ptr<coworkerd::ProcessCall> process;
    const auto memoryMiB = requiredMemory(slot.workerSource.get());
    if (!retired) process = runtime.selectDurable(target.key(), memoryMiB);
    else if (runtime.durableProcessFor(target.key()) == retired->processId)
      process = runtime.selectReplacement(*retired, memoryMiB);
    if (!process) {
      throw ProcessUnavailable{};
    }
    if (process->threadedDurableRole() &&
        ((target.isDatabase() && !target.platformClass) || (process->threadedDurableTestRole() && target.alarmAtUnixMs))) {
      throw DurableDispatchRefused{{false, 501, "NOT_SUPPORTED", process->threadedDurableTestRole()
          ? "the durable test role supports object requests" : "the threaded durable role supports Worker object requests"}};
    }
    if (target.platformClass && !process->threadedDurableRole())
      throw DurableDispatchRefused{{false, 501, "NOT_SUPPORTED", "platform objects require the threaded durable role"}};
    auto root = durableRoot(version, target, *process, slot.workerSource.get(), platformBinding.get());
    if (process->threadedDurableRole()) {
      slot.durableDefinition = root.fingerprint;
      const auto& binding = target.platformClass ? platformBinding : slot.workerSource;
      if (binding) slot.durablePin = std::shared_ptr<const VersionPin>(binding, &binding->bound().pin);
    }
    if (!process->threadedDurableTestRole()) {
      trackRootNamespace(target.namespaceId);
      if (!target.isDatabase()) {
        // One installation registers every declared class, including classes never opened here.
        for (const auto& name : version.declaredClasses) {
          if (slot.workerSource) {
            auto id = slot.workerSource->namespaceId(name);
            if (!id.empty()) trackRootNamespace(id);
          } else if (const auto* space = desiredState.state().durableNamespace(version.workerId, name);
              space != nullptr && space->status == "active") trackRootNamespace(space->id);
        }
      }
    }
    return {std::move(process), std::move(root), catalogView(), std::move(platformBinding)};
  }
  std::pair<uint64_t, uint64_t> catalogView() const {
    return {desiredState.state().revision(), desiredState.state().generation()};
  }

  // What the process runs for the object, if the catalog still allows the request.
  coworkerd::RootDispatch durableRoot(const VersionDefinition& version, const DurableTarget& target,
      const coworkerd::ProcessCall& process, const WorkerSource* source, const WorkerSource* platformBinding) {
    // These catalog checks must not leave an open marker when no facet will be started.
    if (target.isDatabase()) {
      const auto owner = databaseNamespace(target);
      if (!owner || owner->platformClass != target.platformClass)
        throw DurableDispatchRefused{{false, 409, "DO_NAMESPACE_UNAVAILABLE", "the database namespace changed"}};
    } else {
      if (tenantCatalog) {
        auto binding = target.platformClass ? platformBinding : source;
        auto owner = binding ? catalogClass(*binding, binding->version().workerId, target) : std::nullopt;
        if (!owner || owner->platformClass != target.platformClass ||
            owner->tenant != coworkerd::tenantOf(version.workerId) ||
            (!target.platformClass && &binding->version() != &version))
          throw DurableDispatchRefused{{false, 409, "DO_NAMESPACE_UNAVAILABLE",
              "the admitted Worker is no longer active for this Durable Object namespace"}};
      } else if (target.platformClass) {
        const auto owner = namespaceOwner(target.namespaceId);
        std::string code, reason;
        if (!owner || platformClassFor(owner->workerId, target) != target.platformClass ||
            !durableVersion(owner->workerId, target, code, reason))
          throw DurableDispatchRefused{{false, 409, "DO_NAMESPACE_UNAVAILABLE", "the platform namespace changed"}};
      } else if (process.threadedDurableRole()) {
        std::string code, reason;
        const auto active = durableVersion(version.workerId, target, code, reason);
        if (!active) throw DurableDispatchRefused{{false, 409, code, reason}};
        if (coworkerd::versionPin(*active) != coworkerd::versionPin(version))
          throw DurableDispatchRefused{{false, 409, "VERSION_UNAVAILABLE",
              "the prepared Durable Object version was superseded"}};
      }
      if (auto missing = secretRefusal(version, false, true, source))
        throw DurableDispatchRefused{{false, missing->status, missing->code, missing->reason}};
    }
    const auto limits = source ? source->bound().limits : namedLimits(version.workerId);
    auto root = target.platformClass
        ? std::optional{coworkerd::preparePlatformRootDispatch(*target.platformClass, version,
            std::min(limits.cpuMs, 30000u), limits.memoryMiB, target.namespaceId, target.objectId,
            target.dataEpoch, target.alarmAtUnixMs, target.alarmFacetId, target.isDatabase())}
        : source ? source->rootDispatch(limits.cpuMs, limits.memoryMiB, target.namespaceId,
            target.objectId, target.dataEpoch, target.alarmAtUnixMs, target.alarmFacetId)
        : coworkerd::prepareRootDispatch(desiredState.state(), version, limits.cpuMs, limits.memoryMiB,
            target.namespaceId, target.objectId, target.dataEpoch, target.alarmAtUnixMs, target.alarmFacetId);
    if (!root) throw DurableDispatchRefused{{false, 409, "DO_NAMESPACE_UNAVAILABLE",
        "the Durable Object namespace is unavailable or being deleted"}};
    if (process.threadedDurableRole() && !webSocketRegistry.validateSocketDefinition(target, root->fingerprint))
      throw DurableDispatchRefused{{false, 409, "DO_SOCKET_STALE", "the socket lost its pinned definition"}};
    return std::move(*root);
  }

  // In the turn in which the log's answer arrives: what only the node knows is compared once more, and nothing waits
  // from there until the request is handed over.
  // An object event inherits the caller's tree when there is a caller lease. Events without a caller start a tree.
  RootPreparation prepareDurableExecution(std::shared_ptr<const VersionDefinition> version, const DurableTarget& target,
      std::optional<ChildAllocation> allocation, std::shared_ptr<AdmissionSlot> slot, PreparedDurable prepared,
      coworkerd::DurableLogPort::ObjectReservation checked, const coworkerd::ProcessCall* retired = nullptr,
      bool mailbox = false, SharedVersionPins eventPins = {}) {
    auto& process = prepared.process;
    if (!process->threadedDurableTestRole()) {
      const bool takesCalls = runtime.takesCalls(*process);
      // The process ended or retires since: what the log says of it is not said of the one that follows.
      if (!takesCalls && (checked.ready || checked.channelMissing)) {
        static_cast<coworkerd::DurableLog::ObjectReady&>(checked) = {false, 503, coworkerd::durableNotSentCode(false),
            durableNotReadyReason(target)};
        checked.notReady = true;
      }
      if (!checked.ready) {
        if (checked.code == "DO_VERSION_DRAINING") webSocketRegistry.goAwayObject(target);
        std::cout << "[do-dispatch-refused] {\"object\":\"" << jsonEscape(target.key())
                  << "\",\"processId\":\"" << jsonEscape(process->processId) << "\",\"generation\":" << process->generation
                  << ",\"status\":" << checked.status << ",\"code\":\"" << jsonEscape(checked.code)
                  << "\",\"reason\":\"" << jsonEscape(cleanReason(checked.reason)) << "\"}" << std::endl;
        if (takesCalls && (checked.channelMissing || checked.generationMustClose)) {
          try { runtime.requestAutomaticRotation(process->processId, checked.channelMissing ? "channel" : "object-definition-drain"); }
          catch (...) {
            std::cout << "[do-channel-rotation-failed] {\"processId\":\"" << process->processId
                      << "\",\"generation\":" << process->generation << "}" << std::endl;
          }
        }
        throw DurableDispatchRefused{std::move(checked)};
      }
      slot->objectHold = kj::mv(checked.hold);
      if (slot->workerSource || prepared.platformBinding || target.isDatabase() || prepared.catalog != catalogView()) {
        auto root = durableRoot(*version, target, *process, slot->workerSource.get(), prepared.platformBinding.get());
        if (root.fingerprint != prepared.root.fingerprint)
          throw DurableDispatchRefused{{false, 409, "VERSION_UNAVAILABLE",
              "the prepared Durable Object version was superseded"}};
        prepared.root = std::move(root);
      } else if (target.socket && process->threadedDurableRole() &&
          !webSocketRegistry.validateSocketDefinition(target, prepared.root.fingerprint)) {
        throw DurableDispatchRefused{{false, 409, "DO_SOCKET_STALE", "the socket lost its pinned definition"}};
      }
    }
    const auto nowMonotonicMs = monotonicTimeMs();
    expireLeases(nowMonotonicMs);
    const auto sequence = retired ? retired->invocationSequence : nextSequence++;
    auto id = invocationId(sequence);
    // The request is the object's next event for its log lines.
    startObjectLogEvent(id, target.key());
    // Charge the object event against the same admitted limits as its root
    // descriptor, including the tenant's D1 allowance.
    const auto budget = invocationBudget(*version, slot->workerSource.get());
    if (allocation) {
      if (slot) slot->timing = allocation->timing;
      InvocationLeaseState lease{allocation->treeId, budget, allocation->depth,
          allocation->expiresAtMonotonicMs, allocation->pins, allocation->ingressServerId};
      lease.requestLease = allocation->requestLease;
      lease.workerSource = slot->workerSource;
      leases.add(id, std::move(lease));
      return prepareExecution(std::move(version), sequence, std::move(id), allocation->treeId, "durable", allocation->parentInvocationId,
          allocation->callSequence, allocation->orderSequence, budget.subrequestLimit, allocation->depth,
          allocation->expiresAtMonotonicMs, allocation->pins, std::move(slot), std::move(process), allocation->ingressServerId, false, &target,
          &prepared.root, mailbox);
    }
    auto tree = retired ? retired->treeId : coworkerd::invocationName(serverConfig.serverId, epoch(), "-tree-", nextTreeSequence++);
    const auto expires = retired ? retired->invocationDeadlineMonotonicMs : nowMonotonicMs + static_cast<double>(
        target.alarmAtUnixMs ? leaseConfig.alarmWallMs : leaseConfig.ttlMs);
    auto pins = eventPins ? std::move(eventPins)
        : std::make_shared<const VersionPins>(VersionPins{{version->workerId, coworkerd::versionPin(*version)}});
    InvocationLeaseState lease{tree, budget, 0, expires, pins, serverConfig.serverId};
    lease.workerSource = slot->workerSource;
    if (target.alarmAtUnixMs) {
      lease.requestLease = std::make_shared<coworkerd::RequestLease>(timer);
      lease.requestLease->startFixed(leaseConfig.alarmWallMs * kj::MILLISECONDS);
      if (slot) slot->closeLeaseOnFinish = true;
    }
    leases.add(id, std::move(lease));
    return prepareExecution(std::move(version), sequence, std::move(id), tree, "durable", {}, 0, 0, budget.subrequestLimit,
        0, expires, pins, std::move(slot), std::move(process), serverConfig.serverId, false, &target,
        &prepared.root, mailbox);
  }

  ChildAllocation allocateChild(
      std::string treeId,
      std::string parentInvocationId,
      uint64_t callSequence,
      uint64_t orderSequence,
      double presentedExpiresAtMonotonicMs, SubrequestKind kind = SubrequestKind::worker) {
    const auto nowMonotonicMs = monotonicTimeMs();
    expireLeases(nowMonotonicMs);
    // Coworkerd Servers are assumed to share one trust domain. The trusted runtime
    // descriptor and RemoteInvocation fields are accepted directly. Crossing a
    // trust-domain boundary requires a new authentication and authorization design.
    applyPublishedSocketEnd(parentInvocationId);
    auto* parent = leases.find(parentInvocationId);
    if (!coworkerd::validBindingParent(parent, treeId, presentedExpiresAtMonotonicMs, nowMonotonicMs)) {
      if (parent && !parent->live(nowMonotonicMs) &&
          !parent->held && !parent->budgetHeld) {
        leases.discard(parentInvocationId, parent->generation);
      }
      ++expiredLeaseRejections;
      lastRejection = "lease expired before execution for parent=" +
          parentInvocationId + " tree=" + treeId +
          " nowMonotonicMs=" + std::to_string(nowMonotonicMs) +
          " presentedExpiresAtMonotonicMs=" + std::to_string(presentedExpiresAtMonotonicMs);
      std::cerr << "[server] reject " << cleanReason(lastRejection) << std::endl;
      KJ_FAIL_REQUIRE(lastRejection.c_str());
    }
    auto inherited = coworkerd::inheritLease(*parent);
    auto depth = static_cast<uint16_t>(parent->depth + 1);
    KJ_REQUIRE(depth > parent->depth, "invocation depth overflow");
    if (kind == SubrequestKind::worker && depth > MAX_BINDING_DEPTH) {
      KJ_FAIL_REQUIRE("Binding call depth exceeds the hop limit");
    }
    auto& budget = parent->budget;
    const auto parentRemainingBefore = budget.remaining;
    uint64_t* nextOrder = nullptr;
    if (leaseConfig.naive()) {
      auto orderKey = treeId + "#" + std::to_string(depth);
      auto& expected = nextArrivalOrder[orderKey];
      if (expected == 0) expected = 1;
      if (orderSequence != expected) {
        ++orderRejections;
        lastRejection = "Binding arrival out of order: expected=" +
            std::to_string(expected) + " presented=" +
            std::to_string(orderSequence) + " tree=" + treeId +
            " depth=" + std::to_string(depth);
        std::cerr << "[server] reject " << cleanReason(lastRejection) << std::endl;
        KJ_FAIL_REQUIRE(lastRejection.c_str());
      }
      nextOrder = &expected;
    }
    debitBinding(budget, kind == SubrequestKind::d1, treeId, parentInvocationId);
    if (nextOrder) ++*nextOrder;

    ChildAllocation allocation{
      std::move(treeId),
      std::move(parentInvocationId),
      callSequence,
      orderSequence,
      parentRemainingBefore - budget.remaining,
      budget.remaining,
      depth,
      parent->childDeadline(nowMonotonicMs, leaseConfig.ttlMs),
      parent->pins,
      false,
      inherited.ingressServerId,
    };
    allocation.requestLease = parent->requestLease;
    if (kind == SubrequestKind::object || kind == SubrequestKind::d1)
      allocation.workerSource = parent->workerSource;
    return allocation;
  }

  std::optional<ChildAllocation> allocateActorChild(const std::string& treeId, const std::string& invocationId,
      double presentedDeadline, bool database, const VersionPin& caller, const std::string& callerNamespace,
      std::shared_ptr<const WorkerSource>& eventSource, SharedVersionPins& eventPins) {
    auto* found = leases.find(invocationId);
    const auto now = monotonicTimeMs();
    if (!found && !database && tenantCatalog) {
      // The timer may still name an event whose lease has gone away.
      // Admit its exact active Worker for a new bounded tree.
      eventSource = tenantCatalog->actorSource(caller.workerId, caller.versionId);
      if (eventSource) eventPins = coworkerd::data::idleActorPins(
          tenantCatalog->installedRuntime(), *eventSource, callerNamespace);
    }
    if (!found || !found->hasActiveBudget(now)) return std::nullopt;
    auto& parent = *found;
    if (parent.treeId != treeId || !parent.presents(presentedDeadline)) {
      ++expiredLeaseRejections;
      lastRejection = "lease expired before execution for parent=" + invocationId + " tree=" + treeId;
      KJ_FAIL_REQUIRE(lastRejection.c_str());
    }
    debitBinding(parent.budget, database, treeId, invocationId);
    if (!parent.live(now) || !parent.requestLease) {
      // A finished event can still own the budget for a timer, and a
      // socket event can have a budget without an ingress lease. Keep
      // their admitted pins, but never inherit an expired tree.
      if (!database) {
        eventSource = parent.workerSource;
        eventPins = parent.pins;
      }
      return std::nullopt;
    }
    ChildAllocation allocation{parent.treeId, invocationId, 0, 0, 0, parent.budget.remaining,
        static_cast<uint16_t>(parent.depth + 1), parent.childDeadline(now, leaseConfig.ttlMs), nullptr, false,
        parent.ingressServerId};
    allocation.requestLease = parent.requestLease;
    // A live actor's namespace call belongs to the same admitted Worker
    // as its budget debit. Keep its stored pins for nested bindings.
    allocation.workerSource = parent.workerSource;
    if (!database && parent.workerSource) allocation.pins = parent.pins;
    return allocation;
  }

  OpenEvent executeAllocated(
      std::shared_ptr<const VersionDefinition> version, std::string kind,
      ChildAllocation allocation, std::shared_ptr<AdmissionSlot> slot = {}, const LoadCheck& check = {},
      const coworkerd::ProcessCall* retired = nullptr) {
    return startExecutionPreparation(prepareAllocated(std::move(version), std::move(kind),
        std::move(allocation), std::move(slot), check, retired));
  }

  ExecutionPreparation prepareAllocated(
      std::shared_ptr<const VersionDefinition> version,
      std::string kind,
      ChildAllocation allocation, std::shared_ptr<AdmissionSlot> slot = {}, const LoadCheck& check = {},
      const coworkerd::ProcessCall* retired = nullptr, bool mailbox = false) {
    if (slot) { slot->timing = allocation.timing; slot->entrypoint = allocation.entrypoint; slot->nativeProps = allocation.nativeProps; }
    KJ_REQUIRE(!allocation.nativeProps || slot, "loopback props require an invocation admission slot");
    auto process = selectProcess(version->workerId, slot.get(), retired);
    auto sequence = retired ? retired->invocationSequence : check.sequence ? check.sequence : nextSequence++;
    auto invocationId = this->invocationId(sequence);
    auto source = slot ? std::move(slot->workerSource) : nullptr;
    const auto budget = invocationBudget(*version, source.get());
    InvocationLeaseState lease{
      allocation.treeId,
      budget,
      allocation.depth,
      allocation.expiresAtMonotonicMs,
      allocation.pins,
      allocation.ingressServerId,
    };
    lease.workerSource = std::move(source);
    lease.requestLease = allocation.requestLease;
    lease.outboundPolicy = std::move(allocation.outboundPolicy);
    leases.add(invocationId, std::move(lease));
    return prepareExecution(
        std::move(version),
        sequence,
        std::move(invocationId),
        std::move(allocation.treeId),
        std::move(kind),
        std::move(allocation.parentInvocationId),
        allocation.callSequence,
        allocation.orderSequence,
        budget.subrequestLimit,
        allocation.depth,
        allocation.expiresAtMonotonicMs,
        allocation.pins, std::move(slot), std::move(process), allocation.ingressServerId, check.coldLoaded, nullptr, nullptr, mailbox);
  }

  ExecutionPreparation prepareForwarded(
      std::shared_ptr<const VersionDefinition> version,
      std::string treeId,
      std::string parentInvocationId,
      uint16_t depth,
      double expiresAtMonotonicMs,
      uint64_t callSequence,
      uint64_t orderSequence,
      SharedVersionPins pins, std::shared_ptr<AdmissionSlot> slot = {},
      bool ingressRoot = false, std::string ingressServerId = {}, const LoadCheck& check = {},
      std::shared_ptr<coworkerd::RequestLease> requestLease = {}, bool mailbox = false) {
    auto process = selectProcess(version->workerId, slot.get());
    const auto nowMonotonicMs = monotonicTimeMs();
    expireLeases(nowMonotonicMs);
    if (expiresAtMonotonicMs <= nowMonotonicMs) {
      ++expiredLeaseRejections;
      lastRejection = "lease expired before remote execution for parent=" +
          parentInvocationId + " tree=" + treeId;
      KJ_FAIL_REQUIRE(lastRejection.c_str());
    }
    auto sequence = check.sequence ? check.sequence : nextSequence++;
    auto invocationId = this->invocationId(sequence);
    auto source = slot ? std::move(slot->workerSource) : nullptr;
    const auto budget = invocationBudget(*version, source.get());
    InvocationLeaseState lease{treeId, budget, depth, expiresAtMonotonicMs, pins, ingressServerId};
    lease.workerSource = std::move(source);
    lease.requestLease = std::move(requestLease);
    leases.add(invocationId, std::move(lease));
    return prepareExecution(
        std::move(version),
        sequence,
        std::move(invocationId),
        std::move(treeId),
        ingressRoot ? "ingress" : "peer",
        std::move(parentInvocationId),
        callSequence,
        orderSequence,
        budget.subrequestLimit,
        depth,
        expiresAtMonotonicMs,
        pins, std::move(slot), std::move(process), std::move(ingressServerId), check.coldLoaded,
        nullptr, nullptr, mailbox);
  }

  OpenEvent openForwarded(
      std::shared_ptr<const VersionDefinition> version,
      std::string treeId,
      std::string parentInvocationId,
      uint16_t depth,
      double expiresAtMonotonicMs,
      uint64_t callSequence,
      uint64_t orderSequence,
      SharedVersionPins pins, std::shared_ptr<AdmissionSlot> slot = {},
      bool ingressRoot = false, std::string ingressServerId = {}, const LoadCheck& check = {},
      std::shared_ptr<coworkerd::RequestLease> requestLease = {}) {
    return startExecutionPreparation(prepareForwarded(
        std::move(version), std::move(treeId), std::move(parentInvocationId), depth, expiresAtMonotonicMs,
        callSequence, orderSequence, std::move(pins), std::move(slot), ingressRoot,
        std::move(ingressServerId), check, std::move(requestLease)));
  }

  void recordForward(
      const VersionDefinition& version,
      const ChildAllocation& allocation,
      const std::string& targetServerId) {
    ++forwardedInvocations;
    auto sequence = nextDebitSequence++;
    if (debits.size() == MAX_EXECUTION_RECORDS) debits.pop_front();
    debits.push_back(std::make_shared<DebitRecord>(DebitRecord{
      sequence,
      allocation.treeId,
      allocation.parentInvocationId,
      version.key(),
      targetServerId,
      allocation.charged,
      allocation.remainingAfter,
      allocation.depth,
      allocation.expiresAtMonotonicMs,
    }));
  }

  void recordRelay(
      const std::string& treeId,
      const std::string& parentInvocationId,
      const std::string& target,
      const std::string& targetServerId,
      uint16_t depth,
      double expiresAtMonotonicMs) {
    ++forwardedInvocations;
    auto sequence = nextDebitSequence++;
    if (debits.size() == MAX_EXECUTION_RECORDS) debits.pop_front();
    debits.push_back(std::make_shared<DebitRecord>(DebitRecord{
      sequence, treeId, parentInvocationId, target, targetServerId,
      0, 0, depth, expiresAtMonotonicMs,
    }));
  }

  void observeRemoteInvocationSize(uint64_t bytes, size_t pins) {
    remoteInvocationBytes = bytes;
    remoteInvocationPinCount = pins;
  }

  void rejectPeerUnavailable(std::string detail) {
    ++peerUnavailableRejections;
    lastRejection = std::move(detail);
  }

  void rejectExpiredLease(std::string detail) {
    ++expiredLeaseRejections;
    lastRejection = std::move(detail);
  }

  void rejectVersionUnavailable(std::string detail) {
    ++versionUnavailableRejections;
    if (detail.find(coworkerd::reasons::DEFINITION_UNKNOWN) != std::string::npos) ++versionUnknownRejections;
    else if (detail.find(coworkerd::reasons::DEFINITION_INCONSISTENT) != std::string::npos) ++versionInconsistentRejections;
    else if (detail.find(coworkerd::reasons::CODE_UNAVAILABLE) != std::string::npos) ++versionCodeRejections;
    lastRejection = std::move(detail);
  }

  void rejectPinMismatch(std::string detail) {
    ++versionPinMismatchRejections;
    lastRejection = std::move(detail);
  }

  void rejectPlacementHops(std::string detail) {
    ++placementHopRejections;
    lastRejection = std::move(detail);
  }

private:

  void cancelPreparedExecution(PreparedExecution& prepared) {
    // No transport has consumed this preparation. Unlike a dropped native
    // reply, abandonment here is positive proof that nothing was submitted.
    prepared.process->preExecutionRefusal = coworkerd::PreExecutionRefusal::UNAVAILABLE;
    if (prepared.slot && !prepared.slot->decided) {
      prepared.slot->rejectionCode = "PROCESS_UNAVAILABLE";
      prepared.slot->rejectionReason = "execution preparation abandoned before submission";
      prepared.slot->decide(false);
    }
    if (prepared.slot) prepared.slot->objectHold.neverSent();
    if (prepared.deferredDecision) prepared.deferredDecision(false);
    leases.discard(prepared.process->invocationId, InvocationLeaseGeneration(prepared.leaseGeneration));
  }

  bool transferableOrdinary(const PreparedExecution& prepared) const {
    return prepared.owner == this && prepared.grant.nativeStart.has_value() &&
        prepared.slot && !prepared.slot->durable && !prepared.slot->threadedSql &&
        !prepared.slot->nativeProps && !prepared.threadedDurable && prepared.durableBudget == kj::none;
  }

  bool transferableDurable(const PreparedExecution& prepared) const {
    return prepared.owner == this && prepared.grant.nativeStart.has_value() &&
        prepared.grant.budgetReturn.has_value() && prepared.slot && prepared.slot->durable &&
        !prepared.slot->nativeProps && prepared.threadedDurable && prepared.durableBudget == kj::none &&
        prepared.grant.destination && prepared.grant.destination->durableControl;
  }

  bool transferableIngress(const PreparedExecution& prepared) const {
    return transferableOrdinary(prepared) && prepared.slot->root;
  }

  bool transferablePeer(const PreparedExecution& prepared) const {
    return prepared.owner == this && prepared.grant.nativeStart.has_value() &&
        prepared.slot && !prepared.slot->durable &&
        !prepared.slot->threadedSql && !prepared.slot->nativeProps &&
        !prepared.threadedDurable && prepared.durableBudget == kj::none;
  }

  void trackPreparedExecution(PreparedExecution& prepared) {
    KJ_REQUIRE(prepared.owner == this, "execution preparation belongs to another control owner");
    runtime.trackExecution(prepared.process, prepared.grant,
        prepared.localDefinition ? &prepared.localDefinition->definitionHash : nullptr);
    if (!abandonedTrackedPreparationForTest && prepared.process->workerId ==
        platformDefinitions.abandonTrackedPreparationWorkerForTest) {
      abandonedTrackedPreparationForTest = true;
      // Direct terminalization is immediate. Perform the same preparation
      // rollback that precedes consumption of an abandoned mailbox grant.
      if (prepared.grant.direct) {
        cancelPreparedExecution(prepared);
        prepared.owner = nullptr;
      }
      auto withdrawnGrant = std::move(prepared.grant);
      throw ProcessUnavailable{false, "tracked execution abandoned before submission"};
    }
  }

  void bindPreparedHttp(PreparedExecution& prepared) {
    auto slot = prepared.slot;
    KJ_REQUIRE(slot != nullptr);
    runtime.bindExecutionHttp(prepared.grant, {
      [slot] { slot->decide(true); },
      [slot] { slot->finish(); },
      [weak = std::weak_ptr<AdmissionSlot>(slot)](uint status, kj::StringPtr code) {
        if (auto value = weak.lock()) value->report(status, std::string(code.cStr(), code.size()));
      } // Weak diagnostics do not retain a completed admission.
    }, slot->durable);
  }

  coworkerd::ExecutionGrant releasePreparedIngress(PreparedExecution& prepared) {
    KJ_REQUIRE(transferableOrdinary(prepared), "ordinary preparation is not transferable");
    return releasePreparedBinding(prepared);
  }

  coworkerd::ExecutionGrant releasePreparedBinding(PreparedExecution& prepared) {
    KJ_REQUIRE(transferableOrdinary(prepared) || transferableDurable(prepared),
        "native preparation is not transferable");
    trackPreparedExecution(prepared);
    if (prepared.slot->durable) {
      // DurableLogPort::ObjectHold stays on CONTROL; DurableLog::ObjectHold
      // stays on the log's loop. Only terminal facts cross the receiving loop.
      // sent() already ran in the reservation turn, before any handoff.
      auto hold = std::make_shared<coworkerd::DurableLogPort::ObjectHold>(std::move(prepared.slot->objectHold));
      prepared.slot->pendingObjectHold = hold;
      runtime.bindExecutionTerminal(prepared.grant.nativeStart->identity(), [hold](bool neverSent) {
        if (neverSent) hold->neverSent(); else hold->finish();
      });
    }
    bindPreparedHttp(prepared);
    runtime.claimTrackedExecution(prepared.process, prepared.grant, prepared.slot->requestLease);
    // All CONTROL registration is complete before handing over the owned value.
    // Sender/token destruction returns an abandoned transfer through its exact
    // reserved channels. No ProcessCall, AdmissionSlot or KJ capability moves.
    prepared.owner = nullptr;
    if (prepared.deferredDecision) prepared.deferredDecision(true);
    if (!abandonedReleasedPreparationForTest && prepared.process->workerId ==
        platformDefinitions.abandonReleasedPreparationWorkerForTest) {
      abandonedReleasedPreparationForTest = true;
      // Both CONTROL execution and accepting-loop transfer abandon here, after
      // rollback is disarmed and before a transport can issue a native open.
      auto duplicateClaim = kj::runCatchingExceptions([&] {
        runtime.claimTrackedExecution(prepared.process, prepared.grant, prepared.slot->requestLease);
      });
      KJ_REQUIRE(duplicateClaim != kj::none, "released execution cannot be claimed twice");
      std::thread([owned = std::move(prepared.grant)] {}).join();
      throw ProcessUnavailable{false, "released execution abandoned before submission"};
    }
    return std::move(prepared.grant);
  }

  coworkerd::ExecutionGrant releasePreparedPeer(PreparedExecution& prepared) {
    KJ_REQUIRE(transferablePeer(prepared), "peer preparation is not transferable");
    trackPreparedExecution(prepared);
    bindPreparedHttp(prepared);
    runtime.claimTrackedExecution(prepared.process, prepared.grant, prepared.slot->requestLease);
    prepared.owner = nullptr;
    if (prepared.deferredDecision) prepared.deferredDecision(true);
    return std::move(prepared.grant);
  }

  OpenEvent startPreparedExecution(PreparedExecution prepared) {
    auto direct = prepared.grant.direct;
    // Includes exceptions after registration but before transport construction.
    // Only cancellation enqueues cleanup; the successful local path stays direct.
    KJ_ON_SCOPE_FAILURE(runtime.cancelDirectExecution(direct));
    const auto invocationId = prepared.process->invocationId;
    const auto generation = InvocationLeaseGeneration(prepared.leaseGeneration);
    const bool transfer = transferableIngress(prepared);
    // The legacy adapters retain their existing rollback. Released ingress
    // grants settle by reserved returns even when no transport consumes them.
    KJ_ON_SCOPE_FAILURE(if (!transfer) leases.discard(invocationId, generation));
    const bool reportHttp = (prepared.grant.nativeStart.has_value() || prepared.grant.direct) && prepared.slot &&
        prepared.slot->root && !prepared.slot->durable;
    auto grant = [&] {
      if (transfer) return releasePreparedIngress(prepared);
      trackPreparedExecution(prepared);
      prepared.owner = nullptr;
      if (prepared.deferredDecision) prepared.deferredDecision(true);
      if (reportHttp) bindPreparedHttp(prepared);
      return std::move(prepared.grant);
    }();
    auto process = std::move(prepared.process);
    auto slot = std::move(prepared.slot);
    auto timing = std::move(prepared.timing);
    const auto started = prepared.started;
    auto opened = transfer
        ? runtime.openClaimedExecution(process, std::move(grant), {}, slot->requestLease)
        : runtime.openTracked(process, std::move(grant),
            slot ? slot->nativeProps : NativeProps(), kj::mv(prepared.durableBudget),
            slot ? slot->requestLease : nullptr, prepared.threadedDurable ? slot : nullptr);
    opened.dispatcher = rpc::EventDispatcher::Client(
        kj::heap<RpcDescriptorDispatcher>(kj::mv(opened.dispatcher), [slot] { if (slot) slot->decide(true); }));
    pathMark(timing, "open-runtime-send");
    phaseTiming("open-runtime-send", started, process);
    opened.ready = kj::mv(opened.ready).then([started, process, timing] {
      pathMark(timing, "open-runtime-response"); phaseTiming("open-runtime-response", started, process);
    });
    auto httpEvents = std::exchange(opened.httpEvents, {});
    if (slot) opened.dispatcher = trackAdmission(std::move(opened.dispatcher), std::move(slot), factory, headers,
        localDispatchers, reportHttp ? std::move(httpEvents) : coworkerd::ExecutionHttpCallbacks{});
    return opened;
  }

  OpenEvent execute(
      std::shared_ptr<const VersionDefinition> version,
      uint64_t sequence, std::string invocationId, std::string treeId, std::string kind,
      std::string parentInvocationId, uint64_t callSequence, uint64_t orderSequence,
      uint32_t subrequestLimit, uint16_t depth, double expiresAtMonotonicMs,
      SharedVersionPins pins, std::shared_ptr<AdmissionSlot> slot, std::shared_ptr<coworkerd::ProcessCall> process,
      std::string ingressServerId = {}, bool coldLoaded = false, const DurableTarget* durable = nullptr,
      const coworkerd::RootDispatch* root = nullptr) {
    auto prepared = prepareExecution(std::move(version), sequence, std::move(invocationId), std::move(treeId),
        std::move(kind), std::move(parentInvocationId), callSequence, orderSequence, subrequestLimit, depth,
        expiresAtMonotonicMs, std::move(pins), std::move(slot), std::move(process),
        std::move(ingressServerId), coldLoaded, durable, root);
    return startExecutionPreparation(kj::mv(prepared));
  }

  ExecutionPreparation prepareExecution(
      std::shared_ptr<const VersionDefinition> version,
      uint64_t sequence,
      std::string invocationId,
      std::string treeId,
      std::string kind,
      std::string parentInvocationId,
      uint64_t callSequence,
      uint64_t orderSequence,
      uint32_t subrequestLimit,
      uint16_t depth,
      double expiresAtMonotonicMs,
      SharedVersionPins pins, std::shared_ptr<AdmissionSlot> slot, std::shared_ptr<coworkerd::ProcessCall> process,
      std::string ingressServerId = {}, bool coldLoaded = false, const DurableTarget* durable = nullptr,
      const coworkerd::RootDispatch* root = nullptr, bool mailbox = false) {

    auto* lease = leases.find(invocationId);
    KJ_ASSERT(lease != nullptr, "execution requires a published invocation lease");
    const auto generation = lease->generation;
    KJ_ON_SCOPE_FAILURE(leases.discard(invocationId, generation));
    std::optional<coworkerd::ExecutionBudgetReturns::Token> budgetReturn;
    std::optional<coworkerd::NativeStartReports::Sender> nativeStart;
    std::shared_ptr<coworkerd::ControlNativeExecution<coworkerd::ProcessCall>> direct;
    // This fixture explicitly exercises a grant abandoned on another owner.
    mailbox |= version->workerId == platformDefinitions.abandonReleasedPreparationWorkerForTest;
    if (mailbox) {
      budgetReturn = executionBudgetReturns.reserve(invocationId, sequence,
          static_cast<uint64_t>(generation), process->generation);
      if (!budgetReturn) {
        if (slot) slot->notExecuted = true;
        throw ProcessUnavailable{false, {}, false, true};
      }
    }

    lease->executionSource = coworkerd::InvocationExecutionSource{
        version->workerId, version->versionId, process->processId, process->generation};
    if (!parentInvocationId.empty() && version->workerId == platformDefinitions.failChildOpenForTest) {
      KJ_FAIL_REQUIRE("child-open fixture stopped dispatch");
    }
    auto timing = slot ? slot->timing : nullptr;
    if (slot) {
      slot->leaseGeneration = generation;
      slot->deadline = expiresAtMonotonicMs;
      slot->requestLease = lease->requestLease;
      slot->outboundPolicy = lease->outboundPolicy != nullptr;
    }
    if (timing) { timing->invocationId = invocationId; timing->treeId = treeId; timing->target = version->key(); }
    pathMark(timing, "open-execution");
    if (slot && durable == nullptr) {
      std::array<unsigned char, 16> receipt;
      KJ_REQUIRE(RAND_bytes(receipt.data(), receipt.size()) == 1, "dispatch receipt unavailable");
      static constexpr char HEX[] = "0123456789abcdef";
      for (auto byte : receipt) { slot->dispatchReceipt += HEX[byte >> 4]; slot->dispatchReceipt += HEX[byte & 15]; }
    }
    if (durable && durable->platformClass) {
      const auto* definition = platformDefinition(durable->platformClass->definition);
      KJ_REQUIRE(definition != nullptr, "the platform definition is unavailable");
      lease->platformSource = InvocationLeaseState::PlatformSource{
          definition, coworkerd::versionPin(*version), process->processId, std::to_string(process->generation)};
    }
    auto descriptor = encodeDescriptor(
        *version,
        invocationId,
        treeId,
        subrequestLimit,
        orderSequence,
        depth,
        expiresAtMonotonicMs,
        pins, *process, ingressServerId, slot ? slot->entrypoint : "", false, false, {}, coldLoaded, durable, root,
        slot ? slot->dispatchReceipt : std::string(), slot ? slot->durableLog : nullptr,
        nullptr, lease->workerSource.get());
    pathMark(timing, "descriptor");
    process->workerId = version->workerId; process->versionId = version->versionId;
    process->invocationId = invocationId; process->treeId = treeId;
    process->invocationSequence = sequence;
    process->invocationDeadlineMonotonicMs = expiresAtMonotonicMs;
    process->nativeOutcomes = std::make_shared<coworkerd::NativeInvocationOutcomes>();
    if (durable == nullptr || mailbox) {
      if (mailbox) nativeStart = runtime.reserveNativeStart(process, static_cast<uint64_t>(generation));
      else direct = runtime.prepareDirectExecution(process, static_cast<uint64_t>(generation));
      if (!nativeStart && !direct) {
        if (slot) slot->notExecuted = true;
        throw ProcessUnavailable{false, {}, false, true};
      }
    }
    if (slot) { slot->process = process; slot->ingressNodeId = ingressServerId; }
    if (executions.size() == MAX_EXECUTION_RECORDS) {
      executions.pop_front();
      ++droppedExecutions;
    }
    executions.push_back(std::make_shared<ExecutionRecord>(ExecutionRecord{
      sequence, process->processId, process->generation,
      treeId,
      invocationId,
      version->key(),
      std::move(kind),
      std::move(parentInvocationId),
      callSequence,
      orderSequence,
      subrequestLimit,
      depth,
      expiresAtMonotonicMs,
      ingressServerId,
      // The load check before this dispatch loaded the version: this call's cold start.
      coldLoaded,
      true,
      generation,
      process->nativeOutcomes,
    }));
    const bool ingress = executions.back()->kind == "ingress";
    const bool peerIngress = ingress && !ingressServerId.empty() && ingressServerId != serverConfig.serverId;
    const auto deferredCpu = slot && durable == nullptr ? coworkerd::deferPreparedCpuUsage(process) : std::function<void(bool)>();
    const bool threadedDurable = durable && process->threadedDurableRole();
    auto decision = [this, lifetime = std::weak_ptr<int>(executionLifetime), slotRef = std::weak_ptr<AdmissionSlot>(slot),
                     version, process, invocationId, generation, treeId = std::move(treeId),
                     ingress, peerIngress, deferredCpu, threadedDurable](bool executed) {
      // Preserve durable accounting on a lost reply. Only the child's explicit pre-execution refusal cancels the charge.
      if (threadedDurable) executed = process->preExecutionRefusal == coworkerd::PreExecutionRefusal::NONE;
      if (deferredCpu) deferredCpu(executed);
      if (lifetime.expired()) return;
      auto pending = pendingDispatchDecisions.find(invocationId);
      if (pending != pendingDispatchDecisions.end() && pending->second.generation == generation)
        pendingDispatchDecisions.erase(pending);
      if (!executed) {
        for (auto& item : executions) if (item->invocationId == invocationId && item->leaseGeneration == generation) {
          if (item.use_count() != 1) item = std::make_shared<ExecutionRecord>(*item);
          item->dispatched = false;
        }
        process->snapshotAfterFailure();
        leases.discard(invocationId, generation);
        const auto current = slotRef.lock();
        const auto refusal = threadedDurable ? this->durableStartRefusal(process->preExecutionRefusal) :
            this->refusal(current && !current->rejectionCode.empty() ? current->rejectionCode : "CODE_UNAVAILABLE",
                current && !current->rejectionReason.empty() ? current->rejectionReason : "Worker unavailable before execution", 503, ingress);
        if (!threadedDurable)
          observeLocalRefusal(refusal, ingress ? (peerIngress ? "peerIngress" : "localIngress") : "localBinding");
        std::cout << "[execution-rejected] {\"invocationId\":\"" << invocationId
                  << "\",\"treeId\":\"" << treeId << "\",\"target\":\"" << version->key()
                  << "\",\"dispatched\":false,\"code\":\"" << refusal.code << "\",\"observedAtUnixMs\":"
                  << wallTimeMsForTest() << "}" << std::endl;
        return;
      }
      if (usage) usage->request(coworkerd::tenantOf(version->workerId));
    };
    std::function<void(bool)> deferredDecision;
    if (slot && (durable == nullptr || threadedDurable)) {
      slot->executionDecision = std::move(decision);
      if (!threadedDurable) pendingDispatchDecisions[invocationId] = {generation, slot,
          coworkerd::nodeCompatibilityEnabled(version->compatibilityDate, version->compatibilityFlags)};
    } else {
      // Preparation alone is not execution. Paths without an admission slot
      // settle this decision when started, or reject it on abandonment.
      deferredDecision = std::move(decision);
    }
    std::cout << "[server] execute target=" << version->key()
              << " kind=" << executions.back()->kind
              << " tree=" << executions.back()->treeId
              << " invocation=" << invocationId << std::endl;
    lastExecution[version->definitionHash] = monotonicTimeMs();
    std::cout << "[execution] {\"nodeId\":\"" << serverConfig.serverId
              << "\",\"processId\":\"" << process->processId << "\",\"processGeneration\":" << process->generation
              << ",\"sequence\":" << sequence << ",\"treeId\":\"" << executions.back()->treeId
              << "\",\"invocationId\":\"" << invocationId << "\",\"target\":\"" << version->key()
              << "\",\"definitionHash\":\"" << version->definitionHash << "\",\"kind\":\"" << executions.back()->kind
              << "\",\"parentInvocationId\":\"" << executions.back()->parentInvocationId
              << "\",\"subrequestLimit\":" << subrequestLimit << ",\"depth\":" << depth
              << ",\"expiresAtMonotonicMs\":" << std::setprecision(17) << expiresAtMonotonicMs
              << ",\"ingressNodeId\":\"" << jsonEscape(ingressServerId) << "\",\"coldStart\":null"
              << ",\"observedAtUnixMs\":" << wallTimeMsForTest() << "}" << std::endl;
    if (slot && ingress && !peerIngress && version->workerId == platformDefinitions.dispatchGenerationWorkerForTest) {
      if (auto held = dispatchGenerationForTest(invocationId, generation, slot)) return std::move(*held);
    }
    auto started = monotonicTimeMs();
    pathMark(timing, "execution-logs");
    if (slot && !durable) process->onNativeRefused = [this, lifetime = std::weak_ptr<int>(executionLifetime),
        invocation = invocationId, receipt = slot->dispatchReceipt, slotRef = std::weak_ptr<AdmissionSlot>(slot)]
        (auto reason, kj::StringPtr message) {
      if (lifetime.expired()) return;
      if (reason == coworkerd::PreExecutionRefusal::LEASE_EXPIRED) {
        if (auto pending = slotRef.lock(); pending && !pending->decided) {
          pending->notExecuted = true;
          pending->rejectionCode = "LEASE_EXPIRED";
          pending->rejectionReason = message.cStr();
          pending->decide(false);
        }
        return;
      }
      confirmCapacityRejection(invocation, receipt,
          reason == coworkerd::PreExecutionRefusal::UNAVAILABLE || reason == coworkerd::PreExecutionRefusal::RETIRING
              ? "owner-unavailable" : "capacity-rejected",
          std::string(message.cStr()));
    };
    if (slot && durable) process->onNeverSent = [slotRef = std::weak_ptr<AdmissionSlot>(slot)] {
      if (auto pending = slotRef.lock()) pending->objectHold.neverSent();
    };
    const bool threadedSql = durable && durable->sqlDeadline && durable->platformClass && process->threadedDurableRole();
    if (!durable) process->ordinaryCpuHeadroom = !nodeCpu.full(monotonicTimeMs());
    if (slot) slot->threadedSql = threadedSql;
    kj::Maybe<capnp::Capability::Client> token;
    if (!mailbox) {
      // The actual budget capability remains on CONTROL; no return mailbox.
      token = capnp::Capability::Client(kj::heap<InvocationBudgetLifetime>(
          [this, lifetime = std::weak_ptr<int>(executionLifetime), invocationId, generation] {
        if (!lifetime.expired()) releaseExecutionBudget(invocationId, generation, monotonicTimeMs());
      }));
    }
    leases.holdBudget(invocationId, generation);
    coworkerd::ExecutionGrant grant(direct ? std::string() : invocationId, sequence, static_cast<uint64_t>(generation),
        direct ? std::string() : process->processId, process->generation,
        direct ? std::string() : version->definitionHash,
        std::string(descriptor.cStr(), descriptor.size()), threadedSql);
    if (slot) slot->objectHold.sent();
    grant.ordinaryCpuHeadroom = process->ordinaryCpuHeadroom;
    grant.destination = process->executionDestination();
    grant.nodeIncarnation = runtime.executionIncarnationPublication();
    grant.budgetReturn = std::move(budgetReturn);
    grant.nativeStart = std::move(nativeStart);
    grant.clientState = process->executionClientState();
    const bool local = bool(direct);
    grant.direct = std::move(direct);
    return PreparedExecution(*this, std::move(grant), std::move(process), std::move(slot),
        kj::mv(token), threadedDurable, started, std::move(timing), std::move(deferredDecision), local ? version : nullptr);
  }

  // The fixture defers a real node decision before sending anything to the
  // child. Only the replacement uses this invocation ID in the child.
  std::optional<OpenEvent> dispatchGenerationForTest(const std::string& invocationId,
      InvocationLeaseGeneration generation, const std::shared_ptr<AdmissionSlot>& slot) {
    auto& fixture = dispatchGenerationFixture;
    if (fixture.id.empty()) {
      fixture.id = invocationId;
      fixture.oldSlot = slot;
      return OpenEvent{rpc::EventDispatcher::Client(kj::Promise<rpc::EventDispatcher::Client>(kj::NEVER_DONE)), kj::READY_NOW};
    }
    if (fixture.oldSlot) {
      auto old = std::move(fixture.oldSlot);
      old->finish();
      auto pending = pendingDispatchDecisions.find(invocationId);
      KJ_REQUIRE(invocationId == fixture.id && pending != pendingDispatchDecisions.end() &&
          pending->second.generation == generation && pending->second.slot.lock() == slot,
          "the stale decision must leave the replacement dispatch pending");
      const auto* lease = leases.find(invocationId);
      KJ_REQUIRE(lease && lease->generation == generation, "the stale decision must leave the replacement lease active");
    }
    return std::nullopt;
  }

public:

  std::optional<std::string> confirmCapacityRejection(const std::string& invocation, const std::string& receipt,
      const std::string& state, const std::string& reason, const std::string& stage = "", const std::string& codeStage = "") {
    auto found = pendingDispatchDecisions.find(invocation);
    if (found == pendingDispatchDecisions.end()) return std::nullopt;
    auto slot = found->second.slot.lock();
    if (!slot || slot->decided || receipt != slot->dispatchReceipt ||
        (state != "capacity-rejected" && state != "load-rejected" && state != "owner-unavailable")) return std::nullopt;
    auto refused = refusal(state == "owner-unavailable" ? "PROCESS_UNAVAILABLE" : "OVERLOADED",
        reason, 503, slot->root);
    if (state == "load-rejected") {
      refused.code = "LOAD_FAILED";
      if (stage == "code") {
        refused.category = codeStage == "secrets" ? "secret-missing" : codeStage == "decode" ? "evaluation" : PACKAGE_UNAVAILABLE;
        refused.reason = codeStage == "decode" ? "a module or variable cannot be decoded: Error: " + reason : reason;
      } else if (auto platform = callPathPlatformFailure(stage, reason)) {
        refused.code = platform->code; refused.category = platform->category; refused.reason = platform->reason;
      } else {
        auto limits = runtime.effectiveLimits(slot->process->workerId);
        auto verdict = classifyLoadRejection(stage, "Error", reason, false, false, limits.cpuMs, limits.memoryMiB,
            found->second.nodeCompatibility);
        refused.category = verdict.category == "LIMIT_EXCEEDED" ? "limit" : "evaluation";
        refused.reason = verdict.message;
      }
      refused.retryable = refused.category == PACKAGE_UNAVAILABLE || refused.code == "PROCESS_UNAVAILABLE";
    } else refused.retryable = true;
    refused.reason = cleanReason(refused.reason).substr(0, 1000);
    refused.notExecuted = true;
    slot->rejectionReason = refused.reason; slot->rejectionCode = refused.code; slot->rejectionCategory = refused.category;
    slot->capacityRejected = state == "capacity-rejected";
    slot->decide(false);
    return refusalBody(refused, slot->deadline);
  }

  InvocationRejection ordinaryOpenFailure(const AdmissionSlot& slot, const kj::Exception& error) {
    if (!slot.notExecuted || slot.rejectionCode.empty())
      return refusal("RESULT_UNCERTAIN", error.getDescription().cStr());
    auto value = refusal(slot.rejectionCode, slot.rejectionReason, slot.rejectionCode == "LEASE_EXPIRED" ? 410 : 503);
    value.category = slot.rejectionCategory;
    value.notExecuted = true;
    value.retryable = slot.rejectionCode == "PROCESS_UNAVAILABLE" || slot.rejectionCode == "OVERLOADED" ||
        slot.rejectionCategory == PACKAGE_UNAVAILABLE;
    return value;
  }

  void reload() {
    desiredState.reload();
  }
  void trackRootNamespace(const std::string& id) {
    if (rootNamespaces.insert(id).second) {
      ++rootNamespaceEpoch;
      if (const auto owner = desiredState.state().namespaceOwner(id)) rootNamespaceTenants[id] = owner->tenant;
      considerRootCleanup(id);
    }
  }
  void considerRootCleanup(const std::string& id) {
    const auto owner = desiredState.state().namespaceOwner(id);
    const auto remembered = rootNamespaceTenants.find(id);
    const auto tenant = owner ? owner->tenant : remembered != rootNamespaceTenants.end() ? remembered->second : std::string();
    if ((owner && owner->status == "deleting") || (!tenant.empty() &&
        (tenantDeleting(tenant) || (tenants && tenants->removedFromCatalog(tenant))))) {
      if (rootCleanupPending.insert(id).second) rootMaintenanceListDirty = true;
    }
  }
  std::shared_ptr<const std::vector<std::string>> rootMaintenanceRequest() {
    const auto catalog = desiredState.state().namespaceEpoch();
    const auto tenantEpoch = tenants ? tenants->epoch() : 0;
    if (!rootMaintenanceDiscoveryReady || rootMaintenanceCatalog != catalog || rootMaintenanceTenants != tenantEpoch) {
      for (const auto& id : rootNamespaces) considerRootCleanup(id);
      rootMaintenanceCatalog = catalog;rootMaintenanceTenants = tenantEpoch;
      rootMaintenanceDiscoveryReady = true;
    }
    if (!rootMaintenanceList || rootMaintenanceListDirty) {
      rootMaintenanceList = std::make_shared<const std::vector<std::string>>(
          rootCleanupPending.begin(), rootCleanupPending.end());
      rootMaintenanceListDirty = false;
    }
    return rootMaintenanceList;
  }
  void rootsMaintained(const std::vector<std::string>& ids) {
    for (const auto& id : ids) {
      if (rootNamespaces.erase(id)) {
        rootNamespaceTenants.erase(id);++rootNamespaceEpoch;
      }
      if (rootCleanupPending.erase(id)) rootMaintenanceListDirty = true;
    }
  }

  std::string deploymentJson() const {
    auto deployment = tenantCatalog ? tenantCatalog->deploymentStatus(false).json : desiredState.json(false);
    return "{\"nodeId\":\"" + jsonEscape(serverConfig.serverId) + "\",\"deployment\":" + deployment +
        ",\"routeRejections\":" + routeRejectionsJson() + ",\"assets\":" + assetStats.json() +
        ",\"serverNowUnixMs\":" + std::to_string(static_cast<uint64_t>(wallTimeMsForTest())) + '}';
  }

  void observeSequenceMapSize(uint64_t size) {
    nextChildSequencesSize = size;
  }

  bool requiresChildSequence() const {
    return leaseConfig.naive();
  }

  void expireForState() {
    expireLeases(monotonicTimeMs());
  }

  void reapExpiredLeases() {
    expireLeases(monotonicTimeMs());
    if (const auto now = monotonicTimeMs(); now - secretDictionaryCollectedMs >= 1000) {
      secretDictionaryCollectedMs = now;
      syncSecretDictionary();
      secretDictionary.collect(now, runtime.residentPlans());
    }
    pruneLogEvents();
    counters.prune(monotonicTimeMs());
    std::erase_if(lastExecution, [&](const auto& entry) { return monotonicTimeMs() - entry.second > serverConfig.idleMs; });
    if (leaseReaperRuns % 50 == 0) {
      const auto stale = 2 * loadCheckFreshMs();
      std::erase_if(loadConfirmed, [&](const auto& entry) { return monotonicTimeMs() - entry.second > stale; });
    }
    ++leaseReaperRuns;
  }

  // The catalog outlives both HTTP and peer admission on CONTROL.
  coworkerd::catalog::GatewayIngress* catalogIngress() const { return tenantCatalog; }

  void useCatalogSources(coworkerd::catalog::GatewayIngress& catalog) {
    KJ_REQUIRE(!workerLoads && leases.records().empty(), "late Worker catalog installation");
    secretDictionary.useCatalog(catalog.currentSecrets().current());
    workerLoads.emplace(leases);
    tenantCatalog = &catalog;
    secretRedactions().builtFor = {UINT64_MAX, UINT64_MAX};
  }

  kj::Promise<std::string> sourceJson(
      const std::string& workerId,
      const std::string& versionId,
      const std::string& expectedHash,
      const std::string& invocationId = {}, const std::string& processId = {},
      const std::string& generation = {}, const std::string& definitionHash = {}) {
    if (workerId.ends_with(coworkerd::PLATFORM_WORKER_SUFFIX) ||
        coworkerd::workerNameOf(workerId) == coworkerd::DATABASE_WORKER_NAME) {
      const auto* found = leases.find(invocationId);
      const VersionPin requested{workerId, versionId, expectedHash, definitionHash};
      KJ_REQUIRE(found && found->platformSource, "platform source requires an admitted event");
      const auto& authority = *found->platformSource;
      KJ_REQUIRE(authority.pin == requested && authority.processId == processId && authority.generation == generation,
          "platform source authority mismatch");
      ++sourceFetches;
      co_return authority.definition->sourceJson(requested);
    }
    KJ_REQUIRE(coworkerd::workerFullName(workerId), "invalid source workerId");
    KJ_REQUIRE(safeName(versionId), "invalid source versionId");
    KJ_REQUIRE(validSha256(expectedHash), "invalid source contentHash");
    auto coldStart = [&](const std::string& observed) {
      const auto key = processId + ":" + generation + ":" + definitionHash;
      if (coldStarts.emplace(key, 1).second) {
        for (auto& execution : executions) if (execution->invocationId == observed) {
          if (execution.use_count() != 1) execution = std::make_shared<ExecutionRecord>(*execution);
          execution->coldStart = true;
        }
        std::cout << "[cold-start] {\"nodeId\":\"" << serverConfig.serverId << "\",\"processId\":\""
                  << processId << "\",\"processGeneration\":" << generation << ",\"invocationId\":\"" << observed
                  << "\",\"target\":\"" << workerId << "@" << versionId << "\",\"definitionHash\":\"" << definitionHash
                  << "\",\"observedAtUnixMs\":" << wallTimeMsForTest() << "}" << std::endl;
      }
    };
    if (workerLoads) {
      auto reply = workerLoads->fetch(invocationId, {workerId, versionId, expectedHash, definitionHash},
          processId, generation, monotonicTimeMs());
      coldStart(reply.invocationId);
      ++sourceFetches;
      co_return std::move(reply.body);
    }
    // Identity is the definition hash; the label alone may name several.
    auto version = exact(workerId + "@" + versionId, validSha256(definitionHash) ? definitionHash : std::string());
    KJ_REQUIRE(version->contentHash == expectedHash, "source contentHash mismatch");
    if (!invocationId.empty()) {
      KJ_REQUIRE(safeName(invocationId) && safeName(processId) && validSha256(definitionHash) &&
          version->definitionHash == definitionHash, "invalid loader observation");
      coldStart(invocationId);
    }
    auto source = co_await desiredState.source(*version);
    ++sourceFetches;
    std::ostringstream output;
    output << "{\"workerId\":\"" << jsonEscape(version->workerId)
           << "\",\"versionId\":\"" << jsonEscape(version->versionId)
           << "\",\"contentHash\":\"" << jsonEscape(version->contentHash)
           << "\",\"source\":\"" << jsonEscape(source) << "\"}";
    co_return output.str();
  }

  kj::Promise<std::string> stateJson(std::string peerConnectionsJson, std::string avoidanceJson,
      std::string peerConnectBudgetJson) {
    while (buildingState) co_await timer.afterDelay(1 * kj::MILLISECONDS);
    buildingState = true;
    const auto release = kj::defer([this]() { buildingState = false; });
    const auto started = coworkerd::eventLoopTrace::trace ? coworkerd::eventLoopTrace::clockNs(CLOCK_MONOTONIC) : 0;
    coworkerd::eventLoopTrace::Span expiry(coworkerd::eventLoopTrace::STATE_EXPIRY);
    expireForState();
    expiry.finish();
    coworkerd::eventLoopTrace::Span snapshot(coworkerd::eventLoopTrace::STATE_SNAPSHOT);
    std::set<const VersionPins*> pinTables;
    size_t pinReferences = 0;
    std::vector<std::pair<std::string, InvocationLeaseState>> stateLeases;
    stateLeases.reserve(leases.records().size());
    for (const auto& [id, lease] : leases.records()) {
      pinTables.insert(lease.pins.get());
      pinReferences += lease.pins->size();
      stateLeases.emplace_back(id, lease);
    }
    // The two bounded histories share their immutable records with the response. A later execution update
    // replaces its record while a response holds this snapshot.
    const auto stateDebits = debits;
    const auto stateExecutions = executions;
    // Native replies can settle while stateJson yields between slices.
    std::vector<coworkerd::NativeInvocationOutcomes> stateNativeOutcomes;
    stateNativeOutcomes.reserve(stateExecutions.size());
    for (const auto& execution: stateExecutions) stateNativeOutcomes.push_back(*execution->nativeOutcomes);
    const auto capturedDropped = droppedExecutions;
    const auto capturedUnix = wallTimeMsForTest();
    const auto capturedMonotonic = monotonicTimeMs();
    snapshot.finish(stateLeases.size()+stateDebits.size()+stateExecutions.size());
    std::ostringstream output;
    output << std::setprecision(17);
    output << "{\"nodeId\":\"" << jsonEscape(serverConfig.serverId)
           << "\",\"peerListenAddress\":\""
           << jsonEscape(serverConfig.peerListenAddress)
           << "\",\"membership\":" << membership.view().json()
           << ",\"server\":" << serverJson() << ",\"version\":" << versionJson()
           << ",\"launch\":" << launch << ",\"configuration\":" << configuration << ",\"management\":" << managementJson()
           << ",\"restartArmed\":" << (restartArm.armed(epoch(), monotonicTimeMs()) ? "true" : "false")
           << ",\"drain\":" << drainJson()
           << ",\"tenants\":" << tenantsJson()
           << ",\"usage\":" << usageJson();
    co_await timer.afterDelay(1 * kj::MICROSECONDS);
    auto processes = co_await runtime.stateJson(serverConfig.idleMs, timer);
    output << ",\"processes\":" << processes;
    co_await timer.afterDelay(1 * kj::MICROSECONDS);
    auto memorySection = co_await memoryStateJson();
    output << ",\"memory\":" << memorySection;
    co_await timer.afterDelay(1 * kj::MICROSECONDS);
    coworkerd::eventLoopTrace::Span coreFields(coworkerd::eventLoopTrace::STATE_CORE_FIELDS);
    output << ",\"logging\":" << coworkerd::AsyncLog::stateJson()
           << ",\"cpuLimitMs\":" << runtime.cpuLimitMs()
           << ",\"memoryLimitMiB\":" << runtime.memoryLimitMiB()
           << ",\"bundles\":" << desiredState.bundlesJson()
           << ",\"preparationMemory\":{\"computations\":" << preparationByteComputations
           << ",\"entries\":" << preparationBytes.size() << ",\"pending\":" << preparationByteFlights.size() << '}'
           << ",\"deployment\":";
    if (tenantCatalog) {
      auto deployment = tenantCatalog->deploymentStatus(true);
      output << deployment.json << ",\"generation\":" << deployment.generation;
    } else {
      output << desiredState.json() << ",\"generation\":" << desiredState.state().generation();
    }
    output << ",\"routeRejections\":" << routeRejectionsJson()
           << ",\"jsRpc\":" << jsRpcJson()
           << ",\"assets\":" << assetStats.json()
           << ",\"maxExecutionRecords\":" << MAX_EXECUTION_RECORDS
           << ",\"droppedExecutions\":" << capturedDropped
           << ",\"leaseCount\":" << stateLeases.size()
           << ",\"leaseVersionPinTables\":" << pinTables.size()
           << ",\"leaseVersionPinReferences\":" << pinReferences
           << ",\"remoteInvocationObjectBytes\":" << remoteInvocationBytes
           << ",\"remoteInvocationPinCount\":" << remoteInvocationPinCount
           << ",\"nextChildSequencesSize\":" << nextChildSequencesSize
           << ",\"leaseMode\":\"" << (leaseConfig.naive() ? "naive" : "correct") << "\""
           << ",\"leaseTtlMs\":" << leaseConfig.ttlMs
           << ",\"clockOffsetMsForTest\":" << serverConfig.clockOffsetMsForTest
           << ",\"serverNowUnixMs\":" << capturedUnix
           << ",\"serverNowMonotonicMs\":" << capturedMonotonic
           << ",\"expiredLeases\":" << expiredLeases
           << ",\"expiredLeaseRejections\":" << expiredLeaseRejections
           << ",\"renewedLeases\":" << renewedLeases
           << ",\"leaseReaperIntervalMs\":" << LEASE_REAPER_INTERVAL_MS
           << ",\"leaseReaperRuns\":" << leaseReaperRuns
           << ",\"defaultSubrequests\":" << leaseConfig.defaultSubrequests
           << ",\"budgetRejections\":" << budgetRejections
           << ",\"orderRejections\":" << orderRejections
           << ",\"forwardedInvocations\":" << forwardedInvocations
           << ",\"httpForwarder\":{\"direct\":" << directHttpRequests
           << ",\"bridge\":" << bridgedHttpRequests << "}"
           << ",\"peerUnavailableRejections\":" << peerUnavailableRejections
           << ",\"placement\":" << [&]() { auto value = placementJson(); value.pop_back(); return value + ",\"avoidance\":" + avoidanceJson + "}"; }()
           << ",\"peerConnections\":" << peerConnectionsJson
           << ",\"forwardingPeerConnections\":" << (forwardingPeerConnections ? forwardingPeerConnections() : "{}")
           << ",\"peerConnectBudget\":" << peerConnectBudgetJson
           << ",\"versionUnavailableRejections\":" << versionUnavailableRejections
           << ",\"versionUnavailableByReason\":{\"definitionUnknown\":" << versionUnknownRejections
           << ",\"definitionInconsistent\":" << versionInconsistentRejections
           << ",\"codeUnavailable\":" << versionCodeRejections << "}"
           << ",\"versionPinMismatchRejections\":" << versionPinMismatchRejections
           << ",\"secretUnavailableRejections\":" << secretUnavailableRejections
           << ",\"secretDictionaryRefusals\":" << secretDictionaryRefusals
           << ",\"secretDictionary\":" << secretDictionary.json(monotonicTimeMs())
           << ",\"placementHopRejections\":" << placementHopRejections
           << ",\"receivedPeerInvocations\":" << receivedPeerInvocations
           << ",\"lastRejection\":\"" << jsonEscape(cleanReason(lastRejection)) << "\""
           << ",\"sourceFetches\":" << sourceFetches
           << ",\"trialLoads\":" << trialLoads << ",\"trialFailures\":" << [&] {
                std::string out = "{";
                for (const auto& [category, count] : trialFailures) {
                  if (out.size() > 1) out += ',';
                  out += "\"" + jsonEscape(category) + "\":" + std::to_string(count);
                }
                return out + '}';
              }()
           << ",\"trialProbes\":" << trialProbes << ",\"trialColdLoads\":" << trialColdLoads << ",\"recentTrials\":[" << [&] {
                std::string out;
                for (const auto& record : recentTrials) { if (!out.empty()) out += ','; out += record; }
                return out;
              }() << ']'
           << ",\"loadCheck\":{\"enabled\":" << (serverConfig.loadCheck ? "true" : "false") << ",\"freshMs\":" << loadCheckFreshMs()
           << ",\"checks\":" << loadChecks << ",\"coldLoads\":" << loadCheckColdLoads << ",\"confirmed\":" << loadConfirmed.size() << "}"
           << ",\"loadFailures\":" << countsJson(loadFailures) << ",\"loadFailureDetails\":" << countsJson(loadFailureDetails)
           << ",\"loadFailureReroutes\":" << loadFailureReroutes << ",\"lateBackendFailures\":" << lateBackendFailures
           << ",\"ingressPlacement\":" << (serverConfig.ingressPlacement ? "true" : "false")
           << ",\"proxyingIngress\":" << proxyingIngress
           << ",\"leases\":[";
    coreFields.finish(static_cast<uint64_t>(output.tellp()));
    co_await timer.afterDelay(1 * kj::MICROSECONDS);
    constexpr size_t RECORD_SLICE = 32;
    for (size_t begin = 0; begin < stateLeases.size(); begin += RECORD_SLICE) {
      coworkerd::eventLoopTrace::Span span(coworkerd::eventLoopTrace::STATE_SLICE);
      for (size_t index = begin; index < std::min(stateLeases.size(), begin + RECORD_SLICE); ++index) {
        const auto& [invocationId, lease] = stateLeases[index];
        if (index > 0) output << ',';
        output << "{\"treeId\":\"" << jsonEscape(lease.treeId)
             << "\",\"invocationId\":\"" << jsonEscape(invocationId)
             << "\",\"subrequestLimit\":" << lease.budget.subrequestLimit
             << ",\"remainingSubrequests\":" << lease.budget.remaining
             << ",\"remainingD1Queries\":" << lease.budget.d1Remaining
             << ",\"depth\":" << lease.depth
             << ",\"expiresAtMonotonicMs\":" << lease.expiresAtMonotonicMs << "}";
      }
      span.finish(1);
      co_await timer.afterDelay(1 * kj::MICROSECONDS);
    }
    output << "],\"debits\":[";
    for (size_t begin = 0; begin < stateDebits.size(); begin += RECORD_SLICE) {
      coworkerd::eventLoopTrace::Span span(coworkerd::eventLoopTrace::STATE_SLICE);
      for (size_t index = begin; index < std::min(stateDebits.size(), begin + RECORD_SLICE); ++index) {
      if (index > 0) output << ',';
      const auto& record = *stateDebits[index];
      output << "{\"sequence\":" << record.sequence
             << ",\"treeId\":\"" << jsonEscape(record.treeId)
             << "\",\"parentInvocationId\":\""
             << jsonEscape(record.parentInvocationId)
             << "\",\"target\":\"" << jsonEscape(record.target)
             << "\",\"targetNodeId\":\""
             << jsonEscape(record.targetServerId)
             << "\",\"charged\":" << record.charged
             << ",\"remainingAfter\":" << record.remainingAfter
             << ",\"depth\":" << record.depth
             << ",\"expiresAtMonotonicMs\":" << record.expiresAtMonotonicMs << "}";
      }
      span.finish(2);
      co_await timer.afterDelay(1 * kj::MICROSECONDS);
    }
    output << "],\"peerOrigins\":{";
    size_t originIndex = 0;
    for (const auto& [origin, count] : peerOrigins) {
      if (originIndex++ > 0) output << ',';
      output << "\"" << jsonEscape(origin) << "\":" << count;
    }
    output << "},\"executions\":[";
    using OpenRefusal = rpc::NativeExecutionRefusal;
    const auto openRefusals = capnp::Schema::from<OpenRefusal>().getEnumerants();
    for (size_t begin = 0; begin < stateExecutions.size(); begin += RECORD_SLICE) {
      coworkerd::eventLoopTrace::Span span(coworkerd::eventLoopTrace::STATE_SLICE);
      for (size_t index = begin; index < std::min(stateExecutions.size(), begin + RECORD_SLICE); ++index) {
      if (index > 0) output << ',';
      const auto& record = *stateExecutions[index];
      output << "{\"sequence\":" << record.sequence
             << ",\"processId\":\"" << record.processId << "\",\"processGeneration\":" << record.processGeneration
             << ",\"treeId\":\"" << jsonEscape(record.treeId)
             << "\",\"invocationId\":\"" << jsonEscape(record.invocationId)
             << "\",\"target\":\"" << jsonEscape(record.target)
             << "\",\"kind\":\"" << jsonEscape(record.kind)
             << "\",\"parentInvocationId\":\"" << jsonEscape(record.parentInvocationId)
             << "\",\"callSequence\":" << record.callSequence
             << ",\"orderSequence\":" << record.orderSequence
             << ",\"subrequestLimit\":" << record.subrequestLimit
             << ",\"depth\":" << record.depth
             << ",\"ingressNodeId\":\"" << jsonEscape(record.ingressServerId)
             << "\",\"coldStart\":" << (record.coldStart ? "true" : "false")
             << ",\"dispatched\":" << (record.dispatched ? "true" : "false")
             << ",\"expiresAtMonotonicMs\":" << record.expiresAtMonotonicMs;
      const auto& native = stateNativeOutcomes[index];
      if (native.openCount != 0) {
        output << ",\"openAttempts\":[";
        for (size_t i = 0; i < native.openCount; ++i) {
          if (i > 0) output << ',';
          const auto& attempt = native.opens[i];
          output << "{\"outcome\":\"" << nativeOpenOutcomeName(attempt.outcome) << '"';
          if (attempt.sequence != 0)
            output << ",\"nodeOwner\":" << attempt.nodeOwner
                   << ",\"owner\":" << attempt.owner << ",\"ownerIncarnation\":" << attempt.ownerIncarnation
                   << ",\"session\":" << attempt.session << ",\"sequence\":" << attempt.sequence
                   << ",\"reservedOpenBytes\":" << attempt.reservedOpenBytes;
          if (attempt.refusal != OpenRefusal::UNSPECIFIED)
            output << ",\"refusal\":\"" << openRefusals[static_cast<uint16_t>(attempt.refusal)].getProto().getName().cStr() << '"';
          output << '}';
        }
        output << ']';
        if (native.httpStatus != 0)
          output << ",\"httpStatus\":" << native.httpStatus
                 << ",\"resultUncertain\":" << (native.resultUncertain ? "true" : "false");
      }
      output << '}';
      }
      span.finish(3);
      co_await timer.afterDelay(1 * kj::MICROSECONDS);
    }
    output << "]";
    uint64_t index = 0;
    for (const auto& [name, section] : stateSections) {
      const auto partStart = coworkerd::eventLoopTrace::trace ? output.tellp() : std::streampos{};
      // The durable log answers in a later turn: its span holds whatever ran until then (STATE_JSON is its own).
      coworkerd::eventLoopTrace::Span partTrace(coworkerd::eventLoopTrace::STATE_SECTION_BASE + index++);
      const auto part = co_await section();
      output << ",\"" << name << "\":" << part;
      if (coworkerd::eventLoopTrace::trace) partTrace.finish(static_cast<uint64_t>(output.tellp() - partStart));
      co_await timer.afterDelay(1 * kj::MICROSECONDS);
    }
    output << "}";
    coworkerd::eventLoopTrace::Span flatten(coworkerd::eventLoopTrace::STATE_FLATTEN);
    auto result = output.str();
    flatten.finish(result.size());
    if (started) coworkerd::eventLoopTrace::record(coworkerd::eventLoopTrace::STATE_ASYNC, started,
        coworkerd::eventLoopTrace::clockNs(CLOCK_MONOTONIC), 0, result.size());
    co_return result;
  }

  // Sections the state endpoint appends after the ones above, each from its own part of the node (egress,
  // peerAuth, storage). The durable log is asked for its one.
  using StateSection = std::function<kj::Promise<std::string>()>;
  void addStateSection(std::string name, StateSection section) {
    stateSections.emplace_back(std::move(name), std::move(section));
  }
  std::vector<std::pair<std::string, StateSection>> stateSections;
  void setDaemonMemory(std::function<kj::Promise<std::string>()> section) { daemonMemory = std::move(section); }
  void setForwardingPeerConnections(std::function<std::string()> section) { forwardingPeerConnections = std::move(section); }
  bool buildingState = false;
  std::function<kj::Promise<std::string>()> daemonMemory;
  std::function<std::string()> forwardingPeerConnections;
  kj::Promise<std::string> memoryStateJson() const {
    auto result = memory.json();
    if (daemonMemory) {
      auto section = co_await daemonMemory();
      result.pop_back(); result += ",\"daemon\":" + section + '}';
    }
    co_return result;
  }

  std::string retainedMemoryJson() const {
    coworkerd::MemoryContainers out;
    uint64_t logObjectBytes = 0, logEventBytes = 0;
    for (const auto& [key, value] : logObjects) logObjectBytes += key.size() + value.first.size();
    for (const auto& [key, value] : logEvents) logEventBytes += key.size();
    out.count("logObjects", logObjects.size(), logObjectBytes);  // Expire after ten quiet minutes, except live invocation leases.
    out.count("logEvents", logEvents.size(), logEventBytes);  // The same ten-minute quiet expiry; checked each second.
    out.count("counterEvents", counters.eventCount(), counters.eventKeyBytes());  // Only the last 60 seconds; reaped even when idle.
    out.count("executions", executions.size());  // Latest MAX_EXECUTION_RECORDS (1024) executions.
    out.count("debits", debits.size());  // Latest MAX_EXECUTION_RECORDS (1024) debits.
    out.count("decisionTimes", decisionTimes.size());  // Latest MAX_EXECUTION_RECORDS (1024) placement timings.
    out.count("recentTrials", recentTrials.size());  // Latest 32 trial records.
    out.count("leases", leases.records().size());  // Held connections, or unheld invocations until their lease deadline.
    out.count("leaseExpiries", leases.expiryCount());  // Deadline queue, including stale renewals until their deadline.
    out.count("nextArrivalOrder", nextArrivalOrder.size());  // Naive-order mode only; retained for the daemon lifetime.
    out.count("loadConfirmed", loadConfirmed.size());  // Old process/version confirmations reaped every 50 reaper runs.
    out.count("objects", objects.size());  // Recent object activity; objectBegin prunes quiet, inactive entries after ten minutes.
    out.count("lastExecution", lastExecution.size());  // Process/version execution times expire after idleMs.
    out.count("counterTotals", counters.totals().size());  // One lifetime total per category/target/code, not per invocation.
    out.count("coldStarts", coldStarts.size());  // Lifetime totals per process/version identity.
    out.count("databaseVersions", databaseVersions.size());  // One synthetic database version per seen tenant.
    out.count("assetStats", assetStats.size());  // Lifetime counters per seen Worker identity.
    return out.json();
  }

  std::string lastRejectionReason() const {
    return lastRejection;
  }

  static std::string countsJson(const std::map<std::string, uint64_t>& values) {
    std::string out = "{";
    for (const auto& [name, count] : values) {
      if (out.size() > 1) out += ',';
      out += "\"" + jsonEscape(name) + "\":" + std::to_string(count);
    }
    return out + '}';
  }

  void observePeerOrigin(const std::string& originServerId) {
    ++receivedPeerInvocations;
    ++peerOrigins[originServerId];
  }
  void observePeerLoopGrant() { ++peerLoopGrants; }
  void observePeerLegacyFallback() { ++peerLegacyFallbacks; }
  uint64_t peerLoopGrantCount() const { return peerLoopGrants; }
  uint64_t peerLegacyFallbackCount() const { return peerLegacyFallbacks; }

  // Trial loads: a deployment asks this Server to load a version before
  // its pointer flips. The probe takes the ordinary process selection
  // (quarantine included) and runtime path, with the ordinary CPU and memory
  // limits and culprit attribution, but it is no tenant request: no admission
  // slot, lease, execution record or placement decision, and nothing it runs
  // can make a subrequest. Trials are counted on their own.
  uint64_t deploymentRevision() const { return desiredState.state().revision(); }
  // The desired state read now (a trial load naming a revision this node has not applied yet).
  kj::Promise<void> refreshDesiredState() { return desiredState.refresh(); }
  std::shared_ptr<const VersionDefinition> definitionByHash(const std::string& hash) const { return desiredState.byHash(hash); }
  std::vector<std::string> missingSecrets(const VersionDefinition& version) const {
    return desiredState.state().missingSecrets(version);
  }
  // What a trial report must not repeat: the values of the version's secrets
  // (this Server's view) and of its variables.
  std::pair<std::vector<std::string>, std::vector<std::string>> trialRedactions(
      const VersionDefinition& version, const WorkerSource* source = nullptr) const {
    std::pair<std::vector<std::string>, std::vector<std::string>> values;
    for (const auto& name : version.secrets) {
      if (source) values.first.push_back(source->bound().secrets.at(name));
      else if (const auto* secret = desiredState.state().secret(version.workerId, name)) values.first.push_back(secret->value);
    }
    for (const auto& variable : version.variables) values.second.push_back(variable.value);
    return values;
  }
  uint32_t cpuLimitMs() const { return runtime.cpuLimitMs(); }
  uint32_t memoryLimitMiB() const { return runtime.memoryLimitMiB(); }
  // What a Worker's executions here are limited to: what it or its tenant names, else this node's.
  coworkerd::WorkerLimits effectiveLimits(const std::string& workerId) const { return runtime.effectiveLimits(workerId); }
  // A trial's process: the tenant's quarantine shard, never an ordinary process.
  std::shared_ptr<coworkerd::ProcessCall> trialProcess(const std::string& worker, const WorkerSource* source) {
    return runtime.selectTrial(worker, requiredMemory(source));
  }
  kj::Promise<bool> waitForTrial(const WorkerSource& source, const coworkerd::catalog::PendingPlacement& placement,
      double deadline) {
    auto next = [&](uint32_t node, uint32_t sandbox) -> std::optional<uint32_t> {
      if (!tenantCatalog->trialCurrent(placement)) return {};
      return placement.nextCap(tenantCatalog->installedRuntime(), node, sandbox);
    };
    if (!co_await runtime.waitForMemory(source.bound().pin.workerId, requiredMemory(&source),
            deadline, {}, next)) co_return false;
    const auto remaining = deadline - monotonicTimeMs();
    if (!(remaining > 0)) co_return false;
    try {
      co_return co_await timer.timeoutAfter(int64_t(remaining * 1000) * kj::MICROSECONDS,
          tenantCatalog->verifyTrial(placement));
    } catch (const kj::Exception&) {
      // The caller receives an availability failure without storage details.
    } catch (const std::exception&) {}
    co_return false;
  }
  bool quarantined(const std::string& worker) const { return runtime.quarantined(worker); }
  bool trialsQuarantined() const { return serverConfig.processPool.quarantineProcesses > 0; }
  std::string nextTrialInvocationId() {
    return serverConfig.serverId + "." + epoch() + "-trial-" + std::to_string(nextTrialSequence++);
  }
  OpenEvent openTrial(const VersionDefinition& version, const std::shared_ptr<coworkerd::ProcessCall>& process,
      const std::string& invocationId, double deadline, const coworkerd::WorkerLimits* limits,
      const std::shared_ptr<const WorkerSource>& source, std::optional<WorkerLoads::Probe>& probe) {
    if (source) {
      KJ_REQUIRE(workerLoads.has_value() && !limits && !probe, "invalid catalog trial");
      probe.emplace(*workerLoads, WorkerLoads::Probe::Trial{}, invocationId, process->processId,
          process->generation, deadline, source);
    }
    auto descriptor = encodeDescriptor(version, invocationId, invocationId, 0, 0, 0, deadline,
        std::make_shared<const VersionPins>(), *process, serverConfig.serverId, "", true,
        false, {}, false, nullptr, nullptr, {}, nullptr, limits, source.get());
    process->workerId = version.workerId; process->versionId = version.versionId;
    process->invocationId = invocationId; process->treeId = invocationId;
    return runtime.open(process, descriptor, version.definitionHash);
  }
  // The culprit a workerd exit or kill confirmed for this invocation.
  std::string culpritOf(const std::string& invocationId) {
    auto text = runtime.culpritRecordsJson();
    capnp::MallocMessageBuilder message;
    auto json = message.initRoot<capnp::JsonValue>();
    capnp::JsonCodec().decodeRaw(kj::arrayPtr(text.data(), text.size()), json);
    for (auto [list, kind] : {std::pair{"recentMemoryCrashes", "memory"}, std::pair{"recentKills", "cpu"},
        std::pair{"recentFatalExits", "fatal"}}) {
      auto entries = coworkerd::json::field(json, list);
      if (!entries.isArray()) continue;
      for (auto entry : entries.getArray()) {
        auto culprit = entry.isObject() ? coworkerd::json::field(entry, "culprit") : capnp::JsonValue::Reader();
        if (!culprit.isObject()) continue;
        auto id = coworkerd::json::field(culprit, "invocationId");
        if (id.isString() && id.getString() == invocationId.c_str()) return kind;
      }
    }
    return {};
  }
  void recordTrial(const std::string& category, bool dispatched, bool coldLoad, std::string record) {
    ++trialLoads;
    if (dispatched) ++trialProbes;
    if (coldLoad) ++trialColdLoads;
    if (!category.empty()) ++trialFailures[category];
    if (recentTrials.size() == 32) recentTrials.pop_front();
    recentTrials.push_back(std::move(record));
  }

private:
  const coworkerd::PlatformDefinitions platformDefinitions = coworkerd::loadPlatformDefinitions();
  kj::String encodeDescriptor(
      const VersionDefinition& version,
      const std::string& invocationId,
      const std::string& treeId,
      uint32_t subrequestLimit,
      uint64_t orderSequence,
      uint16_t depth,
      double expiresAtMonotonicMs,
      const SharedVersionPins& pins, const coworkerd::ProcessCall& process,
      const std::string& ingressServerId, const std::string& entrypoint, bool trial = false,
      bool loadCheck = false, const std::string& sourceInvocationId = {}, bool coldLoaded = false,
      const DurableTarget* durable = nullptr, const coworkerd::RootDispatch* root = nullptr,
      const std::string& dispatchReceipt = {}, const coworkerd::DurableLogPort* durableLog = nullptr,
      const coworkerd::WorkerLimits* trialLimits = nullptr, const WorkerSource* source = nullptr) const {
    // Warm execution can skip the source endpoint. Check the deployment
    // here as well, before reading any file-backed dispatch state.
    const bool tenantWorker = workerLoads.has_value() && !(durable && durable->platformClass);
    KJ_REQUIRE((source != nullptr) == tenantWorker, "wrong Worker deployment for descriptor");
    if (source && !runtime.covers(process, requiredMemory(source)))
      throw ProcessUnavailable{runtime.quarantined(version.workerId)};
    auto encodeJson = [&](rpc::InvocationDescriptor::Reader descriptor) {
      capnp::MallocMessageBuilder message(128);
      auto json = message.initRoot<capnp::JsonValue>();
      capnp::JsonCodec().encode(descriptor, json);
      auto value = coworkerd::json::encodeCompact(json.asReader());
      value.pop_back();
      value += ",\"nativeNamespaces\":[";
      bool first = true;
      for (const auto& className: version.declaredClasses) {
        std::string id;
        if (source) {
          id = source->namespaceId(className);
        } else {
          const auto* space = desiredState.state().durableNamespace(version.workerId, className);
          if (space && space->status == "active") id = space->id;
        }
        value += (first ? "" : ",") + std::string("{\"className\":\"") + jsonEscape(className) +
            "\",\"namespaceId\":\"" + jsonEscape(id) + "\"}";
        first = false;
      }
      value += "]}";
      return value;
    };
    capnp::MallocMessageBuilder message;
    auto descriptor = message.initRoot<rpc::InvocationDescriptor>();
    descriptor.setServerId(serverConfig.serverId.c_str());
    descriptor.setProcessId(process.processId.c_str());
    descriptor.setProcessGeneration(process.generation);
    descriptor.setIngressServerId(ingressServerId.c_str());
    WorkerLoads::describe(descriptor, version, source, source ? nullptr : &desiredState.state());
    descriptor.setEntrypoint(entrypoint.c_str());
    if (const auto* owned = leases.find(invocationId); owned && owned->outboundPolicy) {
      KJ_REQUIRE(!trial && !loadCheck && durable == nullptr,
          "outbound policy values belong to a stateless fetch invocation");
      const auto& call = *owned->outboundPolicy;
      KJ_REQUIRE(call.attachment != nullptr && call.attachment->config.worker == version.workerId,
          "outbound policy descriptor names a different Worker");
      auto policy = descriptor.initOutboundPolicy();
      policy.setParamsJson(call.attachment->config.params.c_str());
      auto caller = policy.initSource();
      caller.setTenant(call.source.tenant.c_str());
      caller.setWorker(call.source.worker.c_str());
      caller.setVersion(call.source.version.c_str());
    }
    auto flags = descriptor.initCompatibilityFlags(version.compatibilityFlags.size());
    for (size_t i = 0; i < version.compatibilityFlags.size(); ++i) flags.set(i, version.compatibilityFlags[i].c_str());
    auto variables = descriptor.initVariables(version.variables.size());
    for (size_t i = 0; i < version.variables.size(); ++i) {
      variables[i].setName(version.variables[i].name.c_str()); variables[i].setType(version.variables[i].type.c_str());
      variables[i].setValue(version.variables[i].value.c_str());
    }
    // The shared dictionary holds every value a descriptor carries before the descriptor is returned (and so before
    // it can reach a runtime), for as long as the process it goes to may hold them (node/secret-dictionary.h).
    auto holdSecrets = [&](const std::string& plan) {
      if (version.secrets.empty()) return;
      syncSecretDictionary();
      auto revision = coworkerd::plainPlanFingerprint(plan);
      if (revision.empty()) revision = version.definitionHash;
      // Its values changed after the call was admitted and the region cannot take them: nothing is sent.
      if (!secretDictionary.sent(coworkerd::tenantOf(version.workerId),
              source ? source->secretValues() : secretValues(version), process.processId,
              process.generation, std::string(revision), true, monotonicTimeMs(), expiresAtMonotonicMs))
        throw ProcessUnavailable{false, "this node's secret dictionary cannot take this call's secret values now", true};
    };
    descriptor.setInvocationId(invocationId.c_str());
    descriptor.setTreeId(treeId.c_str());
    auto lease = descriptor.initLease();
    lease.setRemainingSubrequests(subrequestLimit);
    lease.setSubrequestLimit(subrequestLimit);
    lease.setExpiresAtMonotonicMs(expiresAtMonotonicMs);
    descriptor.setOrderSequence(orderSequence);
    descriptor.setDepth(depth);
    descriptor.setRequiresChildSequence(leaseConfig.naive());
    descriptor.setColdLoaded(coldLoaded);
    // The threaded loader uses these limits when identifying and creating the isolate.
    // A zero limit selects the process default.
    // An activating deployment supplies its prospective limits without changing live Worker state.
    auto limits = trialLimits ? *trialLimits :
        (source ? source->bound().limits : namedLimits(version.workerId));
    if (process.threadedDurableRole()) {
      limits.cpuMs = std::min(limits.cpuMs, coworkerd::ProcessPoolConfig::DURABLE_CPU_CEILING_MS);
    }
    else if (limits.cpuMs > 300000) limits.cpuMs = 300000;
    descriptor.setCpuLimitMs(limits.cpuMs);
    descriptor.setMemoryLimitMiB(limits.memoryMiB);
    if (trial) {
      // The threaded loader verifies the trial's declared Durable Object classes against the module exports.
      descriptor.setTrial(true);
      descriptor.setLoadCheck(loadCheck);
      if (!sourceInvocationId.empty()) descriptor.setSourceInvocationId(sourceInvocationId.c_str());
      if (!version.declaredClasses.empty()) {
        auto classes = descriptor.initDurableObjectClasses(version.declaredClasses.size());
        for (size_t i = 0; i < version.declaredClasses.size(); ++i) classes.set(i, version.declaredClasses[i].c_str());
      }
      const coworkerd::VersionPins emptyPins;
      const auto plain = source ? source->plainDispatch(limits.cpuMs, limits.memoryMiB) :
          coworkerd::preparePlainDispatch(desiredState.state(), version, emptyPins, limits.cpuMs, limits.memoryMiB, &plainPlanCache);
      auto encoded = encodeJson(descriptor.asReader());
      encoded.pop_back();
      if (!dispatchReceipt.empty()) encoded += ",\"dispatchReceipt\":\"" + dispatchReceipt + '"';
      encoded += '}';
      holdSecrets(plain.plan);
      return kj::str(plain.descriptor(std::move(encoded)).c_str());
    }
    if (durable) {
      auto target = descriptor.initDurableObject();
      target.setNamespaceId(durable->namespaceId.c_str());
      target.setObjectId(durable->objectId.c_str());
      if (const auto& name = durable->actorName) target.setActorName(kj::StringPtr(name->c_str(), name->size()));
      const auto& className = durable->platformClass ? durable->platformClass->name : durable->className;
      target.setDatabase(durable->database.c_str());
      holdSecrets(root != nullptr ? root->plan : std::string());
      if (root != nullptr) {
        auto encoded = root->descriptor(encodeJson(descriptor.asReader()));
        if (process.threadedDurableRole()) {
          KJ_REQUIRE(!root->fingerprint.empty(), "missing pinned durable definition");
          const auto storage = coworkerd::makeRootStorageRef(durable->namespaceId, durable->objectId, durable->dataEpoch);
          KJ_REQUIRE(std::isfinite(expiresAtMonotonicMs) && expiresAtMonotonicMs > 0 &&
              expiresAtMonotonicMs < double(INT64_MAX) / 1000000, "invalid durable dispatch deadline");
          std::ostringstream route;
          route << ",\"durableTestRoute\":{\"namespaceId\":\"" << jsonEscape(durable->namespaceId)
                << "\",\"objectId\":\"" << jsonEscape(durable->objectId) << "\",\"className\":\""
                << jsonEscape(className) << "\",\"definition\":\"" << jsonEscape(root->fingerprint)
                << "\",\"invocationId\":\"" << jsonEscape(invocationId) << "\",\"generation\":\"" << process.generation
                << "\",";
          storage.writeHomeFields(route, durable->shardEpoch);
          route << ",\"queuedBytes\":\"" << encoded.size() + (durable->socket ? durable->socket->metadata.bytes : 0)
                << "\",\"expiresMonotonicNs\":\""
                << uint64_t(expiresAtMonotonicMs * 1000000) << "\"}}";
          encoded.pop_back();
          if (durableLog && durable->isDatabase() && durable->platformClass) {
            encoded += ",\"sqlWalFrameLimitBytes\":\"" +
                std::to_string(durableLog->sqlWalFrameLimitBytes(storage)) + "\"";
          }
          if (durable->sqlDeadline && durable->platformClass) {
            encoded += ",\"sqlDeadlineMonotonicNs\":\"" +
                std::to_string(uint64_t(*durable->sqlDeadline * 1000000)) + "\"";
          }
          if (durable->alarmAtUnixMs) {
            // The pinned kernel accepts 0..6. The owner keeps the full count for backoff and diagnostics.
            const auto retryCount = durable->clearAlarm ? 0u : std::min(durable->alarmRetryCount, 6u);
            encoded += ",\"durableAlarm\":{\"scheduledTime\":\"" + std::to_string(durable->alarmAtUnixMs) +
                "\",\"retryCount\":\"" + std::to_string(retryCount) +
                "\",\"clear\":" + (durable->clearAlarm ? "true" : "false") + "}";
          }
          if (!webSocketRegistry.managedObject(durable->namespaceId, durable->objectId).empty())
            encoded += ",\"hasNodeSockets\":true";
          if (const auto& socket = durable->socket) {
            encoded += ",\"durableSocket\":{\"id\":\"" + jsonEscape(socket->id) +
                "\",\"frame\":\"" + std::to_string(socket->frame) +
                "\",\"facet\":\"" + std::to_string(socket->facet) +
                "\",\"kind\":\"" + socket->metadata.kindName() + "\",\"bytes\":\"" + std::to_string(socket->metadata.bytes) + "\"";
            if (socket->autoResponseTime) {
              encoded += ",\"autoResponseUnixMs\":\"" + std::to_string(*socket->autoResponseTime) + "\"";
            }
            if (socket->metadata.kind == coworkerd::ManagedWebSocketFrame::Kind::CLOSE) {
              encoded += ",\"code\":\"" + std::to_string(socket->metadata.closeCode) +
                  "\",\"wasClean\":" + (socket->metadata.wasClean ? "true" : "false");
            }
            encoded += '}';
          }
          encoded += route.str();
        }
        return kj::str(encoded.c_str());
      }
      return kj::str(encodeJson(descriptor.asReader()).c_str());
    }
    auto bindingPins = pins;
    if (!source && perCallForTest()) {
      const auto* worker = desiredState.state().worker(version.workerId);
      if (worker && worker->valid) bindingPins = worker->closure;
    }
    const coworkerd::VersionPins emptyPins;
    const auto plain = source ? source->plainDispatch(limits.cpuMs, limits.memoryMiB) :
        coworkerd::preparePlainDispatch(desiredState.state(), version, bindingPins ? *bindingPins : emptyPins,
            limits.cpuMs, limits.memoryMiB, &plainPlanCache);
    auto encoded = encodeJson(descriptor.asReader());
    encoded.pop_back();
    if (!dispatchReceipt.empty()) encoded += ",\"dispatchReceipt\":\"" + dispatchReceipt + '"';
    encoded += '}';
    holdSecrets(plain.plan);
    return kj::str(plain.descriptor(std::move(encoded)).c_str());
  }

  void debitBinding(coworkerd::InvocationBudget& budget, bool database,
      const std::string& treeId, const std::string& invocationId) {
    const auto debit = budget.debit(database, !leaseConfig.naive());
    if (debit == coworkerd::BudgetDebit::d1Exhausted) {
      lastRejection = "D1 query budget exhausted before execution (limit " + std::to_string(budget.d1Limit) + ")";
      KJ_FAIL_REQUIRE(lastRejection.c_str());
    }
    if (debit == coworkerd::BudgetDebit::subrequestsExhausted) {
      ++budgetRejections;
      lastRejection = "subrequest budget exhausted before execution for parent=" + invocationId + " tree=" + treeId;
      std::cerr << "[server] reject " << cleanReason(lastRejection) << std::endl;
      KJ_FAIL_REQUIRE(lastRejection.c_str());
    }
  }

  void releaseExecutionBudget(const std::string& invocation, InvocationLeaseGeneration generation, double now) {
    if (leases.releaseBudget(invocation, generation, now)) ++expiredLeases;
  }

  void expireLeases(double nowMonotonicMs) {
    // Foreign native callbacks publish bounded values. Both entrances use the
    // same CONTROL budget release, including while no requests are arriving.
    while (auto returned = executionBudgetReturns.take()) {
      releaseExecutionBudget(returned->invocation,
          InvocationLeaseGeneration(returned->id.leaseGeneration), nowMonotonicMs);
    }
    expiredLeases += leases.expire(nowMonotonicMs);
  }

  coworkerd::DesiredState& desiredState;
  mutable coworkerd::IngressRoutingPublication::Reader ingressRouting;
  coworkerd::ProcessPool& runtime;
  coworkerd::NodeCpuUse nodeCpu;
  const std::optional<bool> placementCpuFullForTest =
      placementReadingForTest("COWORKERD_NODE_CPU_PERMILLE_FOR_TEST", coworkerd::NODE_CPU_FULL_PERMILLE);
  coworkerd::MemoryWatermark& memory;
  std::deque<std::shared_ptr<ExecutionRecord>> executions;
  struct PendingDispatchDecision {
    InvocationLeaseGeneration generation;
    std::weak_ptr<AdmissionSlot> slot;
    bool nodeCompatibility = false;
  };
  std::map<std::string, PendingDispatchDecision> pendingDispatchDecisions;
  struct DispatchGenerationFixture {
    std::string id;
    std::shared_ptr<AdmissionSlot> oldSlot;
  } dispatchGenerationFixture;
  struct PreparationBytes { uint64_t bytes, used; };
  std::map<std::string, PreparationBytes> preparationBytes;
  mutable coworkerd::PlainPlanCache plainPlanCache;
  uint64_t preparationByteSequence = 0, preparationByteComputations = 0;
  std::map<std::string, std::shared_ptr<kj::ForkedPromise<std::string>>> preparationByteFlights;
  struct PreparationErrors final: kj::TaskSet::ErrorHandler { void taskFailed(kj::Exception&&) override {} } preparationErrors;
  kj::TaskSet preparationByteTasks{preparationErrors};
  std::shared_ptr<int> executionLifetime = std::make_shared<int>(0);
  std::deque<std::shared_ptr<DebitRecord>> debits;
  coworkerd::InvocationLeases leases;
  std::optional<WorkerLoads> workerLoads;
  coworkerd::catalog::GatewayIngress* tenantCatalog = nullptr;
  struct SocketReportSource {
    const coworkerd::WebSocketPolicyReports* source;
    InvocationLeaseGeneration generation;
    uint64_t logThrough = 0;
  };
  std::map<std::string, SocketReportSource> socketReports;
  coworkerd::ExecutionBudgetReturns executionBudgetReturns{runtime.invocationMemoryBudget()};
  std::map<std::string, uint64_t> nextArrivalOrder;
  LeaseConfig leaseConfig;
  ServerConfig serverConfig;
  WebSocketRegistry webSocketRegistry{serverConfig.webSocketAdmissionLimit,
      serverConfig.webSocketsPerNode == 0 || serverConfig.webSocketDescriptorLimit < serverConfig.webSocketsPerNode,
      serverConfig.durableSocketFrameBytesPerNode, runtime.invocationMemoryBudget()};
  capnp::CapabilityServerSet<rpc::EventDispatcher> localDispatchers;
  DurableSocketDispatch durableSocketDispatch;
  // What the forked log writers hide on this node, and which calls with secrets it starts
  // (node/secret-dictionary.h). Mutable: encodeDescriptor() records what each descriptor carries.
  mutable coworkerd::SecretDictionary secretDictionary{[this] {
    coworkerd::SecretDictionary::Limits limits;
    limits.idleEvictMs = serverConfig.processPool.idleEvictMs;
    return limits;
  }(), {coworkerd::appendPlatformLogRedactions, coworkerd::replacePlatformLogRedactions,
      [this](const std::string& processId, uint64_t generation, const std::string& reason) {
        // The ordinary rotation of that slot: a new generation takes its calls, the old one drains and exits.
        auto failed = kj::runCatchingExceptions([&] { runtime.requestAutomaticRotation(processId, reason); });
        std::cout << "[secret-dictionary] {\"event\":\"rotation-requested\",\"processId\":\"" << jsonEscape(processId)
                  << "\",\"generation\":" << generation << ",\"queued\":" << (failed == kj::none ? "true" : "false")
                  << ",\"reason\":\"" << jsonEscape(reason) << "\",\"observedAtUnixMs\":" << wallTimeMsForTest() << "}" << std::endl;
      }}};
  mutable std::pair<uint64_t, uint64_t> secretDictionaryView{UINT64_MAX, UINT64_MAX};
  double secretDictionaryCollectedMs = 0;
  coworkerd::Membership& membership;
  capnp::HttpOverCapnpFactory& factory;
  const kj::HttpHeaderTable& headers;
  // JS RPC: sessions opened, method calls that crossed this node, the capabilities it proxied, failures by code.
  uint64_t rpcSessions = 0, rpcCalls = 0, rpcDurableSessions = 0, rpcDurableCalls = 0, rpcProxied = 0, rpcHeld = 0;
  std::map<std::string, uint64_t> rpcFailures;
  kj::Timer& timer;
  // The load check: when a version last loaded on a process (process:generation:hash#entrypoint).
  std::map<std::string, double> loadConfirmed;
  std::map<std::string, std::shared_ptr<PendingThreadedLoad>> threadedLoads;
  std::map<std::string, uint> threadedColdRoutes;
  std::pair<uint64_t, uint64_t> threadedHintRevision{0, 0};
  std::map<std::string, std::string> threadedHintLoads;
  // Durable Objects: each object's requests in flight here and how many calls led to them (objectHops), by its key.
  std::map<std::string, ObjectActivity> objects;
  std::set<std::string> rootNamespaces;
  std::set<std::string> rootCleanupPending;
  std::unordered_map<std::string, std::string> rootNamespaceTenants;
  uint64_t rootNamespaceEpoch = 0, rootMaintenanceCatalog = 0, rootMaintenanceTenants = 0;
  bool rootMaintenanceDiscoveryReady = false, rootMaintenanceListDirty = true;
  std::shared_ptr<const std::vector<std::string>> rootMaintenanceList;
  double lastObjectPrune = 0;
  uint64_t nextLoadCheckSequence = 1, loadChecks = 0, loadCheckColdLoads = 0, loadFailureReroutes = 0, lateBackendFailures = 0;
  uint64_t directHttpRequests = 0, bridgedHttpRequests = 0;
  std::map<std::string, uint64_t> loadFailures, loadFailureDetails;
  coworkerd::AdmissionCredits admissionCredits;
  uint64_t nextPlacementSequence = 1;
  uint64_t nextTreeSequence = 1;
  uint64_t nextTrialSequence = 1;
  uint64_t trialLoads = 0, trialProbes = 0, trialColdLoads = 0;
  std::map<std::string, uint64_t> trialFailures;
  std::deque<std::string> recentTrials;
  uint32_t proxyingIngress = 0;
  std::map<std::string, uint64_t> coldStarts;
  std::map<std::string, std::map<std::string, uint64_t>> decisionsByKind;
  coworkerd::RequestCounters counters;
  void observeCounter(const std::string& category, const std::string& target, const std::string& code) {
    counters.observe(category, target, code, monotonicTimeMs());
  }
  std::string countersJson() const { return counters.json(monotonicTimeMs()); }
  std::map<std::string, double> lastExecution;
  std::map<std::string, uint64_t> placementDecisions, placementReroutes, placementRejections, placementRejectionReasons;
  std::deque<double> decisionTimes;
  std::mt19937_64 random{std::random_device{}()};
  uint64_t droppedExecutions = 0;
  uint64_t nextChildSequencesSize = 0;
  uint64_t expiredLeases = 0;
  uint64_t expiredLeaseRejections = 0;
  uint64_t renewedLeases = 0;
  // The current log event of each invocation or object (nextLogEvent, chargeLogLine), and the object of each request to
  // an object, with when its lines last came.
  std::map<std::string, LogBudget> logEvents;
  std::map<std::string, std::pair<std::string, double>> logObjects;
  double lastLogPrune = 0;
  uint64_t logEventsOverBudget = 0;
  uint64_t leaseReaperRuns = 0;
  uint64_t sourceFetches = 0;
  bool abandonedPreparationForTest = false, abandonedTrackedPreparationForTest = false,
      abandonedReleasedPreparationForTest = false;
  uint64_t nextSequence = 1;
  uint64_t nextDebitSequence = 1;
  uint64_t budgetRejections = 0;
  uint64_t orderRejections = 0;
  uint64_t forwardedInvocations = 0;
  uint64_t peerUnavailableRejections = 0;
  uint64_t versionUnavailableRejections = 0;
  uint64_t secretUnavailableRejections = 0;
  uint64_t secretDictionaryRefusals = 0;  // of them, refused by the secret dictionary's limits
  mutable std::map<coworkerd::DeploymentState::Selection::Kind, uint64_t> routeRejections;
  // The synthetic definition of each tenant's databases (databaseVersion), made once.
  mutable std::map<std::string, std::shared_ptr<const VersionDefinition>> databaseVersions;
  coworkerd::AssetStats assetStats;
  std::string routeRejectionsJson() const {
    using Kind = coworkerd::DeploymentState::Selection::Kind;
    auto count = [&](Kind kind) { auto found = routeRejections.find(kind); return found == routeRejections.end() ? 0 : found->second; };
    return "{\"ROUTE_NOT_FOUND\":" + std::to_string(count(Kind::NOT_FOUND)) + ",\"ROUTE_INVALID\":" +
        std::to_string(count(Kind::ROUTE_INVALID)) + ",\"WORKER_INVALID\":" + std::to_string(count(Kind::WORKER_INVALID)) + '}';
  }
  uint64_t versionUnknownRejections = 0;
  uint64_t versionInconsistentRejections = 0;
  uint64_t versionCodeRejections = 0;
  uint64_t versionPinMismatchRejections = 0;
  uint64_t placementHopRejections = 0;
  uint64_t receivedPeerInvocations = 0;
  uint64_t peerLoopGrants = 0;
  uint64_t peerLegacyFallbacks = 0;
  uint64_t remoteInvocationBytes = 0;
  size_t remoteInvocationPinCount = 0;
  std::map<std::string, uint64_t> peerOrigins;
  std::string lastRejection;
  // The Server's exit.
  static constexpr const char* DRAIN_CUT = "coworkerd server drain deadline: request cut";
  DrainRecord drain;
  coworkerd::RestartArm restartArm;
  std::function<void(std::string)> drainRequested;
  std::function<void()> summaryChangeCallback;
  uint32_t ingressRequests = 0;
  kj::Own<kj::PromiseFulfiller<void>> cutoffFulfiller;
  kj::ForkedPromise<void> cutoff = [this] {
    auto paf = kj::newPromiseAndFulfiller<void>();
    cutoffFulfiller = kj::mv(paf.fulfiller);
    return paf.promise.fork();
  }();
  std::vector<kj::Own<kj::PromiseFulfiller<std::string>>> drainWaiters;
  std::string serverBinaryPath, serverBinarySha256;
  uint64_t serverStartedAtUnixMs = wallTimeMsForTest();
  // The effective configuration (secrets shown as set or not) and the refused management requests.
  std::string configuration = "null", launch = "null";
  // The tenants' records and usage (set by run()).
  coworkerd::TenantView* tenants = nullptr;
  coworkerd::catalog::UsageDriver* usage = nullptr;
  std::map<std::string, uint64_t> managementUnauthorized;
};

void AdmissionSlot::beginObjectActivity(std::string key, uint16_t hops) {
  KJ_ASSERT(!objectActivity);
  server->objectBegin(key, hops);
  objectActivity.emplace(ObjectActivity{std::move(key), hops});
}

void AdmissionSlot::finish() {
  coworkerd::finishAdmissionSlot(*this);
}

class LeaseRejectionHttpService final: public kj::HttpService {
public:
  LeaseRejectionHttpService(
      const kj::HttpHeaderTable& headerTable,
      uint status,
      std::string statusText,
      std::string body)
      : headerTable(headerTable),
        status(status),
        statusText(std::move(statusText)),
        body(std::move(body)) {}

  kj::Promise<void> request(
      kj::HttpMethod,
      kj::StringPtr,
      const kj::HttpHeaders&,
      kj::AsyncInputStream&,
      Response& response) override {
    return respond(response);
  }

  kj::Promise<void> respond(Response& response) {
    kj::HttpHeaders headers(headerTable);
    headers.setPtr(kj::HttpHeaderId::CONTENT_TYPE, "application/json");
    auto output = response.send(status, statusText.c_str(), headers, body.size());
    co_await output->write(kj::arrayPtr(
        reinterpret_cast<const kj::byte*>(body.data()), body.size()));
  }

private:
  const kj::HttpHeaderTable& headerTable;
  uint status;
  std::string statusText;
  std::string body;
};

class LeaseRejectionEventDispatcher final: public rpc::EventDispatcher::Server {
public:
  LeaseRejectionEventDispatcher(
      capnp::HttpOverCapnpFactory& factory,
      const kj::HttpHeaderTable& headerTable,
      uint status,
      std::string statusText,
      std::string body,
      std::string code)
      : factory(factory),
        headerTable(headerTable),
        status(status),
        statusText(std::move(statusText)),
        body(std::move(body)),
        code(std::move(code)) {}

  kj::Promise<void> getHttpService(GetHttpServiceContext context) override {
    auto service = kj::heap<LeaseRejectionHttpService>(
        headerTable, status, statusText, body);
    context.initResults(capnp::MessageSize{4, 1})
        .setHttp(factory.kjToCapnp(kj::mv(service)));
    return kj::READY_NOW;
  }

  // The same refusal for a method call: our code is the start of the RPC error's message, and the body follows it,
  // so a tenant's `catch` sees the code it would read from a `fetch` through the Binding (docs/guide/errors.md).
  kj::Promise<void> jsRpcSession(JsRpcSessionContext) override {
    // `jsg.` is what workerd passes on to the caller rather than hiding behind "internal error"
    // (src/workerd/jsg/exception.c++, tunneledErrorType): our code is then the start of the message the tenant
    // catches; the exception detail makes it the error's `code` in workerd's JS conversion.
    // The description is built here and set as it is: KJ's macros label every argument that is not a string literal
    // with the expression it came from (`code.c_str() = ...`), and the label would stand between the `jsg.` prefix
    // and the code -- workerd passes a message on only when the description starts with `jsg.` (the same
    // applies to the Durable Object log's refusals).
    const auto message = "jsg.Error: " + code + ": " + body;
    kj::throwFatalException(tagRpcError(kj::Exception(kj::Exception::Type::FAILED,
        __FILE__, __LINE__, kj::heapString(message.c_str())), code.c_str()));
  }

private:
  capnp::HttpOverCapnpFactory& factory;
  const kj::HttpHeaderTable& headerTable;
  uint status;
  std::string statusText;
  std::string body;
  std::string code;
};

bool isQueuedSqlReset(std::string_view code, std::string_view reason) {
  return code == "DO_UNAVAILABLE" && reason.find("durable object reset is") != std::string_view::npos;
}

struct ExecutionFailureResponse {
  uint status;
  std::string code, reason;
};
ExecutionFailureResponse executionFailureResponse(std::string code, const std::string& platform,
    const std::string& detail, bool sql, bool outbound) {
  const bool reset = sql && isQueuedSqlReset(platform, detail);
  if (platform == "NOT_SUPPORTED" || platform == "PROCESS_MEMORY_PRESSURE" ||
      platform == "DO_CODE_UPDATED" || reset || (outbound && platform == "OUTBOUND_UNAVAILABLE") ||
      (sql && platform == "SQL_LIMIT_EXCEEDED")) code = platform;
  if (code.empty()) code = "RESULT_UNCERTAIN";
  auto reason = code == "DO_CODE_UPDATED" ? "Durable Object reset because its code was updated" :
      code == "SQL_LIMIT_EXCEEDED" ? coworkerd::SQL_DEADLINE_REASON :
      reset ? coworkerd::SQL_RESET_REASON : detail;
  return {code == "NOT_SUPPORTED" ? 501u : 503u, std::move(code), std::move(reason)};
}

std::string rejectionJson(
    const std::string& code, const std::string& reason, double expiresAtMonotonicMs) {
  std::ostringstream body;
  coworkerd::exactDeadlinePrecision(body)
       << "{\"error\":\""
       << (code == "CPU_LIMIT_EXCEEDED" ? "CPU limit exceeded during execution" :
           code == "MEMORY_LIMIT_EXCEEDED" ? "Memory limit exceeded during execution" :
           code == "SQL_LIMIT_EXCEEDED" ? coworkerd::SQL_DEADLINE_REASON :
           code == "DO_UNAVAILABLE" && reason == coworkerd::SQL_RESET_REASON ? "DO_UNAVAILABLE: database reset" :
           code == "NOT_SUPPORTED" ? "operation is not supported" :
           (code == "RESULT_UNCERTAIN" || code == "PROCESS_MEMORY_PRESSURE" ||
            code == "DO_CODE_UPDATED") ? "execution result uncertain" :
           "execution rejected before start") << "\","
       << "\"reason\":\"" << jsonEscape(cleanReason(reason)) << "\",\"code\":\""
       << jsonEscape(code) << "\",\"observedAtUnixMs\":"
       << wallTimeMsForTest() << ",\"expiresAtMonotonicMs\":"
       << expiresAtMonotonicMs << "}";
  return body.str();
}

rpc::EventDispatcher::Client makeRejectionDispatcher(
    capnp::HttpOverCapnpFactory& factory,
    const kj::HttpHeaderTable& headerTable,
    uint status,
    std::string statusText,
    std::string code,
    std::string reason,
    double expiresAtMonotonicMs = 0) {
  return rpc::EventDispatcher::Client(kj::heap<LeaseRejectionEventDispatcher>(
      factory, headerTable, status, std::move(statusText),
      rejectionJson(code, reason, expiresAtMonotonicMs), code));
}

rpc::EventDispatcher::Client makeD1BudgetRejection(
    capnp::HttpOverCapnpFactory& factory, const kj::HttpHeaderTable& headerTable, const char* code,
    const std::string& reason) {
  // D1 clients read the error field. Preserve code and reason for the HTTP response.
  const auto detail = jsonEscape(cleanReason(reason));
  const auto body = "{\"success\":false,\"code\":\"" + std::string(code) + "\",\"reason\":\"" + detail +
      "\",\"error\":\"" + code + ": " + detail + "\"}";
  return rpc::EventDispatcher::Client(kj::heap<LeaseRejectionEventDispatcher>(
      factory, headerTable, 429, "Too Many Requests", body, code));
}

const char* statusText(uint status) {
  switch (status) {
    case 200: return "OK";
    case 400: return "Bad Request";
    case 401: return "Unauthorized";
    case 403: return "Forbidden";
    case 404: return "Not Found";
    case 405: return "Method Not Allowed";
    case 409: return "Conflict";
    case 410: return "Gone";
    case 413: return "Payload Too Large";
    case 429: return "Too Many Requests";
    case 500: return "Internal Server Error";
    case 508: return "Loop Detected";
    default: return "Service Unavailable";
  }
}

std::string refusalBody(const InvocationRejection& refusal, double deadline, bool d1Error) {
  return coworkerd::invocationRefusalBody(refusal, deadline, cleanReason(refusal.reason), d1Error);
}

rpc::EventDispatcher::Client rejectedDispatcher(capnp::HttpOverCapnpFactory& factory,
    const kj::HttpHeaderTable& headers, const InvocationRejection& refusal, double deadline, bool d1Error = false) {
  return rpc::EventDispatcher::Client(kj::heap<LeaseRejectionEventDispatcher>(
      factory, headers, refusal.status, statusText(refusal.status), refusalBody(refusal, deadline, d1Error), refusal.code));
}

void writeRejection(rpc::InvocationRejection::Builder refusal, const InvocationRejection& value) {
  refusal.setCode(value.code.c_str()); refusal.setReason(cleanReason(value.reason).c_str());
  refusal.setInFlight(value.inFlight);
  refusal.setLimit(value.limit); refusal.setAvoidMs(value.avoidMs); refusal.setStatus(value.status);
  refusal.setNotExecuted(value.notExecuted); refusal.setRetryable(value.retryable);
  if (!value.category.empty()) refusal.setCategory(value.category.c_str());
}

void writeRefusal(rpc::InvocationOpenResult::Builder result, const InvocationRejection& value) {
  writeRejection(result.initRejected(), value);
}

InvocationRejection readRefusal(rpc::InvocationRejection::Reader value) {
  return {value.getStatus(), value.getCode().cStr(), value.getReason().cStr(),
      value.getInFlight(), value.getLimit(), value.getAvoidMs(), value.getCategory().cStr(), value.getNotExecuted(),
      value.getRetryable()};
}

// Settle the old native response endpoints with an internal close after the
// public socket has left the bridge. Neither side still owns application frames.
kj::Promise<void> retireWebSocketLeg(kj::Timer& timer, kj::Own<kj::WebSocket> socket,
    std::string handoffProof = {}) {
  try {
    co_await timer.timeoutAfter(2 * kj::SECONDS, kj::joinPromisesFailFast(kj::arr(
        socket->close(1000, handoffProof.c_str()), socket->receive().ignoreResult())));
  } catch (const kj::Exception&) {}
  socket = nullptr;
}

// One relay of an inbound WebSocket connection (WebSocketRegistry): `outer` toward the client -- the client itself at the
// ingress, the ingress node at the node that executes it -- and `inner` toward the Worker -- the executing node, or
// workerd. Text and binary messages and close frames pass on as they come, each direction in order (fragments, pings and
// pongs are KJ's own); a message is at most MAX_MESSAGE_BYTES, workerd's default. A close frame from one side goes to
// the other, which has CLOSE_GRACE_MS to answer with its own; without an answer the relay answers the first side itself
// and ends. A side that ends without a close frame ends the other abruptly, so its peer sees an abnormal closure (1006):
// the client vanished, or the node the connection runs on can no longer be reached. On the executing node a Worker side
// that fails -- a limit ended the request, its process exited -- closes the ingress side with 1011 and the code an HTTP
// answer would carry (CPU_LIMIT_EXCEEDED, MEMORY_LIMIT_EXCEEDED, RESULT_UNCERTAIN). goAway() closes both sides with 1001.
// One [websocket] line per role when the relay starts and one when it ends.
class PeerSocketHandoffTransport final: public rpc::PeerSocketHandoffTransport::Server {
public:
  PeerSocketHandoffTransport(WebSocketRegistry& registry, kj::Timer& timer, std::string socket,
      uint64_t nodeEpoch, uint64_t generation)
      : registry(registry), timer(timer), socket(std::move(socket)), nodeEpoch(nodeEpoch), generation(generation) {}

  kj::Promise<void> releaseHttp(ReleaseHttpContext context) override;

private:
  WebSocketRegistry& registry;
  kj::Timer& timer;
  const std::string socket;
  const uint64_t nodeEpoch, generation;
};

class WebSocketRelay final: public WebSocketRegistry::Relay {
public:
  using ManagedSocket = coworkerd::ParkedWebSocket;
  struct ParkedTree {
    // One shared snapshot per park, including when only the root has sockets.
    std::optional<std::string> rootName;
    capnp::MallocMessageBuilder message;
    std::map<uint32_t, rpc::ThreadedSocketFacet::Reader> byId;
  };
  static constexpr size_t MAX_MESSAGE_BYTES = coworkerd::WebSocketReadSlot::MAX_MESSAGE_BYTES;
  static constexpr uint32_t CLOSE_GRACE_MS = 2000;
  // The close capnp's HTTP-over-capnp sends on a WebSocket whose request failed with OVERLOADED: workerd ends a request
  // that way when a limit ended it.
  static constexpr const char* OVERLOAD_REASON = "Service overloaded; retry later.";
  struct Identity {
    std::string nodeId, workerId, versionId, treeId, invocationId;
    // The other node of the connection: the executing one at the ingress (empty while it is this one), the ingress one
    // at the executing node.
    std::string peerNodeId;
    bool forwarded = false;
    std::string protocol;
    double handshakeMs = 0;
    std::optional<double> ingressHandshakeMs;
  };
  struct ManagedInput {
    void abort() {
      if (!peerHttpReleased) reader.abortOriginal();
    }
    struct LocalHandoff {
      kj::Own<kj::PromiseFulfiller<void>> retiredFulfiller, closedFulfiller;
      kj::Own<kj::PromiseFulfiller<void>> bindingCanRetire;
      kj::ForkedPromise<void> retired = fulfilledBy(retiredFulfiller);
      kj::ForkedPromise<void> closed = fulfilledBy(closedFulfiller);
      bool forwarded = false;
    };
    bool peerHttpReleased = false;
    coworkerd::ManagedWebSocketReader reader;
    kj::Maybe<rpc::ManagedSocketOutput::Client> binding;
    kj::Canceler bindingPump;
    // Only held during the irreversible RPC. Sends arriving while the owner
    // changes must wait for the decision before selecting a writer.
    struct Switch {
      explicit Switch(kj::PromiseFulfillerPair<void> gate)
          : resume(kj::mv(gate.fulfiller)), ready(gate.promise.fork()) {}
      kj::Own<kj::PromiseFulfiller<void>> resume;
      kj::ForkedPromise<void> ready;
      ~Switch() noexcept(false) { resume->fulfill(); }
    };
    std::optional<Switch> switching;
    // CONTROL-only. Invalidate before canceling any pending read in the destructor.
    WebSocketRelay* relay = nullptr;
    std::unique_ptr<LocalHandoff> local;
    std::optional<kj::PromiseFulfillerPair<void>> peerHttp;
    std::string handoffOffer;
    // Destroying this end aborts both directions. Keep it through native response settlement.
    kj::Own<kj::WebSocket> attachmentPipe;
  };
  using DetachableWebSocket = coworkerd::DetachableWebSocket;
  using HandoffRead = coworkerd::WebSocketReadSlot;
  struct OriginalLegs {
    kj::Own<kj::WebSocket> client, worker;
    std::unique_ptr<HandoffRead> pendingClientRead, pendingWorkerRead;
  };
  struct Hooks {
    // optional: a pass-through relay has no execution or lifecycle reports.
    std::function<void(coworkerd::WebSocketFrameObservation)> message; // each message toward the Worker
    std::function<std::string()> limitCode;  // the code a limit ended the request with, "" when none did
    std::function<void(bool)> ended;         // true when the client transport was lost without a close frame
    bool propagateAbruptClose = false;
    bool clientReceiveBudgeted = false;
  };
  WebSocketRelay(WebSocketRegistry& registry, kj::Timer& timer, WebSocketRegistry::Role role, Identity identity,
      kj::Own<kj::WebSocket> outerSocket, kj::Own<kj::WebSocket> innerSocket, Hooks hooks, bool tracked = true)
      : registry(registry), timer(timer), identity(std::move(identity)), hooks(std::move(hooks)),
        outer(std::move(outerSocket)), inner(std::move(innerSocket)), innerWriter(std::in_place), tracked(tracked) {
    this->role = role;
    alsoIngress = this->identity.ingressHandshakeMs.has_value();
    this->tenant = coworkerd::tenantOf(this->identity.workerId);
  }
  ~WebSocketRelay() noexcept(false) {
    notifyHandoffProgress();
    if (managedInput) {
      // The HTTP request can retain ManagedInput past the socket lifetime.
      managedInput->relay = nullptr;
      managedInput->reader.stop();
    }
    managedCommands.cancel("the node closed the socket");
    if (managedInput && !managedInput->handoffOffer.empty()) {
      registry.expireHandoff(managedInput->handoffOffer);
    }
    objectHold = nullptr;
    if (!started) return;
    syncOrdinaryTransport();
    // Ended from outside before its own end: the request it runs in was canceled -- at the executing node, because the
    // ingress side went away (its peer session broke).
    if (!runEnded && cause.empty()) {
      cause = role == WebSocketRegistry::Role::EXECUTION ? "ingress-lost" : "cancelled";
      if (direction.empty()) direction = "client";
    }
    if (registered) {
      registry.closed(*this, ended(),
          alsoIngress ? std::optional(ended(WebSocketRegistry::Role::INGRESS)) : std::nullopt, handedOff);
      if (!handedOff) {
        log("close", role);
        if (alsoIngress) log("close", WebSocketRegistry::Role::INGRESS);
      }
    }
    if (hooks.ended) hooks.ended(!outerClosed && (outerBroken || cause == "ingress-lost"));
    if (managedInput && managedInput->local && managedInput->reader.committed()) {
      managedInput->local->closedFulfiller->fulfill();
    }
  }
  void setPlace(std::string processId, uint64_t generation) { this->processId = std::move(processId); this->generation = generation; }
  void holdObject(coworkerd::DurableLogPort& log, coworkerd::DurableLog::ObjectIdentity object,
      std::string processId, uint64_t generation, std::string definition) {
    socketDefinition = std::move(definition);
    durableObject = std::move(object); durableGeneration = generation;
    verifiedTerm = durableObject.shardEpoch;
    objectHold = log.holdConnection(durableObject, std::move(processId), generation);
    durableLog = &log;
  }
  const coworkerd::DurableLog::ObjectIdentity* durableIdentity() const override {
    return durableLog ? &durableObject : nullptr;
  }
  // The pump and kernel keep the original home identity. Only
  // delivery to the local ledger moves to the continued term.
  void continueHome(uint64_t term) override { durableObject.shardEpoch = term; }
  std::string_view managedId() const override {
    return managed ? std::string_view(identity.invocationId) : std::string_view();
  }
  std::optional<DurableSocketEvent> beginDelivery(const coworkerd::ManagedWebSocketDelivery& frame) {
    if (!managed || frame.id != identity.invocationId || !managed->beginDelivery(frame.owner, frame.position))
      return std::nullopt;
    return DurableSocketEvent{durableObject, {identity.invocationId, frame.position, managedFacet,
        managed->autoResponseTime(), frame.metadata}, managedPin};
  }
  // Issued only for this transport. A delayed request cannot select a
  // similarly named socket after the managed relay has been retired.
  kj::Own<coworkerd::ManagedSocketInputPolicy> inputPolicy(bool originalBinding = false) {
    KJ_REQUIRE(managed.has_value() && managedInput != nullptr);
    std::weak_ptr<ManagedInput> input = managedInput;
    return kj::heap<coworkerd::ManagedSocketInputPolicy>(managedOwner,
        [input, originalBinding]() -> ManagedSocket* {
          auto state = input.lock();
          if (!state || !state->relay || (originalBinding && state->reader.committed())) return nullptr;
          return &*state->relay->managed;
        },
        [] { return wallTimeMsForTest(); },
        [input](bool written) {
          if (auto state = input.lock(); state && state->relay) {
            // Publish the count before waking anyone waiting for matching
            // handoff positions. A failed write cannot complete a handoff.
            auto& relay = *state->relay;
            if (written) ++relay.toClient;
            else relay.handoffProgress.fence();
            relay.notifyHandoffProgress();
          }
        });
  }

  using SocketDelivery = coworkerd::BindingPreparationOwner::SocketDelivery;
  kj::Own<SocketDelivery> holdDelivery(const coworkerd::ManagedWebSocketDelivery& frame) {
    if (frame.wake) registry.recordSocketWake();
    if (frame.refusal) {
      syntheticClose = SyntheticClose::DELIVERING;
      nodeClose(frame.refusal->code, frame.refusal->reason, frame.refusal->cause);
    }
    if (frame.metadata.kind == coworkerd::ManagedWebSocketFrame::Kind::TEXT ||
        frame.metadata.kind == coworkerd::ManagedWebSocketFrame::Kind::BINARY) ++toWorker;
    return kj::heap<SocketDelivery>([input = std::weak_ptr<ManagedInput>(managedInput),
        owner = frame.owner, position = frame.position](DurableSocketResult result) {
      auto state = input.lock();
      if (!state || !state->relay) return;
      auto& relay = *state->relay;
      if (!relay.managed->complete(owner, position)) return;
      if (relay.syntheticClose == SyntheticClose::DELIVERING) relay.syntheticClose = SyntheticClose::SETTLED;
      if (!result.delivered) relay.refuseDelivery(result);
      relay.notifyHandoffProgress();
    });
  }
  const char* managedRoute() const override {
    if (managedInput && managedInput->peerHttpReleased) return "peer-transport";
    if (!managedInput || !managedInput->reader.committed()) return "managed";
    return managedInput->local->forwarded ? "forwarded-handoff" : "local-handoff";
  }
  std::string_view peerNode() const override { return identity.peerNodeId; }
  bool managedAuthority(uint64_t nodeEpoch, rpc::ThreadedSocketAuthority::Reader authority,
      bool closeReply = false) const {
    return managed && (!closing || (closeReply && syntheticClose != SyntheticClose::NONE)) &&
        authority.getDataEpoch() == durableObject.dataEpoch && authority.getShardEpoch() == durableObject.dataEpoch &&
        managed->authorized({nodeEpoch, durableObject.dataEpoch},
            {authority.getInvocationId().cStr(), authority.getGeneration()});
  }
  bool matchesDurableDefinition(const DurableTarget& target, std::string_view definition) const override {
    return managed && managed->alive(managedOwner) && socketDefinition == definition &&
        target.dataEpoch == durableObject.dataEpoch && target.shardEpoch == durableObject.shardEpoch;
  }
  std::shared_ptr<ManagedInput> useNodeTransport(
      uint64_t nodeEpoch, DurableSocketDispatch dispatch,
      const VersionPin* pin, uint32_t facet) {
    KJ_REQUIRE(durableLog != nullptr && dispatch);
    managedOwner = {nodeEpoch, durableObject.dataEpoch};
    managed.emplace(managedOwner, ManagedSocket::Home{identity.invocationId, generation});
    dispatchManaged = std::move(dispatch);
    // Keep the original pin without retaining the Worker source for the life of the socket.
    if (pin) managedPin = *pin;
    managedFacet = facet;
    managedDatabase = durableLog->socketFacetDatabase(durableObject, nodeEpoch, processId, generation, facet);
    registry.accountReceive(*outer);
    innerBroken = true;
    innerWriter.reset();
    managedInput = std::make_shared<ManagedInput>();
    managedInput->relay = this;
    managedInput->attachmentPipe = kj::mv(inner);
    return managedInput;
  }
  void setManagedOutput(kj::Own<coworkerd::WebSocketWriter::Output> output) {
    KJ_REQUIRE(managedInput != nullptr && !started);
    outerWriter.setOutput(kj::mv(output));
  }
  void watchHandoffOffer(std::string offer) {
    if (offer.empty()) return;
    managedInput->local = std::make_unique<ManagedInput::LocalHandoff>();
    managedInput->handoffOffer = std::move(offer);
    tasks.add(timer.afterDelay(SOCKET_HANDOFF_OFFER_LIFETIME).then([this]() {
      registry.expireHandoff(managedInput->handoffOffer);
      std::string().swap(managedInput->handoffOffer);
    }));
  }
  void watchPeerHandoffOffer(std::optional<PeerSocketHandoffOffer> offer) {
    if (offer) managedInput->peerHttp.emplace(kj::newPromiseAndFulfiller<void>());
    peerHandoffOffer = std::move(offer);
  }
  bool releasePeerHandoffHttp(uint64_t nodeEpoch, uint64_t generation) {
    if (!managedInput->peerHttp || closing || managedInput->reader.aborted() || nodeEpoch != managedOwner.nodeEpoch ||
        !managed->authorized(managedOwner, {identity.invocationId, generation})) return false;
    if (!managedInput->peerHttpReleased) {
      managedInput->peerHttpReleased = true;
      hooks.limitCode = {};
      managedInput->peerHttp->fulfiller->fulfill();
    }
    return true;
  }
  bool canAcceptLocalHandoff(bool allowParked = false) {
    return managed && !closing && !outerBroken && managedInput->local && !managedInput->reader.committed() &&
        !managedInput->reader.aborted() && !attached.fulfiller->isWaiting() && managed->alive(managedOwner) &&
        (allowParked || !parked());
  }
  // Allocate a notification only while a confirmed handoff awaits a boundary.
  // Both directions keep their normal flow control; no idle-socket timer remains.
  kj::Promise<void> onHandoffProgress() { return handoffProgress.wait(); }
  void notifyHandoffProgress() { handoffProgress.notify(); }
  bool readyForLocalHandoff(const WebSocketRelay* previous = nullptr) {
    if (!canAcceptLocalHandoff()) return false;
    // Both node relays observe the same ordered application messages. The
    // ordinary end is a native pass-through, so a count gap is still in flight.
    const auto position = managed->handoffPosition(managedOwner, durableGeneration);
    if (!position) return false;
    const auto original = previous
        ? previous->handoffProgress.atBoundary({previous->toWorker, previous->toClient})
        : std::optional(coworkerd::WebSocketHandoffWatermark{});
    return coworkerd::matchingWebSocketHandoff(original, handoffProgress.atBoundary({*position, toClient}));
  }
  std::shared_ptr<ManagedInput> pauseForIngress(coworkerd::WebSocketHandoffWatermark position) {
    if (!canAcceptLocalHandoff() || alsoIngress || managedInput->switching) return {};
    const auto at = managed->handoffPosition(managedOwner, durableGeneration);
    if (!at || !coworkerd::matchingWebSocketHandoff(position, handoffProgress.atBoundary({*at, toClient}))) return {};
    managedInput->switching.emplace(kj::newPromiseAndFulfiller<void>());
    return managedInput;
  }
  void commitIngress(WebSocketRegistry::Relay& previous, double handshakeMs,
      kj::Own<coworkerd::ManagedSocketOutput> output, kj::Own<void> reservation) {
    KJ_REQUIRE(managedInput->switching.has_value() && canAcceptLocalHandoff(true) && !alsoIngress);
    acceptingInput = output->activate();
    acceptingReservation = kj::mv(reservation);
    // A forwarded root keeps its public reservation on the ingress node.
    managedInput->local->forwarded = !previous.alsoIngress;
    if (previous.alsoIngress) {
      registry.transferLocalIngress(previous, *this);
      identity.ingressHandshakeMs = handshakeMs;
    }
    hooks.limitCode = {};
    auto old = kj::mv(outer);
    // The writer uses the capability exclusively. No byte stream or pending
    // receive crosses back from the accepting loop.
    outer = kj::heap<DetachableWebSocket>(kj::Own<kj::WebSocket>());
    outerWriter.setOutput(kj::mv(output));
    managedInput->reader.adopt({});
    managedInput->bindingPump.cancel(KJ_EXCEPTION(DISCONNECTED, "public socket took over managed input"));
    retireBinding(kj::mv(old));
  }
  void awaitLocalHandoff() {
    KJ_REQUIRE(!ordinaryTransport, "handoff must be selected before ordinary transport starts");
    handoffRead = std::make_unique<HandoffRead>();
  }
  void awaitPeerBindingHandoff() {
    awaitLocalHandoff();
    peerHandoffRead = std::make_unique<HandoffRead>();
  }
  bool handoffLegsOpen() const {
    return started && handoffRead && !handedOff && !closing && !innerBroken && !outerBroken;
  }
  bool canReleaseOriginalLegs(const WebSocketRelay& home) const {
    return handoffLegsOpen() && tenant == home.tenant;
  }
  bool readyForPeerHandoff(const WebSocketRelay& binding) const {
    return handoffLegsOpen() && binding.handoffLegsOpen() && coworkerd::matchingWebSocketHandoff(
        handoffProgress.atBoundary({toWorker, toClient}),
        binding.handoffProgress.atBoundary({binding.toWorker, binding.toClient}));
  }
  kj::Own<WebSocketRelay> splicePeerHandoff(OriginalLegs& original, OriginalLegs& binding,
      const std::string& home, bool local) {
    auto direct = identity;
    direct.peerNodeId = home;
    direct.forwarded = true;
    if (direct.ingressHandshakeMs) direct.handshakeMs = *direct.ingressHandshakeMs;
    direct.ingressHandshakeMs.reset();
    auto relay = kj::heap<WebSocketRelay>(registry, timer,
        local ? WebSocketRegistry::Role::INGRESS : WebSocketRegistry::Role::EXECUTION, std::move(direct),
        kj::mv(original.client), kj::mv(binding.worker),
        Hooks{.propagateAbruptClose = true, .clientReceiveBudgeted = hooks.clientReceiveBudgeted});
    relay->handoffRead = std::move(original.pendingClientRead);
    relay->peerHandoffRead = std::move(binding.pendingWorkerRead);
    relay->peerSpliced = true;
    relay->toWorker = toWorker;
    relay->toClient = toClient;
    registry.splicePeerRelay(*this, *relay);
    registered = false;
    relay->registered = true;
    return relay;
  }
  // Once both counters match, keep each pending receive in its original
  // slot until the accepting loop confirms the commit or the offer unwinds.
  bool peerBoundary(coworkerd::WebSocketHandoffWatermark position) const {
    return handoffLegsOpen() && peerHandoffRead && !handoffRead->messagePending() &&
        !handoffRead->terminalPending() && !peerHandoffRead->terminalPending() &&
        handoffProgress.atBoundary({toWorker, toClient}) == position;
  }
  kj::Own<kj::PromiseFulfiller<void>> pausePeerBinding() {
    auto gate = kj::newPromiseAndFulfiller<void>();
    peerResume = gate.promise.fork();
    return kj::mv(gate.fulfiller);
  }
  void adoptPeerIngress(WebSocketRegistry::Relay& previous,
      coworkerd::WebSocketHandoffWatermark position, std::unique_ptr<HandoffRead> retained,
      std::shared_ptr<coworkerd::WebSocketFrameTransfer> input, kj::Own<coworkerd::ManagedSocketOutput> output,
      kj::Own<void> reservation) {
    acceptingReservation = kj::mv(reservation);
    peerInput = std::move(input);
    acceptingInput = output->activate();
    outerWriter.setOutput(kj::mv(output));
    peerHandoffRead = std::move(retained);
    toWorker = position.toWorker;
    toClient = position.toClient;
    registry.splicePeerRelay(previous, *this);
    registered = true;
  }
  OriginalLegs releaseOriginalLegs() {
    handedOff = true;
    ordinaryHandoffReads.cancel(KJ_EXCEPTION(DISCONNECTED, "the ordinary WebSocket was handed off"));
    return {kj::mv(outer), kj::mv(inner), std::move(handoffRead), std::move(peerHandoffRead)};
  }
  void detachCommittedClient() {
    if (managedInput->reader.aborted()) return;
    managedInput->reader.stop();
    outerBroken = true;
    managedCommands.cancel(KJ_EXCEPTION(DISCONNECTED, "the upgraded WebSocket request ended"));
    parkWriteTimeout = kj::none;
    kj::downcast<DetachableWebSocket>(*outer).detach();
  }
  std::shared_ptr<ManagedInput> commitLocalHandoff(kj::Own<kj::WebSocket> client, std::optional<double> ingressAt,
      std::unique_ptr<HandoffRead> nextClientRead = {}, WebSocketRelay* previous = nullptr) {
    auto& local = *managedInput->local;
    KJ_ASSERT(readyForLocalHandoff(previous) && !alsoIngress);
    // Both directions are drained. Retire the Binding writer before installing
    // the public socket so no subsequent frame can reach the previous leg.
    outerWriter.clearOutput();
    managedInput->reader.adopt(std::move(nextClientRead));
    managedInput->bindingPump.cancel(KJ_EXCEPTION(DISCONNECTED, "managed Binding handed off"));
    local.forwarded = !ingressAt.has_value();
    // Current managed delivery events report their own limits. The opening
    // attempt has no further authority over this socket.
    hooks.limitCode = {};
    auto old = kj::mv(outer);
    // A local ingress decoder was budgeted at 101. Its pending read and any
    // fragment reservations move with that socket when the relay takes it.
    if (!ingressAt) registry.accountReceive(*client);
    outer = kj::heap<DetachableWebSocket>(kj::mv(client));
    if (ingressAt) {
      identity.ingressHandshakeMs = monotonicTimeMs() - *ingressAt;
      if (previous) registry.transferLocalIngress(*previous, *this);
      else {
        registry.openLocalIngress(*this);
        log("open", WebSocketRegistry::Role::INGRESS);
      }
    }
    retireBinding(kj::mv(old));
    return managedInput;
  }
  void retireBinding(kj::Own<kj::WebSocket> old) {
    auto& local = *managedInput->local;
    auto release = kj::newPromiseAndFulfiller<void>();
    local.bindingCanRetire = kj::mv(release.fulfiller);
    // Keep the old Binding leg alive until the ordinary side delivers the
    // commit signal. Aborting it first can cancel the Worker's upstream pump.
    auto retire = timer.timeoutAfter(2 * kj::SECONDS, kj::mv(release.promise))
        .catch_([](kj::Exception&&) {})
        .then([&clock = timer, old = kj::mv(old)]() mutable {
      return retireWebSocketLeg(clock, kj::mv(old));
    });
    registry.keepManagedTransport(kj::mv(retire).then([input = managedInput]() {
      input->local->retiredFulfiller->fulfill();
    }));
  }
  void refuseManagedWrite() {
    if (!closing) nodeClose(1013, coworkerd::WEBSOCKET_FRAME_CAPACITY_REASON, "frame-capacity");
  }
  auto trackManagedWrite() {
    handoffProgress.beganWrite();
    return kj::defer([this] {
      handoffProgress.finishedWrite();
      if (!handoffProgress.writePending()) parkWriteTimeout = kj::none;
    });
  }
  kj::Maybe<kj::Promise<bool>> beforeFrame() {
    if (!durableLog || durableLog->socketFrameCurrent(durableObject, processId, durableGeneration, verifiedTerm))
      return kj::none;
    return durableLog->resumeSocket(durableObject, processId, durableGeneration, socketDefinition)
        .then([this](uint64_t term) {
      if (!term || closing || term != durableObject.shardEpoch) return false;
      verifiedTerm = term;
      return true;
    }, [](kj::Exception&&) { return false; });
  }
  kj::Promise<void> managedSend(kj::WebSocket::Message message) {
    if (managedInput->switching) {
      return managedCommands.wrap(managedInput->switching->ready.addBranch().then(
          [this, message = kj::mv(message)]() mutable { return managedSend(kj::mv(message)); }));
    }
    KJ_IF_SOME(close, message.tryGet<kj::WebSocket::Close>()) {
      auto writing = trackManagedWrite();
      return managedCommands.wrap(closeFrom(false, close.code,
          std::string(close.reason.begin(), close.reason.size())).attach(kj::mv(writing)));
    }
    return managedCommands.wrap(writeManaged(kj::mv(message)));
  }
  bool belongsTo(const coworkerd::DurableLog::ObjectIdentity& object) const {
    return object.namespaceId == durableObject.namespaceId && object.objectId == durableObject.objectId &&
        object.dataEpoch == durableObject.dataEpoch && object.shardEpoch == durableObject.shardEpoch;
  }
  void actorReset(std::string_view code) {
    if (closing || parked()) return;
    managed->fence(managedOwner);
    if (socketLimitCode(code)) nodeClose(1011, std::string(code), "limit");
    else if (code == "DO_CODE_UPDATED") nodeClose(1001, "the Durable Object definition changed", "definition-changed");
    else nodeClose(1011, "Durable Object reset", "actor-reset");
  }
  bool canPark(const coworkerd::DurableLog::ObjectIdentity& object, uint64_t generation, uint64_t position) {
    if (!managed || closing || managedInput->switching || !belongsTo(object) ||
        !managed->canParkOpen(managedOwner, generation, position)) return false;
    if (!handoffProgress.writePending()) return true;
    if (parkWriteTimeout == kj::none) {
      parkWriteTimeout = timer.afterDelay(5 * kj::SECONDS).then([this] {
        if (closing) return;
        direction = "node";
        cause = "park-write-timeout";
        outer->abort();
        finish();
      }).eagerlyEvaluate(nullptr);
    }
    return false;
  }
  uint32_t facetId() const { return managedFacet; }
  uint32_t facetDatabase() const { return managedDatabase; }
  const ParkedTree* parkedTree() const { return parkedState.get(); }
  void park(uint64_t generation, ManagedSocket::Snapshot snapshot, std::shared_ptr<ParkedTree> starts) {
    managed->parkOpen(managedOwner, generation, std::move(snapshot));
    notifyHandoffProgress();
    parkedState = std::move(starts);
    if (objectHold.get() != nullptr) {
      objectHold = nullptr;
      processId.clear();
    }
  }
  bool parked() const override { return managed && managed->parked(managedOwner); }
  const ManagedSocket::Snapshot* adoptable(const coworkerd::DurableLog::ObjectIdentity& object,
      const ManagedSocket::Home& home) const {
    return managed && (!closing || syntheticClose == SyntheticClose::DELIVERING) && belongsTo(object)
        ? managed->adoptable(managedOwner, home) : nullptr;
  }
  void adopt(ManagedSocket::Home home, std::string process) {
    if (!this->parked()) return;
    setPlace(process, home.generation);
    holdObject(*durableLog, durableObject, process, home.generation, socketDefinition);
    managed->adopt(managedOwner, std::move(home));
    notifyHandoffProgress();
  }
  const auto& automaticResponse() const { return managed->automatic(); }
  bool configureManaged(uint64_t nodeEpoch, rpc::ThreadedSocketAuthority::Reader authority,
      std::optional<std::pair<std::string, std::string>> response) {
    if (!managedAuthority(nodeEpoch, authority)) return false;
    const auto configured = managed->configure({nodeEpoch, durableObject.dataEpoch},
        {authority.getInvocationId().cStr(), authority.getGeneration()}, std::move(response));
    if (configured && attached.fulfiller->isWaiting()) {
      // The HTTP-over-Cap'n-Proto response still owns one end of the unused
      // upgrade pipe. Finish its response pump so this invocation releases the
      // home, while the node's relay continues on the real transport.
      if (managedInput->attachmentPipe.get() != nullptr) managedInput->attachmentPipe->disconnect();
      attached.fulfiller->fulfill();
      acknowledgeHandoffHome();
    }
    return configured;
  }
  // Until both directions have ended -- each with its close frame, or one abruptly --, or the grace after the first
  // close ran out.
  kj::Promise<void> run() {
    started = true;
    startedAt = monotonicTimeMs();
    if (tracked && !registered) {
      registry.opened(*this);
      registered = true;
      if (alsoIngress) log("open", WebSocketRegistry::Role::INGRESS);
      log("open", role);
    }
    if (managed) {
      try {
        co_await pumpManaged().exclusiveJoin(end.addBranch());
      } catch (const kj::Exception& error) {
        if (!closing) {
          KJ_LOG(WARNING, "Durable Object socket transport failed", cleanReason(error.getDescription().cStr()).c_str());
          nodeClose(1011, "Durable Object socket transport failed", "transport-failed");
        }
      }
      if (closing && endFulfiller->isWaiting()) co_await end.addBranch();
    } else if (peerInput) {
      KJ_DEFER(peerInput->stop());
      co_await kj::joinPromises(kj::arr(pumpPeerClient(), pump(false))).exclusiveJoin(end.addBranch());
    } else if (!closing && (peerSpliced || (!handoffRead && !peerHandoffRead))) {
      coworkerd::OrdinaryWebSocketTransport::Hooks transportHooks{
        .message = hooks.message, .limitCode = hooks.limitCode, .propagateAbruptClose = hooks.propagateAbruptClose,
        .clientReceiveBudgeted = hooks.clientReceiveBudgeted,
      };
      if (durableLog) transportHooks.beforeFrame = [this] { return beforeFrame(); };
      ordinaryTransport = std::make_unique<coworkerd::OrdinaryWebSocketTransport>(timer, *outer, *inner,
          role == WebSocketRegistry::Role::EXECUTION, identity.forwarded,
          std::move(transportHooks));
      if (peerSpliced) {
        ordinaryTransport->resumeFromHandoff({toWorker, toClient},
            {std::move(handoffRead), std::move(peerHandoffRead)});
      }
      if (!innerDoneFulfiller->isWaiting()) ordinaryTransport->innerSettled(innerFailed);
      KJ_DEFER(syncOrdinaryTransport());
      co_await ordinaryTransport->run();
    } else {
      co_await kj::joinPromises(kj::arr(pump(true), pump(false))).exclusiveJoin(end.addBranch());
    }
    runEnded = true;
  }
  void goAway(const std::string& why) override {
    if (ordinaryTransport) { ordinaryTransport->goAway(why); return; }
    if (handedOff) return;
    if (managed) managed->fence(managedOwner);
    parkedState.reset();
    if (closing) return;
    nodeClose(1001, why == "drain" ? "the node is draining" : why == "owner-expired" ? "the node no longer owns this object"
        : why == "definition-changed" ? "the Durable Object definition changed"
        : why == "facet-deleted" ? "the Durable Object facet was deleted"
        : why == "facet-aborted" ? "the Durable Object facet was aborted"
        : why == "actor-reset" ? "Durable Object reset" : "the process is being replaced", why);
  }
  // The executing node: the request toward workerd ended -- its failure, if it failed.
  void innerSettled(kj::Maybe<kj::Exception> failure) {
    innerFailed = failure != kj::none;
    if (innerFailed) handoffProgress.fence();
    if (ordinaryTransport) ordinaryTransport->innerSettled(innerFailed);
    if (innerDoneFulfiller->isWaiting()) innerDoneFulfiller->fulfill();
  }
  bool expiredCloseGrace() const { return ordinaryTransport ? ordinaryTransport->state().closeGraceExpired : closeGraceExpired; }
  kj::Own<kj::WebSocket> releaseWorkerSocket() {
    syncOrdinaryTransport();
    ordinaryTransport.reset();  // Cancel close timers/writes before releasing their borrowed socket.
    return kj::mv(inner);
  }

private:
  void acknowledgeHandoffHome() {
    if (managedInput->handoffOffer.empty() && !peerHandoffOffer) return;
    if (const auto* test = std::getenv("COWORKERD_DO_TEST_LIFECYCLE_DIR")) {
      std::error_code error;
      if (fs::exists(fs::path(test) / "drop-socket-handoff-ack", error)) {
        peerHandoffOffer.reset();
        return;
      }
      const auto gate = fs::path(test) / "hold-socket-handoff-ack";
      if (fs::exists(gate, error)) {
        tasks.add(timer.timeoutAfter(SOCKET_HANDOFF_OFFER_LIFETIME, waitForSocketTestGate(timer, gate))
            .then([this]() { sendHandoffHomeAcknowledgement(); }).catch_([this](kj::Exception&&) {
          peerHandoffOffer.reset();
        }));
        return;
      }
    }
    sendHandoffHomeAcknowledgement();
  }
  void sendHandoffHomeAcknowledgement() {
    auto peer = std::exchange(peerHandoffOffer, std::nullopt);
    if (closing || !managed->authorized(managedOwner, {identity.invocationId, durableGeneration})) return;
    if (!managedInput->handoffOffer.empty()) registry.acknowledgeHandoffHome(managedInput->handoffOffer, *this);
    if (!peer) return;
    auto send = [&]() {
      auto receipt = peer->receipt.acknowledgeRequest();
      receipt.setNonce(peer->nonce.c_str());
      auto home = receipt.initHome();
      home.setNodeId(identity.nodeId.c_str());
      home.setNodeEpoch(managedOwner.nodeEpoch);
      home.setNamespaceId(durableObject.namespaceId.c_str());
      home.setObjectId(durableObject.objectId.c_str());
      home.setDefinition(socketDefinition.c_str());
      home.setFacet(managedFacet);
      auto authority = home.initAuthority();
      authority.setSocketId(identity.invocationId.c_str());
      authority.setInvocationId(identity.invocationId.c_str());
      authority.setDataEpoch(durableObject.dataEpoch);
      authority.setShardEpoch(durableObject.shardEpoch);
      authority.setGeneration(durableGeneration);
      home.setTransport(kj::heap<PeerSocketHandoffTransport>(registry, timer, identity.invocationId,
          managedOwner.nodeEpoch, durableGeneration));
      tasks.add(timer.timeoutAfter(SOCKET_HANDOFF_OFFER_LIFETIME, receipt.send().ignoreResult())
          .catch_([](kj::Exception&&) {}));
    };
    send();
    if (const auto* test = std::getenv("COWORKERD_DO_TEST_LIFECYCLE_DIR")) {
      std::error_code error;
      if (fs::exists(fs::path(test) / "duplicate-socket-handoff-ack", error)) send();
    }
  }

  using Writer = coworkerd::WebSocketWriter;

  kj::Promise<void> writeManaged(kj::WebSocket::Message message) {
    auto writing = trackManagedWrite();
    if (const auto* test = std::getenv("COWORKERD_DO_TEST_LIFECYCLE_DIR")) {
      const auto gate = fs::path(test) / "hold-socket-write";
      std::error_code error;
      if (fs::exists(gate, error)) {
        std::cout << "[websocket-test] managed write held" << std::endl;
        co_await waitForSocketTestGate(timer, gate);
      }
    }
    for (;;) {
      KJ_IF_SOME(wait, beforeFrame()) {
        if (!co_await kj::mv(wait)) {
          goAway("owner-expired");
          KJ_FAIL_REQUIRE("socket home expired");
        }
      } else break;
    }
    ++toClient;
    co_await outerWriter.send(*outer, kj::mv(message), kj::mv(writing));
  }

  void refuseDelivery(const DurableSocketResult& result) {
    if (!closing && result.terminalCode == "DO_CODE_UPDATED") goAway("definition-changed");
    else if (!closing && socketLimitCode(result.terminalCode)) actorReset(result.terminalCode);
    if (!closing) nodeClose(1013, "Durable Object socket wake refused", "wake-refused");
  }

  // A Binding pump may be interrupted by adoption. A public pump is
  // terminal and can only fall back to a synthetic disconnect.
  kj::Promise<bool> pumpOwner(rpc::ManagedSocketOutput::Client& owner, bool original) {
    auto request = owner.pumpRequest();
    request.setId(identity.invocationId.c_str());
    request.setNodeEpoch(managedOwner.nodeEpoch);
    request.setShardEpoch(managedOwner.shardEpoch);
    request.setPolicy(inputPolicy(original));
    auto switched = [&] { return original && managedInput->reader.committed(); };
    try {
      auto result = co_await managedInput->bindingPump.wrap(request.send());
      if (switched()) co_return false;
      using End = rpc::ManagedSocketOutput::End;
      if (result.getEnd() == End::DISCONNECTED) {
        outerBroken = true;
        direction = "client";
        cause = "ingress-lost";
      } else if (result.getEnd() == End::CLOSED && syntheticClose == SyntheticClose::NONE) {
        auto reason = result.getReason().asChars();
        KJ_REQUIRE(reason.size() <= coworkerd::WEBSOCKET_CLOSE_REASON_BYTES);
        std::string text(reason.begin(), reason.size());
        co_await closeFrom(true, result.getCode(), text);
        co_await outerWriter.close(*outer, result.getCode(), text);
      } else if (result.getEnd() == End::REFUSED && !closing) {
        refuseDelivery({});
      }
      co_return true;
    } catch (const kj::Exception&) {
      if (switched()) co_return false;
      if (closing) co_return true;
      managedInput->reader.stop();
      co_return false;
    }
  }

  kj::Promise<void> pumpManaged() {
    using Input = coworkerd::ManagedSocketInput;
    co_await timer.timeoutAfter(10 * kj::SECONDS, kj::mv(attached.promise));
    KJ_IF_SOME(binding, managedInput->binding) {
      if (!managedInput->reader.committed() && co_await pumpOwner(binding, true)) co_return;
      managedInput->binding = kj::none;
    }
    for (;;) {
      KJ_IF_SOME(owner, acceptingInput) {
        if (co_await pumpOwner(owner, false)) co_return;
        acceptingInput = kj::none;
      }
      Input input(inputPolicy());
      co_await input.pump(managedInput->reader, outerWriter, outer, *registry.frameBudget(), outerBroken,
          [this] {
            if (acceptingInput != kj::none) return Input::ReadMode::STOP;
            if (!closing) return Input::ReadMode::OPEN;
            return innerClosed && !outerClosed ? Input::ReadMode::CLOSE_ONLY : Input::ReadMode::STOP;
          },
          [this](Input::Frame frame, bool disconnected) {
            return deliverManaged(kj::mv(frame), disconnected);
          });
      if (acceptingInput == kj::none) co_return;
    }
  }

  kj::Promise<bool> deliverManaged(coworkerd::ManagedSocketInput::Frame action, bool disconnected) {
    auto& prepared = *action.delivery;
    if (auto& rejected = prepared.refusal) {
      syntheticClose = SyntheticClose::DELIVERING;
      nodeClose(rejected->code, rejected->reason, rejected->cause);
    }
    KJ_DEFER(if (syntheticClose == SyntheticClose::DELIVERING) syntheticClose = SyntheticClose::SETTLED);
    if (action.action == coworkerd::ManagedSocketInput::Action::WAKE) registry.recordSocketWake();
    const auto metadata = prepared.upload->metadata();
    const bool closingFrame = disconnected || metadata.kind == coworkerd::ManagedWebSocketFrame::Kind::CLOSE;
    std::string closeReason;
    if (metadata.wasClean && metadata.bytes > 0) {
      auto reason = prepared.upload->body().asChars();
      closeReason.assign(reason.begin(), reason.size());
    }
    if (!closingFrame) ++toWorker;
    coworkerd::ManagedWebSocketDelivery event{identity.invocationId, managedOwner, action.position, metadata};
    const auto result = co_await dispatchManaged(std::move(event), kj::mv(prepared.upload));
    managed->complete(managedOwner, action.position);
    notifyHandoffProgress();
    if (syntheticClose != SyntheticClose::NONE) co_return false;
    if (managedInput->reader.aborted() && !closingFrame) co_return true;
    if (!result.delivered) {
      refuseDelivery(result);
      co_await end.addBranch();
      co_return false;
    }
    if (closingFrame) {
      if (disconnected) {
        direction = "client";
        cause = "ingress-lost";
      } else {
        co_await closeFrom(true, metadata.closeCode, closeReason);
        co_await outerWriter.close(*outer, metadata.closeCode, closeReason);
      }
      co_return false;
    }
    co_return true;
  }

  kj::Promise<void> pumpPeerClient() {
    auto request = KJ_ASSERT_NONNULL(acceptingInput).pumpRequest();
    bool failed = false;
    try {
      auto write = peerInput->consume([this](kj::WebSocket::Message message) {
        KJ_IF_SOME(close, message.tryGet<kj::WebSocket::Close>()) {
          return closeFrom(true, close.code, std::string(close.reason.begin(), close.reason.size()));
        }
        ++toWorker;
        return innerWriter->send(*inner, kj::mv(message));
      });
      co_await kj::joinPromisesFailFast(kj::arr(kj::mv(write), request.send().ignoreResult()));
    } catch (const kj::Exception&) {
      failed = true;
    }
    if (failed) co_await sideFailed(false);
  }

  kj::Promise<void> pump(bool towardWorker) {
    auto& from = towardWorker ? *outer : *inner;
    auto& to = towardWorker ? *innerWriter : outerWriter;
    auto& destination = towardWorker ? *inner : *outer;
    while (true) {
      kj::Maybe<kj::WebSocket::Message> received;
      bool failed = false;
      try {
        auto& pending = towardWorker ? handoffRead : peerHandoffRead;
        if (pending) {
          co_await ordinaryHandoffReads.wrap(pending->wait(from));
          KJ_IF_SOME(resume, peerResume) {
            co_await ordinaryHandoffReads.wrap(resume.addBranch());
          }
          if (handedOff) co_return;
          received = pending->take();
        } else {
          auto read = from.receive(MAX_MESSAGE_BYTES);
          if (handoffRead || peerHandoffRead) read = ordinaryHandoffReads.wrap(kj::mv(read));
          received = co_await kj::mv(read);
        }
      } catch (const kj::Exception& error) {
        if (!handedOff && towardWorker && hooks.clientReceiveBudgeted && coworkerd::webSocketFrameCapacityExceeded(error)) {
          nodeClose(1013, coworkerd::WEBSOCKET_FRAME_CAPACITY_REASON, "frame-capacity");
          co_return;
        }
        failed = true;
      }
      if (handedOff) co_return;
      if (failed) { co_await sideFailed(!towardWorker); co_return; }
      auto message = kj::mv(KJ_ASSERT_NONNULL(received));
      if (message.is<kj::WebSocket::Close>()) {
        auto& close = message.get<kj::WebSocket::Close>();
        co_await closeFrom(towardWorker, close.code, std::string(close.reason.begin(), close.reason.size()));
        co_return;
      }
      handoffProgress.beganWrite();
      KJ_DEFER(handoffProgress.finishedWrite());
      for (;;) {
        KJ_IF_SOME(wait, beforeFrame()) {
          if (!co_await kj::mv(wait)) {
            goAway("owner-expired");
            co_return;
          }
        } else break;
      }
      ++(towardWorker ? toWorker : toClient);
      if (towardWorker && hooks.message) hooks.message({toWorker, timer.now()});
      bool sent = true;
      try {
        if (handoffRead && std::getenv("COWORKERD_DO_TEST_LIFECYCLE_DIR")) {
          co_await coworkerd::holdHandoffWriteForTest(timer, towardWorker);
        }
        co_await to.send(destination, kj::mv(message));
      } catch (const kj::Exception&) {
        sent = false;
      }
      if (!sent) { co_await sideFailed(towardWorker); co_return; }
    }
  }

  // A close frame from the client side (towardWorker) or the Worker side, passed on to the other; at the executing node
  // the close capnp sends for a request a limit ended becomes 1011 with the limit's code.
  kj::Promise<void> closeFrom(bool towardWorker, uint16_t code, std::string reason) {
    if (direction.empty()) { direction = towardWorker ? "client" : "worker"; firstCode = code; firstReason = reason; }
    (towardWorker ? outerClosed : innerClosed) = true;
    if (!towardWorker && role == WebSocketRegistry::Role::EXECUTION && code == 1013 && reason == OVERLOAD_REASON) {
      auto limit = co_await failureCode(false);
      if (!limit.empty()) { code = 1011; reason = limit; cause = "limit"; failure = limit; }
    }
    beginClosing();
    if (towardWorker && !innerWriter) co_return;
    try {
      auto& destination = towardWorker ? *inner : *outer;
      co_await (towardWorker ? *innerWriter : outerWriter).close(destination, code, reason);
    } catch (const kj::Exception&) {}
  }

  // A side ended without a close frame (its socket failed). The other ends abruptly, except at the executing node, where a
  // failed Worker side closes the ingress side with 1011.
  kj::Promise<void> sideFailed(bool innerSide) {
    if ((innerSide ? innerBroken : outerBroken)) co_return;
    (innerSide ? innerBroken : outerBroken) = true;
    handoffProgress.fence();
    if (innerSide && role == WebSocketRegistry::Role::EXECUTION && !outerBroken && !outerWriter.hasClosed()) {
      auto code = co_await failureCode(true);
      if (code == "RESULT_UNCERTAIN" && outerClosed && firstCode != 1006) {
        // The client already started a normal close. A peer can drop its
        // receive side after seeing that frame, before relaying its reply.
        try { co_await outerWriter.close(*outer, firstCode, firstReason); } catch (const kj::Exception&) {}
        co_return;
      }
      if (direction.empty()) direction = "node";
      if (cause.empty()) cause = code == "RESULT_UNCERTAIN" ? "worker-lost" : "limit";
      failure = code;
      beginClosing();
      try { co_await outerWriter.close(*outer, 1011, code); } catch (const kj::Exception&) {}
      co_return;
    }
    // A threaded Durable Object can sit behind an ordinary Worker or a
    // forwarded relay. Preserve the client's transport failure through those
    // pipes so its node-owned socket gets an error event instead of a close.
    if (!innerSide && !innerBroken && hooks.propagateAbruptClose) inner->abort();
    if (cause.empty()) {
      cause = innerSide ? (identity.forwarded ? "peer-lost" : "worker-lost") :
          (role == WebSocketRegistry::Role::INGRESS ? "client-lost" : "ingress-lost");
      if (direction.empty()) direction = innerSide ? "worker" : "client";
    }
    finish();
  }

  // The code a failed Worker side ends the connection with: the limit that ended the request, else RESULT_UNCERTAIN. The
  // request toward workerd ends after its socket (capnp closes the socket, then rethrows), so its outcome is awaited a
  // little when no limit row is there yet.
  kj::Promise<std::string> failureCode(bool failed) {
    auto code = hooks.limitCode ? hooks.limitCode() : std::string();
    if (code.empty()) {
      co_await innerDone.addBranch().exclusiveJoin(timer.afterDelay(1000 * kj::MILLISECONDS));
      code = hooks.limitCode ? hooks.limitCode() : std::string();
    }
    if (code.empty() && (failed || innerFailed)) code = "RESULT_UNCERTAIN";
    co_return code;
  }

  // The node ends the connection: both sides get `code` (1001 going away).
  void nodeClose(uint16_t code, const std::string& reason, const std::string& why) {
    if (direction.empty()) { direction = "node"; firstCode = code; firstReason = reason; }
    if (cause.empty()) cause = why;
    beginClosing();
    if (!outerBroken) tasks.add(outerWriter.close(*outer, code, reason).catch_([](kj::Exception&&) {}));
    if (!innerBroken) tasks.add(innerWriter->close(*inner, code, reason).catch_([](kj::Exception&&) {}));
  }

  // After the first close frame the other side has the grace to answer; then the relay answers what is still open with the
  // first side's code and ends.
  void beginClosing() {
    if (closing) return;
    closing = true;
    handoffProgress.fence();
    grace = timer.afterDelay(CLOSE_GRACE_MS * kj::MILLISECONDS).then([this]() -> kj::Promise<void> {
      if (cause.empty()) cause = "grace";
      auto answer = [this](Writer& writer, kj::WebSocket& socket, bool broken) -> kj::Promise<void> {
        if (broken || writer.hasClosed()) return kj::READY_NOW;
        return writer.close(socket, firstCode ? firstCode : 1000, firstReason).catch_([](kj::Exception&&) {});
      };
      auto innerAnswer = innerWriter ? answer(*innerWriter, *inner, innerBroken) : kj::Promise<void>(kj::READY_NOW);
      return kj::joinPromises(kj::arr(answer(outerWriter, *outer, outerBroken), kj::mv(innerAnswer)))
          .exclusiveJoin(timer.afterDelay(200 * kj::MILLISECONDS));
    }).then([this]() {
      closeGraceExpired = true;
      finish();
    }).eagerlyEvaluate(nullptr);
  }
  void finish() { if (endFulfiller->isWaiting()) endFulfiller->fulfill(); }

  void syncOrdinaryTransport() {
    if (!ordinaryTransport) return;
    ordinaryCloseResult = std::make_pair(ordinaryTransport->closeCode(), ordinaryTransport->closeReason());
    const auto& state = ordinaryTransport->state();
    closing = state.closing; outerClosed = state.outerClosed; innerClosed = state.innerClosed;
    outerBroken = state.outerBroken; innerBroken = state.innerBroken; innerFailed = state.innerFailed;
    closeGraceExpired = state.closeGraceExpired;
    toWorker = state.toWorker; toClient = state.toClient;
    direction = state.direction; cause = state.cause; failure = state.failure;
    firstReason = state.firstReason; firstCode = state.firstCode;
  }

  WebSocketRegistry::Ended ended(WebSocketRegistry::Role loggedRole = WebSocketRegistry::Role::EXECUTION) const {
    WebSocketRegistry::Ended out;
    // The code of the connection as the outer side has it: the one it sent first, else the one it was sent, else none.
    out.code = direction == "client" && outerClosed ? firstCode : outerWriter.hasClosed() ? outerWriter.sentCode() : 1006;
    if (ordinaryCloseResult) out.code = ordinaryCloseResult->first;
    if (out.code == 0) out.code = 1006;
    out.direction = direction.empty() ? "node" : direction;
    out.cause = cause;
    out.toWorker = toWorker;
    out.toClient = toClient;
    // The ingress used to see the frame from the execution relay. Keep its
    // view separate from the execution relay's generation and limit events.
    if (alsoIngress && loggedRole == WebSocketRegistry::Role::INGRESS) {
      if (cause == "ingress-lost") {
        out.cause = runEnded ? "client-lost" : "cancelled";
      } else if (cause == "rotation" || cause == "limit" || cause == "worker-lost") {
        if (out.direction == "node") out.direction = "worker";
        out.cause = closeGraceExpired && !outerClosed ? "grace" : "";
      }
    }
    return out;
  }
public:
  static void logConnection(WebSocketRegistry::Role loggedRole, const Identity& identity,
      const std::string& tenant, const std::string& processId, uint64_t generation,
      const WebSocketRegistry::Ended* ended = nullptr, const std::string& reason = {}, double durationMs = 0) {
    const auto* event = ended == nullptr ? "open" : "close";
    const bool execution = loggedRole == WebSocketRegistry::Role::EXECUTION;
    std::ostringstream out;
    out << std::setprecision(17) << "[websocket] {\"event\":\"" << event << "\",\"nodeId\":\"" << jsonEscape(identity.nodeId)
        << "\",\"role\":\"" << WebSocketRegistry::roleName(loggedRole) << "\",\"tenant\":\"" << jsonEscape(tenant)
        << "\",\"workerId\":\"" << jsonEscape(identity.workerId) << "\",\"versionId\":\"" << jsonEscape(identity.versionId)
        << "\",\"treeId\":\"" << jsonEscape(identity.treeId) << "\",\"invocationId\":\""
        << (execution ? jsonEscape(identity.invocationId) : "")
        << "\",\"peerNodeId\":\"" << (execution || identity.forwarded ? jsonEscape(identity.peerNodeId) : "")
        << "\",\"forwarded\":" << (identity.forwarded ? "true" : "false");
    if (execution)
      out << ",\"processId\":\"" << jsonEscape(processId) << "\",\"processGeneration\":" << generation;
    if (ended == nullptr) {
      const auto handshakeMs = execution ? identity.handshakeMs : identity.ingressHandshakeMs.value_or(identity.handshakeMs);
      out << ",\"protocol\":\"" << jsonEscape(identity.protocol) << "\",\"handshakeMs\":" << handshakeMs;
    } else {
      const auto& e = *ended;
      out << ",\"direction\":\"" << e.direction << "\",\"code\":" << e.code << ",\"reason\":\"" << jsonEscape(cleanReason(reason))
          << "\",\"cause\":\"" << e.cause << "\",\"messages\":{\"toWorker\":" << e.toWorker
          << ",\"toClient\":" << e.toClient << "},\"durationMs\":" << durationMs;
    }
    out << ",\"observedAtUnixMs\":" << wallTimeMsForTest() << "}";
    std::cout << out.str() << std::endl;
  }
private:
  void log(const char* event, WebSocketRegistry::Role loggedRole) const {
    if (std::string_view(event) == "open") {
      logConnection(loggedRole, identity, tenant, processId, generation);
    } else {
      const auto e = ended(loggedRole);
      const auto& reason = ordinaryCloseResult ? ordinaryCloseResult->second :
          direction == "client" && outerClosed ? firstReason : outerWriter.hasClosed() ? outerWriter.sentReason() : std::string();
      logConnection(loggedRole, identity, tenant, processId, generation, &e, reason, monotonicTimeMs() - startedAt);
    }
  }
  WebSocketRegistry& registry;
  kj::Timer& timer;
  Identity identity;
  Hooks hooks;
  coworkerd::DurableLogPort* durableLog = nullptr;
  coworkerd::DurableLog::ObjectIdentity durableObject;
  uint64_t durableGeneration = 0, verifiedTerm = 0;
  kj::Own<void> objectHold;  // of the connection, while a process serves it
  kj::Own<kj::WebSocket> outer, inner;
  std::unique_ptr<coworkerd::OrdinaryWebSocketTransport> ordinaryTransport;
  std::optional<std::pair<uint16_t, std::string>> ordinaryCloseResult;
  std::unique_ptr<HandoffRead> handoffRead, peerHandoffRead;
  kj::Canceler ordinaryHandoffReads;
  kj::Maybe<kj::ForkedPromise<void>> peerResume;
  std::shared_ptr<coworkerd::WebSocketFrameTransfer> peerInput;
  coworkerd::WebSocketHandoffProgress handoffProgress;
  // Queued write guards release both of these when the writer is destroyed.
  kj::Maybe<kj::Promise<void>> parkWriteTimeout;
  Writer outerWriter;
  std::optional<Writer> innerWriter;
  std::optional<ManagedSocket> managed;
  std::shared_ptr<ParkedTree> parkedState;
  uint32_t managedFacet = 0, managedDatabase = 0;
  ManagedSocket::Owner managedOwner{};
  DurableSocketDispatch dispatchManaged;
  std::shared_ptr<ManagedInput> managedInput;
  kj::Own<void> acceptingReservation;
  kj::Maybe<rpc::ManagedSocketOutput::Client> acceptingInput;
  std::optional<PeerSocketHandoffOffer> peerHandoffOffer;
  kj::PromiseFulfillerPair<void> attached = kj::newPromiseAndFulfiller<void>();
  std::string socketDefinition;
  std::optional<VersionPin> managedPin;
  kj::Canceler managedCommands;
  struct Errors final: public kj::TaskSet::ErrorHandler { void taskFailed(kj::Exception&&) override {} } errors;
  kj::TaskSet tasks{errors};
  static kj::ForkedPromise<void> fulfilledBy(kj::Own<kj::PromiseFulfiller<void>>& fulfiller) {
    auto paf = kj::newPromiseAndFulfiller<void>();
    fulfiller = kj::mv(paf.fulfiller);
    return paf.promise.fork();
  }
  kj::Own<kj::PromiseFulfiller<void>> endFulfiller, innerDoneFulfiller;
  kj::ForkedPromise<void> end = fulfilledBy(endFulfiller), innerDone = fulfilledBy(innerDoneFulfiller);
  kj::Promise<void> grace = nullptr;
  bool started = false, runEnded = false, closing = false, outerClosed = false, innerClosed = false, outerBroken = false,
      innerBroken = false, innerFailed = false, closeGraceExpired = false, handedOff = false;
  bool peerSpliced = false;
  bool registered = false;
  const bool tracked;
  // A parked home may adopt only during delivery. Its close reply can arrive later in the grace period.
  enum class SyntheticClose { NONE, DELIVERING, SETTLED };
  SyntheticClose syntheticClose = SyntheticClose::NONE;
  double startedAt = 0;
  uint64_t toWorker = 0, toClient = 0;
  // Who closed first (client, worker, node), with what; why the node ended it (drain, rotation, limit, peer-lost, ...);
  // the code a failed Worker side closed the ingress side with.
  std::string direction, cause, failure, firstReason;
  uint16_t firstCode = 0;
};

kj::Promise<void> PeerSocketHandoffTransport::releaseHttp(ReleaseHttpContext context) {
  if (const auto* test = std::getenv("COWORKERD_DO_TEST_LIFECYCLE_DIR")) {
    const auto gate = fs::path(test) / "hold-socket-handoff-release";
    std::error_code error;
    if (fs::exists(gate, error)) {
      std::cout << "[websocket-test] peer HTTP release held" << std::endl;
      co_await timer.timeoutAfter(SOCKET_HANDOFF_OFFER_LIFETIME, waitForSocketTestGate(timer, gate));
    }
  }
  auto* relay = static_cast<WebSocketRelay*>(registry.managedSocket(socket));
  context.getResults().setAccepted(relay != nullptr && relay->releasePeerHandoffHttp(nodeEpoch, generation));
}

class TrackingHttpResponse final: public kj::HttpService::Response {
public:
  explicit TrackingHttpResponse(Response& inner, SharedPathTiming timing = {}, std::shared_ptr<AdmissionSlot> slot = {},
      std::function<void()> responseStarted = {})
      : inner(inner), timing(std::move(timing)), slot(std::move(slot)), responseStarted(std::move(responseStarted)) {}

  kj::Own<kj::AsyncOutputStream> send(
      uint status, kj::StringPtr statusText, const kj::HttpHeaders& headers,
      kj::Maybe<uint64_t> expectedBodySize = kj::none) override {
    pathMark(timing, "workerd-headers");
    if (responseStarted) responseStarted();
    else if (slot) slot->decide(true);
    auto body = inner.send(status, statusText, headers, expectedBodySize);
    started = true;
    sentStatus = status;
    return body;
  }

  kj::Own<kj::WebSocket> acceptWebSocket(const kj::HttpHeaders& headers) override {
    if (responseStarted) responseStarted();
    else if (slot) slot->decide(true);
    auto socket = inner.acceptWebSocket(headers);
    started = true;
    sentStatus = 101;
    return socket;
  }

  bool hasStarted() const { return started; }
  uint status() const { return sentStatus; }

private:
  Response& inner;
  SharedPathTiming timing;
  std::shared_ptr<AdmissionSlot> slot;
  std::function<void()> responseStarted;
  bool started = false;
  uint sentStatus = 0;
};

void phaseTiming(const char* stage, double started, const std::shared_ptr<coworkerd::ProcessCall>& call) {
  if (std::getenv("COWORKERD_TIMING") == nullptr) return;
  std::cout << "[phase-time] {\"stage\":\"" << stage << "\",\"elapsedMicros\":"
      << std::setprecision(17) << (monotonicTimeMs() - started) * 1000;
  if (call) std::cout << ",\"invocationId\":\"" << call->invocationId << "\",\"treeId\":\"" << call->treeId
      << "\",\"processId\":\"" << call->processId << "\",\"processGeneration\":" << call->generation;
  std::cout << "}" << std::endl;
}
// A response header by name, whatever its case ("" when absent).
std::string headerValue(const kj::HttpHeaders& headers, std::string_view name) {
  std::string value;
  headers.forEach([&](kj::StringPtr key, kj::StringPtr text) {
    if (value.empty() && key.size() == name.size() &&
        std::equal(name.begin(), name.end(), key.begin(), [](char a, char b) { return std::tolower(a) == std::tolower(b); }))
      value = text.cStr();
  });
  return value;
}

// The response of an ingress root on the node that executes it -- this node's ingress or another's --, when the request
// asks for a WebSocket. When the Worker accepts it (101), the response's WebSocket toward the ingress and the socket
// toward workerd become the connection's relay on this node (WebSocketRelay): the
// connection holds its call tree's lease, renewed at each message toward the Worker, and gives its admission slot back
// at once -- between two messages it is not executing --; a limit that ends the request closes it with 1011 and the
// limit's code. Otherwise it is an HTTP response like TrackingHttpResponse's.
class LocalWebSocketResponse: public kj::HttpService::Response {
public:
  virtual void endLocalWebSocket() = 0;
  virtual void keepLocalManagedSocket(kj::Promise<void> closed, kj::Function<void()> cancel) = 0;
};

struct WebSocketUpgradeDecision {
  std::optional<uint32_t> managedFacet;
  WebSocketRegistry::HandoffProof handoff;
  std::string handoffMarker;
};

// Resolve the Worker's private 101 metadata against the live invocation and
// registry on CONTROL before the transport opens the client socket.
WebSocketUpgradeDecision resolveWebSocketUpgrade(AdmissionSlot& slot, const kj::HttpHeaders& headers) {
  auto& server = *slot.server;
  auto& process = *slot.process;
  auto marker = headerValue(headers, MANAGED_SOCKET_HEADER);
  WebSocketUpgradeDecision decision;
  if (slot.durableLog && process.threadedDurableRole() && server.socketDispatch()) {
    if (marker == process.invocationId) {
      decision.managedFacet = 0;
    } else if (marker.starts_with(process.invocationId + ":")) {
      const auto digits = std::string_view(marker).substr(process.invocationId.size() + 1);
      uint32_t facet;
      const auto parsed = std::from_chars(digits.begin(), digits.end(), facet);
      if (parsed.ec == std::errc() && parsed.ptr == digits.end() && facet > 0 && facet <= UINT16_MAX) {
        decision.managedFacet = facet;
      }
    }
  }
  if (slot.root && !slot.durable && !requestLeaseEnded(slot.requestLease) &&
      marker.starts_with(SOCKET_HANDOFF_PREFIX)) {
    const auto nonce = std::string_view(marker).substr(SOCKET_HANDOFF_PREFIX.size());
    decision.handoff = server.webSockets().proveOrdinaryHandoff(nonce, process.invocationId, slot.leaseGeneration);
    server.webSockets().checkReplayedHandoffForTest(nonce, process.invocationId, slot.leaseGeneration);
    if (decision.handoff.ready != nullptr || decision.handoff.awaitingHome != kj::none || decision.handoff.peer) {
      decision.handoffMarker = std::move(marker);
    }
  }
  return decision;
}

class ExecutionResponse final: public capnp::HttpOverCapnpFactory::WebSocketReceiver {
public:
  ExecutionResponse(Response& inner, std::shared_ptr<AdmissionSlot> slot, std::optional<double> localIngressAt)
      : inner(inner), slot(std::move(slot)), localIngressAt(localIngressAt), startedAt(monotonicTimeMs()) {
    if (localIngressAt || forwardedRoot()) localRelayClosed = kj::newPromiseAndFulfiller<bool>();
  }
  ~ExecutionResponse() noexcept(false) {
    if (managedInput) managedInput->abort();
  }
  kj::Own<kj::AsyncOutputStream> send(
      uint status, kj::StringPtr statusText, const kj::HttpHeaders& headers,
      kj::Maybe<uint64_t> expectedBodySize = kj::none) override {
    pathMark(slot->timing, "workerd-headers");
    slot->pendingUpgrade = nullptr;
    slot->decide(true);
    auto body = inner.send(status, statusText, headers, expectedBodySize);
    started = true;
    sentStatus = status;
    return body;
  }
  kj::Own<kj::WebSocket> acceptWebSocket(const kj::HttpHeaders& headers) override {
    auto pipe = kj::newWebSocketPipe();
    startWebSocket(headers, kj::mv(pipe.ends[1]));
    return kj::mv(pipe.ends[0]);
  }
  bool retainsWebSocket(const kj::HttpHeaders& headers) override {
    // A colocated ordinary relay can adopt the native response's socket on
    // this owner. Managed markers still take the existing handoff path.
    return localIngressAt.has_value() && slot->root && !slot->durable &&
        headerValue(headers, MANAGED_SOCKET_HEADER).empty();
  }
  void takeWebSocket(const kj::HttpHeaders& headers, kj::Own<kj::WebSocket> worker) override {
    startWebSocket(headers, kj::mv(worker));
    phaseTiming("websocket-native-retained", startedAt, slot->process);
  }

private:
  void startWebSocket(const kj::HttpHeaders& headers, kj::Own<kj::WebSocket> worker) {
    pathMark(slot->timing, "workerd-headers");
    slot->decide(true);
    auto& server = *slot->server;
    auto process = slot->process;
    KJ_ASSERT(process != nullptr, "a WebSocket answered without a process call");
    auto decision = resolveWebSocketUpgrade(*slot, headers);
    const bool nodeTransport = decision.managedFacet.has_value();
    auto& handoff = decision.handoff;
    ordinaryHandoffProof = std::move(decision.handoffMarker);
    kj::HttpHeaders publicHeaders(server.responseHeaders());
    headers.forEach([&](kj::StringPtr name, kj::StringPtr value) {
      if (strcasecmp(name.cStr(), MANAGED_SOCKET_HEADER) != 0) publicHeaders.addPtrPtr(name, value);
    });
    std::string handoffOffer;
    if (nodeTransport && slot->socketHandoffParent) {
      handoffOffer = server.webSockets().offerHandoff(*slot->socketHandoffParent);
    }
    KJ_DEFER(if (!handoffOffer.empty()) server.webSockets().expireHandoff(handoffOffer));
    kj::String handoffHeader;
    if (nodeTransport && slot->peerSocketHandoff) {
      handoffHeader = kj::str(SOCKET_HANDOFF_PREFIX.data(), slot->peerSocketHandoff->nonce.c_str());
    } else if (!handoffOffer.empty()) {
      handoffHeader = kj::str(SOCKET_HANDOFF_PREFIX.data(), handoffOffer.c_str());
    }
    if (handoffHeader.size() != 0) publicHeaders.addPtrPtr(MANAGED_SOCKET_HEADER, handoffHeader);
    kj::Maybe<rpc::ManagedSocketOutput::Client> bindingInput;
    if (nodeTransport && slot->socketOutput.get()) {
      bindingInput = slot->socketOutput->activate();
    }
    auto ingress = inner.acceptWebSocket(publicHeaders);
    process->setWebSocketUpgraded(true);
    started = true;
    if (handoff.ready != nullptr && (localIngressAt || forwardedRoot())) {
      auto& home = kj::downcast<WebSocketRelay>(*handoff.ready);
      if (home.readyForLocalHandoff()) {
        auto state = home.commitLocalHandoff(kj::mv(ingress), localIngressAt);
        rememberHandoff(std::move(state));
        slot->report(101, "");
        slot->finish();
        running = retireOrdinaryLeg(kj::mv(worker)).fork();
        return;
      }
      if (home.canAcceptLocalHandoff()) {
        handoff.awaitingHome = kj::Promise<std::string>(std::string(home.managedId()));
      } else {
        server.webSockets().recordHandoffDisposition("local-leg-unavailable");
      }
    }
    WebSocketRelay::Identity identity;
    identity.nodeId = server.placementConfig().serverId;
    identity.workerId = process->workerId; identity.versionId = process->versionId;
    identity.treeId = process->treeId; identity.invocationId = process->invocationId;
    identity.peerNodeId = slot->ingressNodeId;
    identity.forwarded = !slot->ingressNodeId.empty() && slot->ingressNodeId != identity.nodeId;
    identity.protocol = headerValue(headers, "sec-websocket-protocol");
    const auto answeredAt = monotonicTimeMs();
    identity.handshakeMs = answeredAt - startedAt;
    if (localIngressAt) identity.ingressHandshakeMs = answeredAt - *localIngressAt;
    const auto invocation = process->invocationId;
    WebSocketRelay::Hooks hooks;
    const auto leaseGeneration = slot->leaseGeneration;
    // Managed frames use prepareDurableSocket(), which opens a fresh object
    // log event on dispatch even after the upgrade's ordinary lease retires.
    if (!nodeTransport) hooks.message = [&server, invocation, leaseGeneration](coworkerd::WebSocketFrameObservation frame) {
      server.receiveSocketMessage(invocation, leaseGeneration, frame);
    };
    hooks.limitCode = [process]() -> std::string {
      if (process->processMemoryPressure()) return "PROCESS_MEMORY_PRESSURE";
      if (process->memoryLimitExceeded()) return "MEMORY_LIMIT_EXCEEDED";
      if (process->cpuLimitExceeded()) return "CPU_LIMIT_EXCEEDED";
      return {};
    };
    hooks.ended = [&server, invocation, leaseGeneration](bool abandoned) {
      server.releaseLease(invocation, leaseGeneration, server.clock().now(), abandoned);
    };
    hooks.propagateAbruptClose = true;
    hooks.clientReceiveBudgeted = localIngressAt.has_value();
    slot->report(101, "");
    relay = kj::heap<WebSocketRelay>(server.webSockets(), server.clock(), WebSocketRegistry::Role::EXECUTION, std::move(identity),
        kj::mv(ingress), kj::mv(worker), std::move(hooks));
    relay->setPlace(process->processId, process->generation);
    if ((localIngressAt || forwardedRoot()) && (handoff.awaitingHome != kj::none || handoff.peer)) {
      relay->awaitLocalHandoff();
    }
    if (slot->durable && slot->durableLog != nullptr)
      relay->holdObject(*slot->durableLog, slot->durableObject, process->processId, process->generation,
          slot->durableDefinition);
    if (nodeTransport) {
      managedInput = relay->useNodeTransport(std::strtoull(server.epoch().c_str(), nullptr, 10),
          server.socketDispatch(), slot->durablePin.get(), *decision.managedFacet);
      managedInput->binding = kj::mv(bindingInput);
      relay->setManagedOutput(kj::mv(slot->socketOutput));
      relay->watchHandoffOffer(std::exchange(handoffOffer, {}));
      relay->watchPeerHandoffOffer(std::exchange(slot->peerSocketHandoff, std::nullopt));
    }
    if (!nodeTransport) server.holdLease(invocation, leaseGeneration);
    slot->pendingUpgrade = nullptr;
    // Between two messages the connection is not executing: the node's admission count and the process's calls in flight
    // leave it; its request context stays open in workerd until the connection ends.
    slot->finish();
    if (nodeTransport) {
      auto runningTransport = relay->run().attach(kj::mv(relay)).fork();
      // A canceled ingress or peer RPC still drops the real socket, but the
      // owner needs to observe that disconnect and deliver its terminal event.
      server.webSockets().keepManagedTransport(runningTransport.addBranch());
      running = kj::mv(runningTransport);
    } else {
      auto transport = relay->run();
      if (localIngressAt || forwardedRoot()) {
        transport = kj::mv(transport).then([this] {
          localTransportEnded();
        }, [this](kj::Exception&& failure) {
          localTransportEnded();
          kj::throwRecoverableException(kj::mv(failure));
        });
      }
      running = kj::mv(transport).fork();
      if (localIngressAt || forwardedRoot()) {
        if (handoff.peer) {
          lateHandoff = completePeerHandoff(std::move(handoff.peer)).eagerlyEvaluate([](kj::Exception&&) {});
        }
        KJ_IF_SOME(wait, handoff.awaitingHome) {
          lateHandoff = kj::mv(wait).then([this, expiresAt = handoff.expiresAt](std::string homeId)
              -> kj::Promise<void> {
            if (homeId.empty()) return kj::READY_NOW;
            return completeLateLocalHandoff(std::move(homeId), expiresAt);
          }).eagerlyEvaluate(nullptr);
        }
      }
    }
  }

public:
  bool hasStarted() const { return started; }
  uint status() const { return sentStatus; }
  bool upgraded() const { return running != kj::none; }
  bool nodeOwned() const { return managedInput != nullptr || localHandoffCommitted; }
  kj::Maybe<kj::Promise<void>> releaseForwardedHandoff() {
    return kj::mv(forwardedManaged);
  }
  kj::Promise<void> allowLocalSettlement(kj::Promise<void> request) {
    KJ_IF_SOME(closed, localRelayClosed) {
      auto expiry = kj::mv(closed.promise).then([this](bool graceExpired) -> kj::Promise<void> {
        if (!graceExpired) {
          co_await slot->server->clock().afterDelay(WebSocketRelay::CLOSE_GRACE_MS * kj::MILLISECONDS);
        }
        localSettlementTimedOut = true;
        phaseTiming("websocket-workerd-grace-expired", startedAt, slot->process);
        kj::throwRecoverableException(KJ_EXCEPTION(DISCONNECTED, "local WebSocket close grace expired"));
      });
      return kj::mv(request).exclusiveJoin(kj::mv(expiry));
    }
    return request;
  }
  // The request toward workerd ended (its failure, if it failed): the relay may still be closing the connection.
  kj::Promise<void> settled(kj::Maybe<kj::Exception> failure) {
    if (failure == kj::none) phaseTiming("websocket-workerd-complete", startedAt, slot->process);
    KJ_IF_SOME(error, failure) {
      if (localHandoffCommitted && !localSettlementTimedOut &&
          error.getType() == kj::Exception::Type::DISCONNECTED) {
        phaseTiming("websocket-workerd-handoff-disconnected", startedAt, slot->process);
      }
    }
    if (managedInput) managedInput->attachmentPipe = nullptr;
    if (relay.get() != nullptr) relay->innerSettled(kj::mv(failure));
    auto finished = KJ_ASSERT_NONNULL(running).addBranch();
    KJ_IF_SOME(retiring, lateRetirement) {
      return kj::joinPromisesFailFast(kj::arr(kj::mv(finished), kj::mv(retiring)));
    }
    if (managedInput && managedInput->local) {
      return kj::mv(finished).exclusiveJoin(managedInput->local->retired.addBranch());
    }
    if (managedInput && managedInput->peerHttp) {
      return kj::mv(finished).exclusiveJoin(kj::mv(managedInput->peerHttp->promise));
    }
    return finished;
  }

private:
  bool forwardedRoot() const {
    return slot->root && !slot->ingressNodeId.empty() &&
        slot->ingressNodeId != slot->server->placementConfig().serverId;
  }
  void keepManagedSocket(kj::Promise<void> closed, kj::Function<void()> cancel) {
    if (localIngressAt) {
      kj::downcast<LocalWebSocketResponse>(inner).keepLocalManagedSocket(kj::mv(closed), kj::mv(cancel));
    } else {
      forwardedManaged = kj::mv(closed).attach(kj::defer([cancel = kj::mv(cancel)]() mutable { cancel(); }));
    }
  }
  void rememberHandoff(std::shared_ptr<WebSocketRelay::ManagedInput> state) {
    handoffHomeForRetirement = state;
    auto closed = state->local->closed.addBranch();
    keepManagedSocket(kj::mv(closed), [state = std::move(state)] {
      if (state->relay && state->reader.committed()) state->relay->detachCommittedClient();
    });
    noteHandoff(localIngressAt ? "local-committed" : "forwarded-committed");
  }
  void noteHandoff(std::string_view disposition) {
    // Both local and forwarded sockets can outlive the ordinary invocation.
    slot->pendingUpgrade = nullptr;
    // Once its response bridge is retired, normal request-lease drain rules
    // apply to legitimate background work in the former ordinary invocation.
    slot->process->setWebSocketUpgraded(false);
    localHandoffCommitted = true;
    slot->server->webSockets().recordHandoffDisposition(disposition);
  }
  void allowOrdinaryHandoffSettlement() {
    auto& closed = KJ_ASSERT_NONNULL(localRelayClosed);
    if (closed.fulfiller->isWaiting()) closed.fulfiller->fulfill(false);
  }
  kj::Promise<void> retireOrdinaryLeg(kj::Own<kj::WebSocket> socket) {
    return retireWebSocketLeg(slot->server->clock(), kj::mv(socket), std::move(ordinaryHandoffProof))
        .then([this, state = std::move(handoffHomeForRetirement)]() {
      auto& binding = state->local->bindingCanRetire;
      if (binding->isWaiting()) binding->fulfill();
      allowOrdinaryHandoffSettlement();
    }).eagerlyEvaluate(nullptr);
  }

  kj::Promise<void> completeLateLocalHandoff(std::string homeId, double expiresAt) {
    auto& server = *slot->server;
    bool deferred = false, finished = false;
    auto finish = [&](std::string_view reason) {
      finished = true;
      server.webSockets().recordHandoffDisposition(reason);
    };
    KJ_DEFER(if (!finished) server.webSockets().recordHandoffDisposition(
        deferred ? "local-deferred-client-ended" : "local-attempt-cancelled"));
    while (true) {
      const bool afterWindow = monotonicTimeMs() >= expiresAt;
      if (relay.get() == nullptr || !relay->handoffLegsOpen()) {
        finish(afterWindow ? "local-deferred-client-ended" : "local-leg-unavailable");
        co_return;
      }
      if (afterWindow ? !server.holdsSocketLease(slot->process->invocationId, slot->leaseGeneration)
                      : requestLeaseEnded(slot->requestLease)) {
        finish("local-lease-ended");
        co_return;
      }
      auto* found = server.webSockets().managedSocket(homeId);
      if (found == nullptr) {
        finish("local-home-ended");
        co_return;
      }
      auto& home = kj::downcast<WebSocketRelay>(*found);
      if (!relay->canReleaseOriginalLegs(home) || !home.canAcceptLocalHandoff(afterWindow)) {
        finish(afterWindow ? "local-deferred-home-ended" : "local-leg-unavailable");
        co_return;
      }
      if (home.readyForLocalHandoff(relay.get())) {
        auto original = relay->releaseOriginalLegs();
        auto state = home.commitLocalHandoff(kj::mv(original.client), localIngressAt,
            std::move(original.pendingClientRead), relay.get());
        rememberHandoff(std::move(state));
        finish(
            localIngressAt ? "local-committed-after-101" : "forwarded-committed-after-101");
        lateRetirement = retireOrdinaryLeg(kj::mv(original.worker));
        co_return;
      }
      if (monotonicTimeMs() < expiresAt) {
        co_await server.clock().afterDelay(20 * kj::MILLISECONDS);
      } else {
        if (!deferred) {
          server.webSockets().recordHandoffDisposition("local-deferred-busy");
          deferred = true;
        }
        co_await relay->onHandoffProgress().exclusiveJoin(home.onHandoffProgress());
      }
    }
  }

  kj::Promise<void> completePeerHandoff(std::shared_ptr<PeerSocketHandoffAttempt> attempt) {
    auto& server = *slot->server;
    auto& sockets = server.webSockets();
    bool homeReleased = false, deferred = false, finished = false;
    auto finish = [&](std::string_view reason) {
      finished = true;
      sockets.recordHandoffDisposition(reason);
    };
    KJ_DEFER(if (!finished) sockets.recordHandoffDisposition("peer-client-ended"));
    while (true) {
      const bool afterWindow = monotonicTimeMs() >= attempt->expiresAt;
      if (relay.get() == nullptr || !relay->handoffLegsOpen()) {
        finish("peer-client-ended");
        co_return;
      }
      if (afterWindow ? !server.holdsSocketLease(slot->process->invocationId, slot->leaseGeneration)
                      : requestLeaseEnded(slot->requestLease)) {
        finish("peer-lease-ended");
        co_return;
      }
      const auto* member = server.member(attempt->node);
      if (member == nullptr || member->epoch != std::to_string(attempt->nodeEpoch) ||
          member->state != "active" || !attempt->sessionIsCurrent()) {
        finish("peer-session-ended");
        co_return;
      }
      if (attempt->binding != nullptr && !attempt->binding->handoffLegsOpen()) {
        finish("peer-binding-ended");
        co_return;
      }
      if (attempt->homeReady && attempt->binding != nullptr && relay->readyForPeerHandoff(*attempt->binding)) {
        if (!homeReleased) {
          // The original proof was matched before its deadline. Releasing this
          // same live home transport gets a bounded round trip of its own.
          const auto duration = SOCKET_HANDOFF_OFFER_LIFETIME;
          try {
            auto release = attempt->home.releaseHttpRequest().send();
            if (!(co_await server.clock().timeoutAfter(duration, kj::mv(release))).getAccepted()) {
              finish("peer-home-refused");
              co_return;
            }
          } catch (const kj::Exception&) {
            finish("peer-release-unavailable");
            co_return;
          }
          homeReleased = true;
          continue;
        }
        auto original = relay->releaseOriginalLegs();
        auto binding = attempt->binding->releaseOriginalLegs();
        binding.pendingClientRead.reset();
        auto direct = relay->splicePeerHandoff(original, binding, attempt->node, localIngressAt.has_value());
        attempt->committed = true;
        auto lifetime = std::make_shared<kj::Canceler>();
        auto transport = lifetime->wrap(direct->run());
        auto running = kj::mv(transport).attach(kj::mv(direct), kj::mv(attempt->session),
            std::shared_ptr(lifetime)).fork();
        sockets.keepManagedTransport(running.addBranch());
        keepManagedSocket(running.addBranch().catch_([](kj::Exception&&) {}), [lifetime = std::move(lifetime)] {
          lifetime->cancel(KJ_EXCEPTION(DISCONNECTED, "the upgraded peer WebSocket request ended"));
        });
        noteHandoff(localIngressAt ? "home-peer-committed" : "two-peers-committed");
        finished = true;
        lateRetirement = retireWebSocketLeg(server.clock(), kj::mv(original.worker), std::move(ordinaryHandoffProof))
            .then([&clock = server.clock(), socket = kj::mv(binding.client)]() mutable {
          return retireWebSocketLeg(clock, kj::mv(socket));
        }).then([this, attempt = std::move(attempt)] {
          if (attempt->retired.fulfiller->isWaiting()) attempt->retired.fulfiller->fulfill();
          allowOrdinaryHandoffSettlement();
        }).eagerlyEvaluate(nullptr);
        co_return;
      }
      if (monotonicTimeMs() < attempt->expiresAt) {
        co_await server.clock().afterDelay(10 * kj::MILLISECONDS);
      } else {
        if (!attempt->homeReady || attempt->binding == nullptr) {
          finish("peer-home-unready");
          co_return;
        }
        if (!deferred) {
          sockets.recordHandoffDisposition("peer-deferred-busy");
          deferred = true;
        }
        co_await relay->onHandoffProgress().exclusiveJoin(attempt->binding->onHandoffProgress());
      }
    }
  }

  void localTransportEnded() {
    if (localHandoffCommitted) {
      if (const auto* test = std::getenv("COWORKERD_DO_TEST_LIFECYCLE_DIR")) {
        auto gate = fs::path(test) / "hold-retired-socket-relay";
        std::error_code error;
        if (fs::exists(gate, error)) {
          std::cout << "[websocket-test] retired ordinary relay held" << std::endl;
          auto& server = *slot->server;
          server.webSockets().keepManagedTransport(server.clock().timeoutAfter(10 * kj::SECONDS,
              waitForSocketTestGate(server.clock(), std::move(gate))).catch_([](kj::Exception&&) {})
              .attach(kj::mv(relay)));
          return;
        }
      }
      relay = nullptr;
      return;
    }
    if (!localIngressAt) return;
    bool graceExpired = relay->expiredCloseGrace();
    // The relay drops the borrowed client socket here. Keep the native pipe
    // until its HTTP request settles so it can return after a normal close.
    settlingSocket = relay->releaseWorkerSocket();
    relay = nullptr;
    kj::downcast<LocalWebSocketResponse>(inner).endLocalWebSocket();
    auto& closed = KJ_ASSERT_NONNULL(localRelayClosed);
    if (closed.fulfiller->isWaiting()) closed.fulfiller->fulfill(kj::mv(graceExpired));
  }

  Response& inner;
  std::shared_ptr<AdmissionSlot> slot;
  std::optional<double> localIngressAt;
  double startedAt;
  bool started = false;
  uint sentStatus = 0;
  bool localHandoffCommitted = false, localSettlementTimedOut = false;
  std::string ordinaryHandoffProof;
  kj::Maybe<kj::PromiseFulfillerPair<bool>> localRelayClosed;
  std::shared_ptr<WebSocketRelay::ManagedInput> managedInput;
  kj::Maybe<kj::Promise<void>> forwardedManaged;
  std::shared_ptr<WebSocketRelay::ManagedInput> handoffHomeForRetirement;
  kj::Own<kj::WebSocket> settlingSocket;
  kj::Own<WebSocketRelay> relay;
  kj::Maybe<kj::ForkedPromise<void>> running;  // destroyed before the relayed response
  kj::Maybe<kj::Promise<void>> lateRetirement, lateHandoff;
};

// Keep the caller's upload promise on this side of the admission wrapper.
// A shortened Cap'n Proto pipe would expose a queued event's native rejection
// to the upload separately from the HTTP error response we send below.
class SqlAdmissionBody final: public kj::AsyncInputStream {
public:
  explicit SqlAdmissionBody(kj::AsyncInputStream& inner): inner(inner) {}
  kj::Promise<size_t> tryRead(void* buffer, size_t minBytes, size_t maxBytes) override {
    return inner.tryRead(buffer, minBytes, maxBytes);
  }
  kj::Maybe<uint64_t> tryGetLength() override { return inner.tryGetLength(); }
private:
  kj::AsyncInputStream& inner;
};

class AdmissionHttpService final: public kj::HttpService {
public:
  AdmissionHttpService(kj::Own<kj::HttpService> inner, std::shared_ptr<AdmissionSlot> slot,
      const kj::HttpHeaderTable& headers, std::optional<double> localIngressAt,
      coworkerd::ExecutionHttpCallbacks httpEvents)
      : inner(std::move(inner)), slot(std::move(slot)), headers(headers), localIngressAt(localIngressAt),
        httpEvents(std::move(httpEvents)) {}
  kj::Promise<void> request(kj::HttpMethod method, kj::StringPtr url, const kj::HttpHeaders& requestHeaders,
      kj::AsyncInputStream& body, Response& response) override {
    const bool upgrade = method == kj::HttpMethod::GET && requestHeaders.isWebSocket();
    auto finish = kj::defer([this, slot = slot, upgrade] {
      if (slot->durable && slot->server != nullptr) {
        if (auto gate = coworkerd::durableHttpReleaseGateForTest()) {
          coworkerd::holdDurableHttpReleaseForTest(slot->server->clock(), std::move(*gate), kj::mv(inner),
              [slot, completed = !upgrade ? httpEvents.requestFinished : std::function<void()>()] {
            if (completed) completed(); else slot->finish();
          });
          return;
        }
      }
      if (!upgrade && httpEvents.requestFinished) httpEvents.requestFinished();
      else slot->finish();
    });
    if (slot->peerIngressUpgrade.value_or(false) && !upgrade) {
      auto refused = slot->server->refusal("WEBSOCKET_UPGRADE_MISMATCH",
          "the forwarded HTTP request did not match its WebSocket upgrade intent", 400, true);
      refused.notExecuted = true;
      co_return co_await refuseBeforeDispatch(response, refused, "peerIngress");
    }
    // The executing peer and the Durable Object home can keep a relay after
    // this HTTP call. Check the current socket headroom before entering workerd.
    if (upgrade && slot->server != nullptr && (slot->durable || slot->peerIngressUpgrade.has_value())) {
      if (auto refused = slot->server->nodeDaemonMemoryRefusal(slot->root, true)) {
        co_return co_await refuseBeforeDispatch(response, *refused,
            slot->durable ? "durableWebSocket" : "peerIngress");
      }
    }
    // An ingress root's upgrade, or one to a Durable Object, may become a WebSocket connection relayed here.
    if (upgrade && (slot->root || slot->durable) && slot->server != nullptr) {
      if (slot->root && !slot->durable && slot->process) slot->server->markSocketHandoffParent(*slot);
      KJ_DEFER(slot->pendingUpgrade = nullptr);
      co_return co_await webSocketRequest(method, url, requestHeaders, body, response);
    }
    auto tracked = kj::heap<TrackingHttpResponse>(response, slot->timing, slot, httpEvents.responseStarted);
    auto started = monotonicTimeMs();
    std::string failure;
    std::string platformCode;
    bool answered = false;
    SqlAdmissionBody sqlBody(body);
    KJ_DEFER(if (!answered && slot->threadedSql) slot->process->sqlClientDisconnected());
    try {
      pathMark(slot->timing, "http-dispatch");
      auto request = inner->request(method, url, requestHeaders, slot->threadedSql ? sqlBody : body, *tracked);
      if (slot->requestLease && !slot->closeLeaseOnFinish) {
        request = kj::mv(request).exclusiveJoin(slot->requestLease->whenClosed().then([]() -> kj::Promise<void> {
          return KJ_EXCEPTION(DISCONNECTED, "caller lease ended during execution");
        }));
      }
      if (slot->process) request = kj::mv(request).exclusiveJoin(slot->process->onExit())
          .catch_([process = slot->process](kj::Exception&& error) -> kj::Promise<void> {
        return process->rejectAfterCrash(kj::mv(error));
      });
      co_await kj::mv(request).attach(std::move(finish));
      answered = true;
      phaseTiming("request-through-body", started, slot->process);
      pathMark(slot->timing, "workerd-end");
      if (slot->timing && slot->timing->kind == "binding") slot->timing->emit();
      // Only a call with an outcome to report (a Durable Object's [do] line) needs its limit code: limitCode() reads the
      // process's event pipe three times.
      report(tracked->status(), slot->outcome ? limitCode() : std::string());
      co_return;
    } catch (const kj::Exception& error) {
      answered = true;
      if (slot->process) slot->process->snapshotAfterFailure();
      if (tracked->hasStarted()) { report(tracked->status(), limitCode()); throw; }
      failure = error.getDescription().cStr();
      if (slot->process) platformCode = rpcFailureCode(error);
    }
    co_await refuse(*tracked, failure, platformCode);
  }
private:
  void report(uint status, const std::string& code) {
    if (httpEvents.outcome) httpEvents.outcome(status, code.c_str());
    else slot->report(status, code);
  }
  kj::Promise<void> refuseBeforeDispatch(Response& response, const InvocationRejection& refused,
      const char* source) {
    slot->decide(false);
    slot->report(refused.status, refused.code);
    slot->server->observeRefusal(refused, source);
    LeaseRejectionHttpService service(headers, refused.status, statusText(refused.status),
        refusalBody(refused, slot->deadline));
    co_await service.respond(response);
  }

  // An ingress root that asks for a WebSocket. Once the Worker answered 101 the connection is the response: when the request
  // toward workerd ends, its relay finishes the closing (1011 and a code for a request a limit ended), and the request here
  // ends normally after it, so that every node on the way keeps the connection until its close frames have passed.
  kj::Promise<void> webSocketRequest(kj::HttpMethod method, kj::StringPtr url, const kj::HttpHeaders& requestHeaders,
      kj::AsyncInputStream& body, Response& response) {
    auto tracked = kj::heap<ExecutionResponse>(response, slot, localIngressAt);
    kj::Maybe<kj::Exception> failed;
    std::string failure;
    try {
      pathMark(slot->timing, "http-dispatch");
      auto request = inner->request(method, url, requestHeaders, body, *tracked);
      if (slot->requestLease) {
        auto leaseEnd = slot->requestLease->whenClosed().then([response = tracked.get()]() -> kj::Promise<void> {
          if (response->upgraded()) return kj::NEVER_DONE;
          return KJ_EXCEPTION(DISCONNECTED, "caller lease ended during execution");
        });
        request = kj::mv(request).exclusiveJoin(kj::mv(leaseEnd));
      }
      if (slot->process) request = kj::mv(request).exclusiveJoin(slot->process->onExit())
          .catch_([process = slot->process](kj::Exception&& error) -> kj::Promise<void> {
        return process->rejectAfterCrash(kj::mv(error));
      });
      co_await tracked->allowLocalSettlement(kj::mv(request));
    } catch (const kj::Exception& error) {
      if (slot->process) slot->process->snapshotAfterFailure();
      failed = error.clone();
      failure = error.getDescription().cStr();
    }
    if (tracked->upgraded()) {
      if (tracked->nodeOwned()) inner = nullptr;
      co_await tracked->settled(kj::mv(failed));
      KJ_IF_SOME(socket, tracked->releaseForwardedHandoff()) {
        // The peer's HTTP response still anchors its WebSocket. Its
        // lifetime is now independent from the ordinary attempt.
        // Settle and drop the ordinary report producer before retaining the
        // peer socket; otherwise its reserved attempt bytes live until close.
        {
          auto completed = std::exchange(httpEvents, {});
          if (completed.requestFinished) completed.requestFinished();
        }
        tracked = nullptr;
        slot->memory = nullptr;
        slot->requestLease.reset();
        slot->process.reset();
        co_await kj::mv(socket);
      }
      co_return;
    }
    KJ_IF_SOME(error, failed) {
      if (tracked->hasStarted()) {
        report(tracked->status(), limitCode());
        kj::throwFatalException(kj::mv(error));
      }
      co_await refuse(*tracked, failure, slot->process ? rpcFailureCode(error) : "");
      co_return;
    }
    // An upgrade that receives an ordinary response has the same outcome
    // accounting as ordinary HTTP, including a body that fails after headers.
    report(tracked->status(), slot->outcome ? limitCode() : std::string());
  }
  // A failure before the response started: the code the call's limits or its process say.
  kj::Promise<void> refuse(kj::HttpService::Response& tracked, const std::string& failure,
      const std::string& platformCode = "") {
    auto result = executionFailureResponse(limitCode(), platformCode, failure,
        slot->threadedSql, slot->outboundPolicy);
    report(result.status, result.code);
    auto rejection = kj::heap<LeaseRejectionHttpService>(headers, result.status,
        statusText(result.status), rejectionJson(result.code, result.reason, 0));
    co_await rejection->respond(tracked);
  }
  // The limit that ended the call, if one did ("" otherwise).
  std::string limitCode() const {
    if (slot->process && slot->process->processMemoryPressure()) return "PROCESS_MEMORY_PRESSURE";
    if (slot->process && slot->process->memoryLimitExceeded()) return "MEMORY_LIMIT_EXCEEDED";
    if (slot->process && slot->process->cpuLimitExceeded()) return "CPU_LIMIT_EXCEEDED";
    return {};
  }
  kj::Own<kj::HttpService> inner;
  std::shared_ptr<AdmissionSlot> slot;
  const kj::HttpHeaderTable& headers;
  std::optional<double> localIngressAt;
  coworkerd::ExecutionHttpCallbacks httpEvents;
};
class AdmissionDispatcher final: public rpc::EventDispatcher::Server {
public:
  AdmissionDispatcher(rpc::EventDispatcher::Client inner, std::shared_ptr<AdmissionSlot> slot,
      capnp::HttpOverCapnpFactory& factory, const kj::HttpHeaderTable& headers,
      coworkerd::ExecutionHttpCallbacks httpEvents)
      : inner(std::move(inner)), slot(std::move(slot)), factory(factory), headers(headers),
        httpEvents(std::move(httpEvents)) {}
  kj::Promise<void> getHttpService(GetHttpServiceContext context) override {
    context.initResults().setHttp(factory.kjToCapnp(openHttpService()));
    // Resolution failures travel through the pipelined service and are classified there.
    return kj::READY_NOW;
  }
  kj::Own<kj::HttpService> openLocalRootHttp(std::optional<double> localUpgradeAt) {
    KJ_ASSERT(slot->root && !slot->durable);
    return openHttpService(localUpgradeAt);
  }
  // The same event as a JS RPC session: the slot is held for the session's life, as it is for a request's.
  kj::Promise<void> jsRpcSession(JsRpcSessionContext context) override {
    auto opened = inner.jsRpcSessionRequest(capnp::MessageSize{4, 0}).send();
    auto results = context.initResults(capnp::MessageSize{4, 2});
    results.setTopLevel(opened.getTopLevel());
    results.setSession(opened.getSession());
    return kj::READY_NOW;
  }
private:
  kj::Own<kj::HttpService> openHttpService(std::optional<double> localIngressAt = {}) {
    const auto started = monotonicTimeMs();
    pathMark(slot->timing, "http-service");
    auto call = inner.getHttpServiceRequest().send();
    // These opens each dispatch one HTTP event. The HTTP capability now owns
    // the invocation, including when the peer response outlives its worker.
    const bool forwardedRoot = slot->root && !slot->ingressNodeId.empty() &&
        slot->ingressNodeId != slot->server->placementConfig().serverId;
    if (localIngressAt || forwardedRoot || (slot->durable && slot->process && slot->process->threadedDurableRole())) {
      inner = nullptr;
    }
    kj::Maybe<kj::Function<void()>> onResponseComplete;
    if (slot->durable && slot->process && slot->process->threadedDurableRole() && !slot->threadedSql) {
      onResponseComplete = kj::Function<void()>([slot = slot] {
        slot->markDurableResponseComplete();
      });
    }
    auto service = kj::heap<AdmissionHttpService>(
        factory.capnpToKj(call.getHttp(), {}, kj::mv(onResponseComplete)), slot, headers, localIngressAt,
        std::exchange(httpEvents, {}));
    phaseTiming("in-flight-wrapper", started, slot->process);
    return service;
  }
  rpc::EventDispatcher::Client inner;
  std::shared_ptr<AdmissionSlot> slot;
  capnp::HttpOverCapnpFactory& factory;
  const kj::HttpHeaderTable& headers;
  coworkerd::ExecutionHttpCallbacks httpEvents;
};
rpc::EventDispatcher::Client trackAdmission(rpc::EventDispatcher::Client dispatcher,
    std::shared_ptr<AdmissionSlot> slot, capnp::HttpOverCapnpFactory& factory, const kj::HttpHeaderTable& headers,
    capnp::CapabilityServerSet<rpc::EventDispatcher>& localDispatchers, coworkerd::ExecutionHttpCallbacks httpEvents) {
  return localDispatchers.add(kj::heap<AdmissionDispatcher>(std::move(dispatcher), std::move(slot), factory, headers,
      std::move(httpEvents)));
}

kj::Own<kj::HttpService> ServerCore::openLocalRootHttp(rpc::EventDispatcher::Client& dispatcher,
    std::optional<double> localUpgradeAt) {
  // Both successful local placement paths return the admitted dispatcher directly.
  // Remote dispatchers, placement refusals and unresolved capabilities use the RPC bridge.
  KJ_IF_SOME(local, localDispatchers.tryGetLocalServerSync(dispatcher)) {
    return kj::downcast<AdmissionDispatcher>(local).openLocalRootHttp(localUpgradeAt);
  }
  return {};
}

struct RemoteInvocationData {
  std::string workerId;
  std::string versionId;
  std::string contentHash;
  std::string treeId;
  std::string parentInvocationId;
  double expiresAtMonotonicMs;
  uint16_t depth;
  uint8_t placementHops;
  bool alreadyPlaced;
  std::string originServerId;
  uint64_t callSequence;
  uint64_t orderSequence;
  SharedVersionPins pins;
  std::string definitionHash;
  bool ingressRoot = false;
  std::string ingressServerId;
  std::string entrypoint;
  NativeProps nativeProps;
  bool preferIdle = false;
  std::shared_ptr<coworkerd::RequestLease> requestLease;
  bool webSocketUpgrade = false;
};

using coworkerd::CallerLeaseServer;
using coworkerd::watchCallerLease;

// A request to a Durable Object sent to the owner of its shard (PeerServer.openObjectInvocation).
struct ObjectInvocationData {
  std::string workerId;
  DurableTarget target;
  // The shard's epoch the receiver is expected to hold (0: it is asked to take the shard), and the receiver's membership
  // epoch.
  uint64_t expectedEpoch = 0;
  uint64_t destinationEpoch = 0;
  // A stateless Worker's call: its child allocation in the caller's tree. None: an object's call (callerObjectId).
  std::optional<ChildAllocation> allocation;
  std::string callerNamespaceId, callerObjectId;
};

class PeerSocketHandoffReceipt final: public rpc::PeerSocketHandoff::Server {
public:
  PeerSocketHandoffReceipt(ServerCore& server, std::string nonce, SocketHandoffParent parent,
      std::string node, uint64_t nodeEpoch, const DurableTarget& target, std::string definitionIdentity,
      const std::shared_ptr<PeerSocketHandoffAttempt>& attempt)
      : server(server), nonce(std::move(nonce)), parent(std::move(parent)), node(std::move(node)),
        nodeEpoch(nodeEpoch), namespaceId(target.namespaceId), objectId(target.objectId),
        shardEpoch(target.shardEpoch), dataEpoch(target.dataEpoch), definitionIdentity(std::move(definitionIdentity)),
        attempt(attempt) {}

  kj::Promise<void> acknowledge(AcknowledgeContext context) override {
    auto params = context.getParams();
    auto home = params.getHome();
    auto authority = home.getAuthority();
    const auto definition = home.getDefinition();
    const auto identity = std::string_view(definition.begin(), definition.size());
    const bool matchesDefinition = definitionIdentity.ends_with(':')
        ? identity.size() == definitionIdentity.size() + SHA256_DIGEST_LENGTH * 2 && identity.starts_with(definitionIdentity)
        : identity == definitionIdentity;
    const auto* member = server.member(node);
    if (member == nullptr || member->epoch != std::to_string(nodeEpoch) || member->state != "active" ||
        params.getNonce() != nonce.c_str() || home.getNodeId() != node.c_str() || home.getNodeEpoch() != nodeEpoch ||
        home.getNamespaceId() != namespaceId.c_str() || home.getObjectId() != objectId.c_str() ||
        !matchesDefinition || home.getFacet() > UINT16_MAX || authority.getGeneration() == 0 ||
        authority.getSocketId() != authority.getInvocationId() || !safeName(authority.getInvocationId().cStr()) ||
        authority.getShardEpoch() == 0 || authority.getDataEpoch() == 0 ||
        (shardEpoch != 0 && authority.getShardEpoch() != shardEpoch) ||
        (dataEpoch != 0 && authority.getDataEpoch() != dataEpoch) || !server.liveSocketHandoffParent(parent)) {
      return kj::READY_NOW;
    }
    const auto current = attempt.lock();
    if (!current || !current->sessionIsCurrent()) {
      server.webSockets().recordHandoffDisposition("peer-session-fenced");
      return kj::READY_NOW;
    }
    kj::Maybe<rpc::PeerSocketHandoffTransport::Client> transport;
    if (home.hasTransport()) transport = home.getTransport();
    server.webSockets().acknowledgePeerHandoffHome(nonce, kj::mv(transport));
    return kj::READY_NOW;
  }

private:
  ServerCore& server;
  const std::string nonce;
  const SocketHandoffParent parent;
  const std::string node;
  const uint64_t nodeEpoch;
  const std::string namespaceId, objectId;
  const uint64_t shardEpoch, dataEpoch;
  const std::string definitionIdentity;
  const std::weak_ptr<PeerSocketHandoffAttempt> attempt;
};

class PeerConnection final {
public:
  PeerConnection(
      uint64_t generation,
      double openedAtMs,
      std::unique_ptr<coworkerd::InvocationSocketCredit> socketCredit,
      kj::Own<kj::NetworkAddress> address,
      kj::Own<kj::HttpClient> connector,
      kj::Own<kj::AsyncIoStream> stream,
      kj::Own<coworkerd::CoarseTwoPartyClient> rpcSystem,
      rpc::PeerServer::Client peer,
      const coworkerd::PeerAuth& auth)
      : generation(generation),
        openedAt(openedAtMs),
        socketCredit(std::move(socketCredit)),
        address(std::move(address)),
        connector(std::move(connector)),
        stream(std::move(stream)),
        rpcSystem(std::move(rpcSystem)),
        peer(std::move(peer)),
        handoffSession(std::make_shared<const PeerSocketHandoffSession>(auth)) {}

  rpc::PeerServer::Client& client() {
    return peer;
  }
  double openedAtMs() const { return openedAt; }
  void setOwnerTailSupport(bool supported) { ownerTailSupport = supported; }
  bool supportsOwnerTail() const { return ownerTailSupport; }
  void setPeerCapabilities(coworkerd::PeerCapabilities bits) { peerCapabilities = bits; }
  coworkerd::PeerCapabilities negotiatedPeerCapabilities() const { return peerCapabilities; }

  void watchDisconnect(coworkerd::PeerLivenessClock& clock, kj::Function<void()> observed) {
    auto keepalive = coworkerd::runPeerKeepalive(clock, [this]() {
      return peer.keepAliveRequest().send().ignoreResult();
    });
    disconnectWatch = rpcSystem->onDisconnect().exclusiveJoin(kj::mv(keepalive)).catch_([this](kj::Exception&&) {
      // An unresponsive peer can still have a seemingly open TCP stream.
      kj::runCatchingExceptions([this]() { stream->abortRead(); });
      kj::runCatchingExceptions([this]() { stream->shutdownWrite(); });
    }).then(
        [this, observed = kj::mv(observed)]() mutable {
      if (markDisconnected()) observed();
    }).eagerlyEvaluate(nullptr);
  }

  bool isDisconnected() const {
    return disconnected;
  }

  bool markDisconnected() {
    if (disconnected) return false;
    disconnected = true;
    fenceSocketHandoffs();
    return true;
  }
  bool markTailFailed() { return !std::exchange(tailFailed, true); }
  bool canFetchTails() const { return !disconnected && !tailFailed; }

  uint64_t getGeneration() const {
    return generation;
  }
  std::weak_ptr<const PeerSocketHandoffSession> socketHandoffSession() const { return handoffSession; }
  // An older peer session can finish its existing HTTP and WebSocket work.
  // It can no longer authorize a new handoff on that transport.
  void fenceSocketHandoffs() { handoffSession.reset(); }

private:
  uint64_t generation;
  double openedAt = 0;
  std::unique_ptr<coworkerd::InvocationSocketCredit> socketCredit;
  kj::Own<kj::NetworkAddress> address;
  kj::Own<kj::HttpClient> connector;
  kj::Own<kj::AsyncIoStream> stream;
  kj::Own<coworkerd::CoarseTwoPartyClient> rpcSystem;
  rpc::PeerServer::Client peer;
  std::shared_ptr<const PeerSocketHandoffSession> handoffSession;
  bool disconnected = false;
  bool tailFailed = false;
  bool ownerTailSupport = false;
  coworkerd::PeerCapabilities peerCapabilities = 0;
  kj::Promise<void> disconnectWatch = kj::READY_NOW;
};

class PeerBindingHttpResponse final: public capnp::HttpOverCapnpFactory::WebSocketReceiver {
public:
  PeerBindingHttpResponse(Response& response, ServerCore& server, kj::Rc<PeerConnection> connection,
      std::shared_ptr<PeerSocketHandoffAttempt> attempt)
      : tracked(response), server(server), connection(kj::mv(connection)), attempt(std::move(attempt)) {}
  ~PeerBindingHttpResponse() noexcept(false) {
    if (attempt && attempt->binding == relay.get()) attempt->binding = nullptr;
  }
  kj::Own<kj::AsyncOutputStream> send(uint status, kj::StringPtr text, const kj::HttpHeaders& headers,
      kj::Maybe<uint64_t> expected) override {
    return tracked.send(status, text, headers, expected);
  }
  kj::Own<kj::WebSocket> acceptWebSocket(const kj::HttpHeaders& headers) override {
    return tracked.acceptWebSocket(headers);
  }
  bool retainsWebSocket(const kj::HttpHeaders& headers) override {
    if (!attempt || attempt->binding != nullptr || monotonicTimeMs() >= attempt->expiresAt ||
        !attempt->sessionIsCurrent()) return false;
    const auto marker = headerValue(headers, MANAGED_SOCKET_HEADER);
    return marker.starts_with(SOCKET_HANDOFF_PREFIX) &&
        std::string_view(marker).substr(SOCKET_HANDOFF_PREFIX.size()) == attempt->nonce;
  }
  void takeWebSocket(const kj::HttpHeaders& headers, kj::Own<kj::WebSocket> home) override {
    auto native = tracked.acceptWebSocket(headers);
    relay = kj::heap<WebSocketRelay>(server.webSockets(), server.clock(), WebSocketRegistry::Role::INGRESS,
        WebSocketRelay::Identity{}, kj::mv(native), kj::mv(home),
        WebSocketRelay::Hooks{.propagateAbruptClose = true}, false);
    relay->awaitPeerBindingHandoff();
    attempt->session = kj::heap(connection.addRef());
    attempt->binding = relay.get();
    running = relay->run().eagerlyEvaluate(nullptr);
    attempt->readiness.notify();
  }
  bool hasStarted() const { return tracked.hasStarted(); }
  kj::Promise<void> settled() {
    KJ_IF_SOME(bridge, running) {
      co_await kj::mv(bridge);
      if (attempt->committed) co_await kj::mv(attempt->retired.promise);
    }
  }

private:
  TrackingHttpResponse tracked;
  ServerCore& server;
  kj::Rc<PeerConnection> connection;
  std::shared_ptr<PeerSocketHandoffAttempt> attempt;
  kj::Own<WebSocketRelay> relay;
  kj::Maybe<kj::Promise<void>> running;
};

class AttachedHttpService final: public kj::HttpService {
public:
  AttachedHttpService(
      kj::Own<kj::HttpService> inner,
      kj::Rc<PeerConnection> connection,
      const kj::HttpHeaderTable& headerTable,
      std::string targetServerId,
      double expiresAtMonotonicMs, ServerCore* server = nullptr,
      std::shared_ptr<PeerSocketHandoffAttempt> attempt = {})
      : inner(std::move(inner)), connection(std::move(connection)),
        headerTable(headerTable), targetServerId(std::move(targetServerId)),
        expiresAtMonotonicMs(expiresAtMonotonicMs), server(server), attempt(std::move(attempt)) {}

  kj::Promise<void> request(
      kj::HttpMethod method,
      kj::StringPtr url,
      const kj::HttpHeaders& headers,
      kj::AsyncInputStream& requestBody,
      Response& response) override {
    if (attempt && method == kj::HttpMethod::GET && headers.isWebSocket()) {
      return requestWithHandoff(method, url, headers, requestBody, response);
    }
    auto tracked = kj::heap<TrackingHttpResponse>(response);
    auto request = kj::evalNow([&]() {
      return inner->request(method, url, headers, requestBody, *tracked);
    });
    return request.catch_([this, ptr = tracked.get()](kj::Exception&& error)
        -> kj::Promise<void> {
      if (ptr->hasStarted()) return std::move(error);
      return rejectUncertain(*ptr, error);
    }).attach(std::move(tracked), connection.addRef());
  }

private:
  kj::Promise<void> requestWithHandoff(kj::HttpMethod method, kj::StringPtr url, const kj::HttpHeaders& headers,
      kj::AsyncInputStream& body, Response& response) {
    PeerBindingHttpResponse tracked(response, *server, connection.addRef(), attempt);
    kj::Maybe<kj::Exception> failure;
    try {
      co_await inner->request(method, url, headers, body, tracked);
    } catch (const kj::Exception& error) {
      if (tracked.hasStarted()) throw;
      failure = error.clone();
    }
    KJ_IF_SOME(error, failure) {
      co_return co_await rejectUncertain(tracked, error);
    }
    // The home can retire its HTTP request while this response still has the
    // native Binding leg. Keep it through fallback or through retirement.
    co_await tracked.settled();
  }
  kj::Promise<void> rejectUncertain(Response& response, const kj::Exception& error) {
    auto reason = "peer request result uncertain node=" + targetServerId +
        " detail=" + error.getDescription().cStr();
    std::cerr << "[server] RESULT_UNCERTAIN: " << cleanReason(reason) << std::endl;
    auto rejection = kj::heap<LeaseRejectionHttpService>(headerTable, 503, "Service Unavailable",
        rejectionJson("RESULT_UNCERTAIN", reason, expiresAtMonotonicMs));
    return rejection->respond(response).attach(std::move(rejection));
  }
  kj::Own<kj::HttpService> inner;
  kj::Rc<PeerConnection> connection;
  const kj::HttpHeaderTable& headerTable;
  std::string targetServerId;
  double expiresAtMonotonicMs;
  ServerCore* server;
  std::shared_ptr<PeerSocketHandoffAttempt> attempt;
};

// A capability of another node with this node's peer session attached: the session is held for as long as the
// capability is, as it is for a request relayed over it (AttachedHttpService). Every call is sent on as it arrived.
class AttachedCapability final: public rpc::JsRpcTarget::Server {
public:
  AttachedCapability(capnp::Capability::Client inner, kj::Rc<PeerConnection> connection)
      : inner(kj::mv(inner)), connection(kj::mv(connection)) {}

  DispatchCallResult dispatchCall(uint64_t interfaceId, uint16_t methodId,
      capnp::CallContext<capnp::AnyPointer, capnp::AnyPointer> context) override {
    auto request = inner.typelessRequest(interfaceId, methodId, context.getParams().targetSize(), {});
    request.set(context.getParams());
    context.releaseParams();
    return {context.tailCall(kj::mv(request)), false, true};
  }

private:
  capnp::Capability::Client inner;
  kj::Rc<PeerConnection> connection;
};

class PeerProxyEventDispatcher final: public rpc::EventDispatcher::Server {
public:
  PeerProxyEventDispatcher(
      rpc::EventDispatcher::Client remote,
      kj::Rc<PeerConnection> connection,
      capnp::HttpOverCapnpFactory& factory,
      const kj::HttpHeaderTable& headerTable,
      std::string targetServerId,
      double expiresAtMonotonicMs, ServerCore* server = nullptr,
      std::shared_ptr<PeerSocketHandoffAttempt> attempt = {})
      : remote(std::move(remote)),
        connection(std::move(connection)),
        factory(factory), headerTable(headerTable),
        targetServerId(std::move(targetServerId)), expiresAtMonotonicMs(expiresAtMonotonicMs),
        server(server), attempt(std::move(attempt)) {}

  kj::Own<kj::HttpService> openHttpService() {
    auto response = remote.getHttpServiceRequest().send();
    return kj::heap<AttachedHttpService>(factory.capnpToKj(response.getHttp()),
        connection.addRef(), headerTable, targetServerId, expiresAtMonotonicMs, server, attempt);
  }

  kj::Promise<void> getHttpService(GetHttpServiceContext context) override {
    context.initResults(capnp::MessageSize{4, 1}).setHttp(factory.kjToCapnp(openHttpService()));
    // The pipelined HTTP capability carries resolution failures into the service
    // wrapper, where pre-header failures can be classified as uncertain.
    return kj::READY_NOW;
  }

  // A method call placed on another node: the session is opened there and its capabilities are proxied over this
  // peer session, which is held for as long as they are. Nothing of the call is read here.
  kj::Promise<void> jsRpcSession(JsRpcSessionContext context) override {
    auto opened = remote.jsRpcSessionRequest(capnp::MessageSize{4, 0}).send();
    auto results = context.initResults(capnp::MessageSize{4, 2});
    results.setTopLevel(kj::heap<AttachedCapability>(opened.getTopLevel(), connection.addRef()));
    results.setSession(opened.getSession());
    return kj::READY_NOW;
  }

private:
  rpc::EventDispatcher::Client remote;
  kj::Rc<PeerConnection> connection;
  capnp::HttpOverCapnpFactory& factory;
  const kj::HttpHeaderTable& headerTable;
  std::string targetServerId;
  double expiresAtMonotonicMs;
  ServerCore* server;
  std::shared_ptr<PeerSocketHandoffAttempt> attempt;
};

class PeerForwarder final {
public:
  coworkerd::RpcMessageCounts& messageCounts() { return rpcMessages; }
  coworkerd::PeerLivenessClock& livenessClock() { return peerClock; }
  void setExtraMessageCounts(std::function<std::pair<uint64_t, uint64_t>()> callback) {
    extraMessageCounts = std::move(callback);
  }
  void countPeerUnavailable(const std::string& targetServerId) {
    ++peerStates[targetServerId].peerUnavailableResponses;
  }
  std::string messageCountsJson() const {
    const auto extra = extraMessageCounts ? extraMessageCounts() : std::pair<uint64_t, uint64_t>{0, 0};
    return "{\"sent\":" + std::to_string(rpcMessages.sent + extra.first) + ",\"received\":" +
        std::to_string(rpcMessages.received + extra.second) + "}";
  }

  PeerForwarder(
      ServerCore& server,
      kj::Network& network,
      kj::Timer& timer,
      const kj::HttpHeaderTable& headerTable,
      capnp::HttpOverCapnpFactory& factory,
      coworkerd::PeerAuth& peerAuth, coworkerd::PeerCapabilities advertisedCapabilities,
      std::shared_ptr<coworkerd::InvocationSocketBudget> invocationSockets = {})
      : server(server),
        network(network),
        timer(timer),
        headerTable(headerTable),
        factory(factory),
        peerAuth(peerAuth), advertisedCapabilities(advertisedCapabilities),
        invocationSockets(std::move(invocationSockets)) {}

  coworkerd::PeerCapabilities localPeerCapabilities() const { return advertisedCapabilities; }

  std::string stateJson() const {
    std::ostringstream output;
    output << "{";
    size_t index = 0;
    for (const auto& [serverId, state] : peerStates) {
      if (index++ > 0) output << ',';
      bool connected = false;
      bool connecting = false;
      KJ_IF_SOME(connection, state.connection) {
        connected = !connection->isDisconnected();
      }
      KJ_IF_SOME(_promise, state.connecting) {
        connecting = !state.connectingSettled;
      }
      output << "\"" << jsonEscape(serverId) << "\":{";
      output << "\"connected\":" << (connected ? "true" : "false")
             << ",\"connecting\":" << (connecting ? "true" : "false")
             << ",\"connectAttempts\":" << state.connectAttempts
             << ",\"successfulConnections\":" << state.successfulConnections
             << ",\"disconnects\":" << state.disconnects
             << ",\"peerUnavailableResponses\":" << state.peerUnavailableResponses
             << "}";
    }
    output << "}";
    return output.str();
  }

  std::string connectBudgetJson() const {
    return "{\"active\":" + std::to_string(peerConnects.active()) +
        ",\"peak\":" + std::to_string(peerConnects.peakActive()) +
        ",\"attempts\":" + std::to_string(peerConnects.started()) + "}";
  }

  rpc::EventDispatcher::Client open(const std::string& targetServerId, RemoteInvocationData invocation) {
    const auto deadline = invocation.expiresAtMonotonicMs;
    auto promise = openStatic(targetServerId, std::move(invocation)).then(
        [this, deadline, targetServerId](InvocationAttempt&& result) -> rpc::EventDispatcher::Client {
      server.observeStaticAttempt(targetServerId, result.failure);
      if (!result.failure) return std::move(result.dispatcher);
      return rejectedDispatcher(factory, headerTable, *result.failure, deadline);
    });
    return rpc::EventDispatcher::Client(std::move(promise));
  }

  kj::Promise<InvocationAttempt> openStatic(std::string target, RemoteInvocationData invocation) {
    co_return co_await tryOpen(target, invocation);
  }

  kj::Own<kj::HttpService> openForwardedUpgrade(rpc::EventDispatcher::Client& dispatcher) {
    // Only an accepted ingress root from this peer forwarder can skip the local adapter.
    KJ_IF_SOME(proxy, ingressDispatchers.tryGetLocalServerSync(dispatcher)) {
      return kj::downcast<PeerProxyEventDispatcher>(proxy).openHttpService();
    }
    return {};
  }

public:
  kj::Promise<InvocationAttempt> tryOpen(std::string targetServerId, RemoteInvocationData invocation) {
    const auto& config = server.placementConfig();
    auto peer = server.member(targetServerId);
    if (peer == nullptr) {
      auto reason = ("target is " + coworkerd::reasons::NOT_IN_MEMBERSHIP + ": node=") + targetServerId;
      server.rejectPeerUnavailable(reason);
      co_return InvocationAttempt{nullptr, server.refusal("PEER_UNAVAILABLE", reason), true};
    }
    const auto identity = peer->address + "#" + peer->epoch;
    const auto address = peer->address;
    const auto epoch = peer->epoch;
    const auto deadline = invocation.expiresAtMonotonicMs;
    const auto attemptStartedAtMs = monotonicTimeMs();
    if (remainingLeaseMs(deadline) == 0) {
      server.rejectExpiredLease("lease expired before forwarding");
      co_return InvocationAttempt{nullptr, server.refusal("LEASE_EXPIRED", "lease expired before forwarding", 410), true};
    }
    kj::Maybe<kj::Rc<PeerConnection>> connected;
    try {
      connected = co_await getConnection(targetServerId, address, identity, config.peerTimeoutMs);
    } catch (const kj::Exception& error) {
      auto reason = "peer unavailable node=" + targetServerId + " detail=" + error.getDescription().cStr();
      server.rejectPeerUnavailable(reason);
      ++peerStates[targetServerId].peerUnavailableResponses;
      co_return InvocationAttempt{nullptr, server.refusal("PEER_UNAVAILABLE", reason), true, true,
          attemptStartedAtMs, 0, identity};
    }
    auto connection = KJ_ASSERT_NONNULL(connected).addRef();
    const auto sessionOpenedAtMs = connection->openedAtMs();
    auto current = server.member(targetServerId);
    // A watch update may observe re-registration while the connection opens.
    // Keep the captured epoch; the receiver knows whether this instance held it.
    if (current == nullptr || current->address != address) {
      auto reason = ("target is " + coworkerd::reasons::NOT_IN_MEMBERSHIP + " or its address changed before dispatch: node=") + targetServerId;
      server.rejectPeerUnavailable(reason);
      co_return InvocationAttempt{nullptr, server.refusal("PEER_UNAVAILABLE", reason), true};
    }
    auto request = connection->client().openInvocationRequest();
    auto remote = request.initInvocation();
    remote.setWorkerId(invocation.workerId.c_str()); remote.setVersionId(invocation.versionId.c_str());
    remote.setContentHash(invocation.contentHash.c_str()); remote.setDefinitionHash(invocation.definitionHash.c_str());
    remote.setTreeId(invocation.treeId.c_str()); remote.setParentInvocationId(invocation.parentInvocationId.c_str());
    remote.setDepth(invocation.depth); remote.setPlacementHops(invocation.placementHops);
    remote.setAlreadyPlaced(invocation.alreadyPlaced); remote.setOriginServerId(invocation.originServerId.c_str());
    remote.setIngressRoot(invocation.ingressRoot); remote.setIngressServerId(invocation.ingressServerId.c_str());
    remote.setPreferIdle(invocation.preferIdle);
    remote.setWebSocketUpgrade(invocation.webSocketUpgrade);
    remote.setEntrypoint(invocation.entrypoint.c_str());
    if (invocation.requestLease) {
      remote.setCallerLease(kj::heap<CallerLeaseServer>(invocation.requestLease));
      remote.initCallerLeaseState();
    }
    if (invocation.nativeProps) remote.getCoworkerdProps().set(invocation.nativeProps->getRoot<capnp::AnyPointer>());
    remote.setCallSequence(invocation.callSequence); remote.setOrderSequence(invocation.orderSequence);
    remote.setDestinationEpoch(epoch.c_str());
    auto pins = remote.initVersionPins(invocation.pins->size()); size_t index = 0;
    for (const auto& [worker, pin] : *invocation.pins) {
      pins[index].setWorkerId(pin.workerId.c_str()); pins[index].setVersionId(pin.versionId.c_str());
      pins[index].setContentHash(pin.contentHash.c_str()); pins[index++].setDefinitionHash(pin.definitionHash.c_str());
    }
    server.observeRemoteInvocationSize(remote.asReader().totalSize().wordCount * sizeof(capnp::word), invocation.pins->size());
    // Sample after building the message. Emit the diagnostic only once the peer
    // result arrives, so synchronous log flushing is not part of the wire delay.
    const auto remainingCapturedAtMonotonicMs = monotonicTimeMs();
    const auto remaining = std::max(0.0, deadline - remainingCapturedAtMonotonicMs);
    if (remaining == 0 || requestLeaseEnded(invocation.requestLease)) {
      server.rejectExpiredLease("lease expired before forwarding");
      co_return InvocationAttempt{nullptr, server.refusal("LEASE_EXPIRED", "lease expired before forwarding", 410), true};
    }
    remote.setRemainingMs(remaining);
    auto recordSend = [&] {
      std::cout << "[peer-send] {\"nodeId\":\"" << targetServerId << "\",\"treeId\":\"" << invocation.treeId
                << "\",\"remainingMs\":" << std::setprecision(17) << remaining
                << ",\"capturedAtMonotonicMs\":" << remainingCapturedAtMonotonicMs
                << ",\"expiresAtMonotonicMs\":" << deadline
                << ",\"ingressRoot\":" << (invocation.ingressRoot ? "true" : "false")
                << ",\"observedAtUnixMs\":" << wallTimeMsForTest() << "}" << std::endl;
    };
    try {
      // No capability is exposed to workerd until this explicit result arrives.
      auto started = monotonicTimeMs();
      if (invocation.requestLease) coworkerd::writeCallerLeaseState(timer,
          coworkerd::snapshotCallerLease(timer, *invocation.requestLease), remote.getCallerLeaseState());
      auto response = co_await timer.timeoutAfter(config.peerTimeoutMs * kj::MILLISECONDS, request.send());
      recordSend();
      phaseTiming("peer-open-response", started);
      auto result = response.getResult();
      if (result.isRejected()) {
        auto refused = readRefusal(result.getRejected());
        const bool retry = rerouteAfter(refused);
        co_return InvocationAttempt{nullptr, std::move(refused), retry, false,
            attemptStartedAtMs, sessionOpenedAtMs, identity};
      }
      auto proxy = kj::heap<PeerProxyEventDispatcher>(
          result.getAccepted(), connection.addRef(), factory, headerTable, targetServerId, deadline);
      auto dispatcher = invocation.ingressRoot ? ingressDispatchers.add(kj::mv(proxy))
                                              : rpc::EventDispatcher::Client(kj::mv(proxy));
      co_return InvocationAttempt{kj::mv(dispatcher), std::nullopt, false};
    } catch (const kj::Exception& error) {
      recordSend();
      markConnectionDisconnected(targetServerId, connection);
      auto reason = "peer open result uncertain node=" + targetServerId + " detail=" + error.getDescription().cStr();
      std::cerr << "[server] RESULT_UNCERTAIN: " << cleanReason(reason) << std::endl;
      // Once openInvocation has been sent, transport failure is never proof of non-execution.
      co_return InvocationAttempt{nullptr, server.refusal("RESULT_UNCERTAIN", reason), false};
    }
  }

  // Open a route to the shard owner. The first operation on the accepted
  // dispatcher is the point after which the object may have executed.
  struct PeerOffer {
    std::shared_ptr<PeerSocketHandoffAttempt> attempt;
    rpc::PeerSocketHandoff::Client receipt;
  };
  std::optional<PeerOffer> offerPeerSocket(const std::string& node, const ObjectInvocationData& invocation,
      const VersionDefinition& version, PeerConnection* connection = nullptr) {
    const auto& target = invocation.target;
    if (!invocation.allocation || target.isDatabase() || target.alarmAtUnixMs || !invocation.destinationEpoch ||
        !(advertisedCapabilities & coworkerd::PEER_SOCKET_HANDOFF)) return {};
    auto parent = server.socketHandoffParent(*invocation.allocation);
    if (!parent) return {};
    auto& sockets = server.webSockets();
    auto candidate = std::make_shared<PeerSocketHandoffAttempt>();
    candidate->node = node;
    candidate->nodeEpoch = invocation.destinationEpoch;
    auto nonce = sockets.offerHandoff(*parent, candidate);
    if (nonce.empty()) return {};
    if (connection) {
      candidate->peerSession = connection->socketHandoffSession();
    } else {
      candidate->auth = &peerAuth;
      candidate->loopOffer = std::make_shared<coworkerd::RemoteSocketOffer>(nonce);
      candidate->loopOffer->splice = std::make_shared<coworkerd::WebSocketPeerSplice>();
    }
    auto definition = version.definitionHash + ":";
    if (target.platformClass) {
      const auto limits = server.namedLimits(version.workerId);
      definition = coworkerd::platformCopyKey(coworkerd::tenantOf(version.workerId),
          target.platformClass->definition, version, std::min(limits.cpuMs, 30000u), limits.memoryMiB);
    }
    rpc::PeerSocketHandoff::Client receipt = kj::heap<PeerSocketHandoffReceipt>(server, nonce, std::move(*parent),
        node, invocation.destinationEpoch, target, std::move(definition), candidate);
    sockets.keepManagedTransport(timer.afterDelay(SOCKET_HANDOFF_OFFER_LIFETIME)
        .then([&sockets, nonce = std::move(nonce)]() { sockets.expireHandoff(nonce); }));
    return PeerOffer{std::move(candidate), kj::mv(receipt)};
  }

  kj::Promise<InvocationAttempt> tryOpenObject(std::string targetServerId, ObjectInvocationData invocation,
      const VersionDefinition& version, std::string address = {}) {
    const auto& config = server.placementConfig();
    if (address.empty()) {
      auto peer = server.member(targetServerId);
      if (peer == nullptr) {
        auto reason = ("the owner of the object's shard is " + coworkerd::reasons::NOT_IN_MEMBERSHIP + ": node=") + targetServerId;
        server.rejectPeerUnavailable(reason);
        co_return InvocationAttempt{nullptr, server.refusal("PEER_UNAVAILABLE", reason), true};
      }
      address = peer->address;
    }
    const auto identity = address + "#" + std::to_string(invocation.destinationEpoch);
    const auto deadline = invocation.allocation ? invocation.allocation->expiresAtMonotonicMs : server.rootDeadline();
    const auto attemptStartedAtMs = monotonicTimeMs();
    if (remainingLeaseMs(deadline) == 0) {
      server.rejectExpiredLease("lease expired before forwarding");
      co_return InvocationAttempt{nullptr, server.refusal("LEASE_EXPIRED", "lease expired before forwarding", 410), true};
    }
    kj::Maybe<kj::Rc<PeerConnection>> connected;
    try {
      connected = co_await getConnection(targetServerId, address, identity, config.peerTimeoutMs);
    } catch (const kj::Exception& error) {
      auto reason = "peer unavailable node=" + targetServerId + " detail=" + error.getDescription().cStr();
      server.rejectPeerUnavailable(reason);
      ++peerStates[targetServerId].peerUnavailableResponses;
      co_return InvocationAttempt{nullptr, server.refusal("PEER_UNAVAILABLE", reason), true, true,
          attemptStartedAtMs, 0, identity};
    }
    auto connection = KJ_ASSERT_NONNULL(connected).addRef();
    const auto sessionOpenedAtMs = connection->openedAtMs();
    auto request = connection->client().openObjectInvocationRequest();
    auto remote = request.initInvocation();
    const auto& target = invocation.target;
    remote.setWorkerId(invocation.workerId.c_str());
    remote.setNamespaceId(target.namespaceId.c_str());
    remote.setClassName(target.className.c_str());
    remote.setObjectId(target.objectId.c_str());
    if (const auto& name = target.actorName) remote.setActorName(kj::StringPtr(name->c_str(), name->size()));
    remote.setShard(target.shard);
    remote.setShardEpoch(invocation.expectedEpoch);
    remote.setHops(target.hops);
    remote.setDestinationEpoch(std::to_string(invocation.destinationEpoch).c_str());
    remote.setOriginServerId(config.serverId.c_str());
    std::shared_ptr<PeerSocketHandoffAttempt> handoff;
    if (invocation.allocation) {
      const auto& allocation = *invocation.allocation;
      remote.setTreeId(allocation.treeId.c_str());
      remote.setParentInvocationId(allocation.parentInvocationId.c_str());
      remote.setDepth(allocation.depth);
      remote.setCallSequence(allocation.callSequence);
      remote.setOrderSequence(allocation.orderSequence);
      remote.setIngressServerId(allocation.ingressServerId.c_str());
      if (allocation.requestLease) remote.setCallerLease(coworkerd::newObjectCallerLease(timer, allocation.requestLease));
      if (connection->negotiatedPeerCapabilities() & coworkerd::PEER_SOCKET_HANDOFF) {
        if (auto offer = offerPeerSocket(targetServerId, invocation, version, connection.get())) {
          remote.setSocketHandoffNonce(offer->attempt->nonce.c_str());
          remote.setSocketHandoff(kj::mv(offer->receipt));
          handoff = std::move(offer->attempt);
        }
      }
    } else {
      remote.setCallerNamespaceId(invocation.callerNamespaceId.c_str());
      remote.setCallerObjectId(invocation.callerObjectId.c_str());
      remote.setIngressServerId(config.serverId.c_str());
    }
    // A database's object, and the firing of an object's alarm, whoever the caller is.
    remote.setDatabase(target.database.c_str());
    remote.setAlarmAtUnixMs(target.alarmAtUnixMs);
    remote.setAlarmRetryCount(target.alarmRetryCount);
    remote.setAlarmFacetId(target.alarmFacetId);
    // A build with the original platform loader can reject a database hint. Its own database mapping needs
    // only the stable namespace and object identifiers already on the wire.
    if (target.platformClass && !target.isDatabase()) {
      remote.setPlatformDefinition(target.platformClass->definition.c_str());
      remote.setPlatformClass(target.platformClass->name.c_str());
    }
    const auto remaining = std::max(0.0, deadline - monotonicTimeMs());
    if (remaining == 0 || (invocation.allocation && requestLeaseEnded(invocation.allocation->requestLease))) {
      server.rejectExpiredLease("lease expired before forwarding");
      co_return InvocationAttempt{nullptr, server.refusal("LEASE_EXPIRED", "lease expired before forwarding", 410), true};
    }
    remote.setRemainingMs(remaining);
    if (target.sqlDeadline)
      remote.setSqlRemainingMs(std::max(0.0, *target.sqlDeadline - monotonicTimeMs()));
    try {
      // No capability is exposed to workerd until this explicit result arrives.
      if (invocation.allocation && invocation.allocation->requestLease) coworkerd::writeCallerLeaseState(timer,
          coworkerd::snapshotCallerLease(timer, *invocation.allocation->requestLease), remote.initCallerLeaseState());
      auto response = co_await timer.timeoutAfter(config.peerTimeoutMs * kj::MILLISECONDS, request.send());
      auto result = response.getResult();
      if (result.isRejected()) {
        auto refused = readRefusal(result.getRejected());
        const bool retry = rerouteAfter(refused);
        co_return InvocationAttempt{nullptr, std::move(refused), retry, false,
            attemptStartedAtMs, sessionOpenedAtMs, identity};
      }
      co_return InvocationAttempt{rpc::EventDispatcher::Client(kj::heap<PeerProxyEventDispatcher>(
          result.getAccepted(), connection.addRef(), factory, headerTable, targetServerId, deadline,
          &server, std::move(handoff))), std::nullopt, false};
    } catch (const kj::Exception& error) {
      markConnectionDisconnected(targetServerId, connection);
      auto reason = "peer unavailable before object dispatch node=" + targetServerId + " detail=" + error.getDescription().cStr();
      // The receiver defers recovery and execution until the first event on the accepted capability. No event
      // has been sent while this open is pending, so losing its answer is still known non-execution.
      server.rejectPeerUnavailable(reason);
      ++peerStates[targetServerId].peerUnavailableResponses;
      co_return InvocationAttempt{nullptr, server.refusal("PEER_UNAVAILABLE", reason), true};
    }
  }

  using RemoteOpen = std::function<kj::Promise<InvocationAttempt>(std::string, RemoteInvocationData)>;

  kj::Promise<InvocationAttempt> tryBindingOnLoop(coworkerd::IngressAttemptOpener& opener,
      std::string target, coworkerd::RemotePeerAttempt attempt, kj::Own<coworkerd::IngressExecutionPolicy> policy) {
    if (attempt.targetAddress.empty()) {
      auto peer = server.member(target);
      if (peer == nullptr) {
        auto reason = "target is " + coworkerd::reasons::NOT_IN_MEMBERSHIP + ": node=" + target;
        server.rejectPeerUnavailable(reason);
        co_return InvocationAttempt{nullptr, server.refusal("PEER_UNAVAILABLE", reason), true};
      }
      attempt.targetAddress = peer->address;
      if (attempt.destinationEpoch.empty()) attempt.destinationEpoch = peer->epoch;
    }
    attempt.targetServerId = target;
    attempt.memberIdentity = attempt.targetAddress + "#" + attempt.destinationEpoch;
    attempt.peerTimeoutMs = server.placementConfig().peerTimeoutMs;
    const bool object = attempt.object.has_value();
    auto result = co_await opener.openPeer(std::move(attempt), kj::mv(policy));
    if (result.remoteInvocationBytes != 0)
      server.observeRemoteInvocationSize(result.remoteInvocationBytes, result.remoteInvocationPinCount);
    std::optional<InvocationRejection> refusal;
    bool retry = false;
    bool connectionFailure = false;
    using Outcome = coworkerd::RemotePeerAttemptResult::Outcome;
    switch (result.outcome) {
      case Outcome::ACCEPTED:
        break;
      case Outcome::REJECTED:
        KJ_REQUIRE(result.rejection.has_value(), "peer rejected an open without a refusal");
        refusal = std::move(result.rejection);
        retry = rerouteAfter(*refusal);
        break;
      case Outcome::LOCAL_OVERLOAD:
        refusal = server.refusal("OVERLOADED", result.detail);
        refusal->notExecuted = refusal->retryable = true;
        break;
      case Outcome::OBJECT_OPEN_LOST: {
        auto reason = "peer unavailable before object dispatch node=" + target + " detail=" + result.detail;
        server.rejectPeerUnavailable(reason);
        countPeerUnavailable(target);
        refusal = server.refusal("PEER_UNAVAILABLE", reason);
        refusal->notExecuted = refusal->retryable = true;
        retry = true;
        break;
      }
      case Outcome::CONNECT_FAILED:
      case Outcome::STALE_MEMBER: {
        auto reason = "peer unavailable node=" + target + " detail=" + result.detail;
        if (!object || result.outcome != Outcome::STALE_MEMBER) server.rejectPeerUnavailable(reason);
        connectionFailure = result.outcome == Outcome::CONNECT_FAILED;
        if (connectionFailure) countPeerUnavailable(target);
        refusal = server.refusal("PEER_UNAVAILABLE", reason);
        retry = true;
        break;
      }
      case Outcome::UNCERTAIN: {
        auto reason = "peer open result uncertain node=" + target + " detail=" + result.detail;
        std::cerr << "[server] RESULT_UNCERTAIN: " << cleanReason(reason) << std::endl;
        refusal = server.refusal("RESULT_UNCERTAIN", reason);
        break;
      }
    }
    co_return InvocationAttempt{nullptr, std::move(refusal), retry, connectionFailure,
        result.attemptStartedAtMs, result.sessionOpenedAtMs, std::move(result.memberIdentity),
        object && result.outcome == Outcome::STALE_MEMBER};
  }

  std::string avoidanceJson() const {
    return avoidance.json(monotonicTimeMs());
  }

  // `forwarded`: the call went to another node; `placedOn`: the node it went to.
  kj::Promise<rpc::EventDispatcher::Client> place(std::shared_ptr<const VersionDefinition> version,
      ChildAllocation allocation, bool* forwarded = nullptr, std::string* placedOn = nullptr,
      std::function<kj::Promise<OpenEvent>(ServerCore::RootPreparation, std::shared_ptr<AdmissionSlot>)> localOpen = {},
      RemoteOpen remoteOpen = {}) {
    if (allocation.timing) allocation.timing->treeId = allocation.treeId;
    pathMark(allocation.timing, "placement-start");
    const auto& config = server.placementConfig();
    const auto decisionStart = monotonicTimeMs();
    const auto placementId = server.nextPlacementId();
    auto ranked = server.candidates(version->workerId);
    const auto home = ranked.empty() ? "" : ranked.front();
    // A draining Server, or one whose epoch expired by its own clock, is the last of its own candidates: Home, the
    // others, then itself.
    const bool lastResort = server.lastResort();
    const bool selfRanked = std::find(ranked.begin(), ranked.end(), config.serverId) != ranked.end();
    auto ordered = coworkerd::placementOrder(ranked, config.serverId, lastResort, home, selfRanked);
    if (forwarded) *forwarded = false;
    bool homeFailed = avoidance.avoided(home, monotonicTimeMs());
    bool localFirst = coworkerd::chooseHotLocalPlacement(lastResort, selfRanked,
        [&] { return server.hot(version->definitionHash); }, [&] {
          return !server.admission(version->workerId, allocation.ingressRoot,
              allocation.expiresAtMonotonicMs, false, false, nullptr, true, false);
        });
    if (localFirst && home != config.serverId && server.drawHome()) {
      localFirst = false; server.decision("probabilityHome", allocation.ingressRoot);
    } else if (localFirst) {
      server.decision(home == config.serverId ? "localHome" : "localHot", allocation.ingressRoot);
      coworkerd::prioritizePlacementNode(ordered, config.serverId);
    }
    // The policy point for where a stateless subcall executes (placement.subcalls, docs/architecture.md, section 4):
    // it is given the caller's node -- this one, since a Binding call is allocated where its caller runs -- and the
    // order the rules above produced, and returns the order to try. "home" leaves it as it is; "local" puts the
    // caller's node first, as Cloudflare's Service Bindings run in the caller's own place. Both are kept, so that a
    // mixed rule can take their place without touching anything else here.
    if (!allocation.ingressRoot) ordered = server.subcallOrder({config.serverId, version->workerId}, std::move(ordered));
    // Preserve Home -> local -> ranked order within both avoidance partitions.
    // A hot, admitted local version stays first; no candidate is removed.
    coworkerd::orderByPlacementAvoidance(ordered, localFirst, [this](const auto& id) {
      return !avoidance.avoided(id, monotonicTimeMs());
    });
    server.decisionTiming(decisionStart);
    pathMark(allocation.timing, "placement-decision");
    server.recordForward(*version, allocation, ordered.empty() ? "" : ordered.front());
    std::string rankedCandidates = "[";
    for (const auto& id : ranked) {
      if (rankedCandidates.size() > 1) rankedCandidates += ',';
      rankedCandidates += '"' + jsonEscape(id) + '"';
    }
    rankedCandidates += ']';
    std::cout << "[allocation] {\"placementId\":\"" << placementId << "\",\"treeId\":\"" << allocation.treeId
              << "\",\"parentInvocationId\":\"" << allocation.parentInvocationId << "\",\"target\":\"" << version->key()
              << "\",\"charged\":" << allocation.charged
              << ",\"remainingAfter\":" << allocation.remainingAfter << ",\"initialHops\":" << unsigned(config.initialPlacementHops)
              << ",\"kind\":\"" << (allocation.ingressRoot ? "ingress" : "binding") << "\",\"ingressNodeId\":\""
              << jsonEscape(allocation.ingressServerId) << "\""
              << ",\"rankedCandidates\":" << rankedCandidates
              << ",\"expiresAtMonotonicMs\":" << std::setprecision(17) << allocation.expiresAtMonotonicMs << "}" << std::endl;
    uint8_t hops = config.initialPlacementHops;
    pathMark(allocation.timing, "placement-logs");
    std::string failures = "["; size_t attempted = 0;
    bool packagesUnavailable = true;  // every candidate tried failed to load the package
    auto attemptHereOnce = [&](bool preferIdle, std::shared_ptr<coworkerd::ProcessCall>& retired)
        -> kj::Promise<InvocationAttempt> {
      InvocationAttempt result;
      pathMark(allocation.timing, "admission-start");
      auto admitted = co_await server.admit(version->workerId, allocation.ingressRoot,
          allocation.expiresAtMonotonicMs, false, false, nullptr, {}, preferIdle);
      pathMark(allocation.timing, "admission-end");
      if (admitted.refused) result = {nullptr, std::move(admitted.refused), true};
      else {
        auto slot = std::move(admitted.slot);
        pathMark(allocation.timing, "code-start");
        auto unavailable = co_await server.prepareWorkerCode(*version, allocation.expiresAtMonotonicMs,
            *slot, allocation.workerSource);
        pathMark(allocation.timing, "code-end");
        if (!unavailable.empty()) {
          server.rejectVersionUnavailable(unavailable);
          result = {nullptr, server.refusal("VERSION_UNAVAILABLE", unavailable, 409), true};
        } else if (remainingLeaseMs(allocation.expiresAtMonotonicMs) == 0) {
          result = {nullptr, server.refusal("LEASE_EXPIRED", "lease expired before execution", 410), true};
        } else if (auto missing = server.secretRefusal(*version, allocation.ingressRoot,
                       false, allocation.workerSource.get())) {
          result = {nullptr, std::move(missing), true};
        } else if (auto current = co_await server.admit(version->workerId,
                       allocation.ingressRoot, allocation.expiresAtMonotonicMs, false, false, nullptr, slot, preferIdle);
                   current.refused) {
          result = {nullptr, std::move(current.refused), true};
        } else if (auto check = co_await server.loadCheck(version, allocation.entrypoint, allocation.expiresAtMonotonicMs,
                       allocation.ingressRoot, retired ? std::optional{retired->invocationSequence} : std::nullopt,
                       allocation.workerSource);
                   check.refusal) {
          // Nothing of the call ran: another candidate only for a package this Server lacks.
          const bool retry = rerouteAfter(*check.refusal);
          result = {nullptr, std::move(check.refusal), retry};
        } else {
          auto finalAdmission = co_await server.admit(version->workerId,
              allocation.ingressRoot, allocation.expiresAtMonotonicMs, false, false, nullptr, slot, preferIdle);
          if (finalAdmission.refused) co_return InvocationAttempt{nullptr, std::move(finalAdmission.refused), true};
          if (requestLeaseEnded(allocation.requestLease)) {
            server.rejectExpiredLease("lease expired before execution");
            co_return InvocationAttempt{nullptr, server.refusal("LEASE_EXPIRED", "lease expired before execution", 410), true};
          }
          try {
            auto localAllocation = allocation;
            if (localOpen) localAllocation.nativeProps.reset();
            auto preparation = server.prepareAllocated(version, allocation.ingressRoot ? "ingress" : "binding",
                std::move(localAllocation), slot, check, retired.get(), bool(localOpen));
            auto opened = localOpen ? co_await localOpen(kj::mv(preparation), slot)
                : server.startExecutionPreparation(kj::mv(preparation));
            // Commit placement only after the native admission decision.
            co_await kj::mv(opened.ready);
            result = {std::move(opened.dispatcher), std::nullopt, false};
          } catch (const ProcessUnavailable& error) {
            result = {nullptr, server.processRefusal(error), true};
          } catch (const kj::Exception& error) {
            auto refusal = server.ordinaryOpenFailure(*slot, error);
            const bool retry = refusal.notExecuted && rerouteAfter(refusal);
            if (!retired && retry && slot->process &&
                slot->process->preExecutionRefusal == coworkerd::PreExecutionRefusal::RETIRING) {
              retired = slot->process;
              slot->finish();
            }
            result = {nullptr, std::move(refusal), retry};
          }
        }
      }
      co_return result;
    };
    auto attemptHere = [&](bool preferIdle) -> kj::Promise<InvocationAttempt> {
      std::shared_ptr<coworkerd::ProcessCall> retired;
      auto result = co_await attemptHereOnce(preferIdle, retired);
      if (retired && !requestLeaseEnded(allocation.requestLease))
        co_return co_await attemptHereOnce(preferIdle, retired);
      co_return result;
    };
    auto invocationFor = [&](uint8_t remainingHops, bool preferIdle) {
      const auto& pin = allocation.pins->at(version->workerId);
      return RemoteInvocationData{version->workerId, pin.versionId, pin.contentHash,
          allocation.treeId, allocation.parentInvocationId, allocation.expiresAtMonotonicMs,
          allocation.depth, remainingHops, true, config.serverId, allocation.callSequence, allocation.orderSequence,
          allocation.pins, pin.definitionHash, allocation.ingressRoot, allocation.ingressServerId, allocation.entrypoint,
          allocation.nativeProps, preferIdle, allocation.requestLease, allocation.webSocketUpgrade};
    };
    bool allNotExecuted = true;
    size_t finalRefusals = 0;
    const auto firstPassSize = std::min<size_t>(ordered.size(), hops);
    std::vector<std::string> saturated;
    for (size_t i = 0; i < firstPassSize + saturated.size(); ++i) {
      // Revisit only explicit soft refusals from the bounded first pass.
      const bool fallback = i >= firstPassSize;
      if (!fallback) --hops;
      else if (i == firstPassSize && saturated.size() > 1) {
        const auto now = monotonicTimeMs();
        const bool localLast = server.lastResort();
        coworkerd::orderSaturationFallbacks(saturated, nextSaturationFallback++, [&](const auto& nodeId) {
          if (localLast && nodeId == config.serverId) return 2;
          return avoidance.avoided(nodeId, now) ? 1 : 0;
        });
      }
      const auto& id = fallback ? saturated[i - firstPassSize] : ordered[i];
      const bool preferIdle = !fallback && allocation.ingressRoot && firstPassSize > 1;
      InvocationAttempt result;
      const auto startedAt = wallTimeMsForTest();
      if (id == config.serverId) result = co_await attemptHere(preferIdle);
      else {
        if (!remoteOpen && allocation.fallbackProps) {
          allocation.nativeProps = co_await allocation.fallbackProps();
          allocation.fallbackProps = {};
        }
        result = remoteOpen ? co_await remoteOpen(id, invocationFor(hops, preferIdle))
                            : co_await tryOpen(id, invocationFor(hops, preferIdle));
      }
      server.observeAttempt(id, allocation.ingressRoot, result.failure);
      if (id == config.serverId && result.failure && result.retryable)
      {
        server.observeRefusal(*result.failure, allocation.ingressRoot ? "localIngress" : "localBinding");
        std::cout << "[refusal] {\"treeId\":\"" << allocation.treeId << "\",\"nodeId\":\"" << id
                  << "\",\"source\":\"" << (allocation.ingressRoot ? "localIngress" : "localBinding")
                  << "\",\"observedAtUnixMs\":" << wallTimeMsForTest()
                  << ",\"failure\":" << result.failure->json() << "}" << std::endl;
      }
      auto rank = std::find(ranked.begin(), ranked.end(), id) - ranked.begin() + 1;
      std::cout << "[attempt] {\"placementId\":\"" << placementId << "\",\"treeId\":\"" << allocation.treeId
                << "\",\"parentInvocationId\":\"" << allocation.parentInvocationId << "\",\"target\":\"" << version->key()
                << "\",\"nodeId\":\"" << id << "\",\"home\":\"" << home << "\",\"attempt\":" << attempted + 1
                << ",\"rank\":" << rank << ",\"hopsRemaining\":" << unsigned(hops)
                << ",\"saturationFallback\":" << (fallback ? "true" : "false")
                << ",\"startedAtUnixMs\":" << startedAt << ",\"observedAtUnixMs\":" << wallTimeMsForTest()
                << ",\"definitionHash\":\"" << version->definitionHash
                << "\",\"kind\":\"" << (allocation.ingressRoot ? "ingress" : "binding")
                << "\",\"pinsSha256\":\"" << pinsHash(allocation.pins) << "\",\"expiresAtMonotonicMs\":" << std::setprecision(17) << allocation.expiresAtMonotonicMs
                << ",\"retryable\":" << (result.retryable ? "true" : "false")
                << ",\"connectionFailure\":" << (result.connectionFailure ? "true" : "false")
                << ",\"failure\":" << (result.failure ? result.failure->json() : "null") << "}" << std::endl;
      ++attempted;
      pathMark(allocation.timing, "attempt-logs");
      if (result.failure && result.failure->code == "LOAD_FAILED")
        server.loadFailed(*version, *result.failure, id, allocation.ingressRoot ? "ingress" : "binding",
            result.retryable && i + 1 < firstPassSize + saturated.size());
      if (!result.failure) {
        avoidance.clear(id);
        if (forwarded) *forwarded = id != config.serverId;
        if (placedOn) *placedOn = id;
        if (fallback) server.decision("saturationFallback", allocation.ingressRoot);
        else if (!localFirst) server.decision(id == config.serverId && homeFailed ? "homeFailureLocal" :
            id == config.serverId && id == home ? "localHome" : id == home ? "toHome" : "candidate" + std::to_string(rank), allocation.ingressRoot);
        co_return std::move(result.dispatcher);
      }
      if (!result.retryable) co_return rejectedDispatcher(factory, headerTable, *result.failure, allocation.expiresAtMonotonicMs);
      // The call's lease ran out: no other candidate can take it, and none is to be avoided for it (a refusal of this
      // Server's own was counted above).
      if (result.failure->code == "LEASE_EXPIRED") {
        if (id != config.serverId) server.observeLocalRefusal(*result.failure, allocation.ingressRoot ? "localIngress" : "localBinding");
        co_return rejectedDispatcher(factory, headerTable, *result.failure, allocation.expiresAtMonotonicMs);
      }
      if (id == home) homeFailed = true;
      if (attempted > 1) failures += ',';
      failures += "{\"nodeId\":\"" + id + "\",\"failure\":" + result.failure->json() + "}";
      const auto& refusal = *result.failure;
      if (preferIdle && coworkerd::placementSaturationRefusal(refusal.code) && rerouteAfter(refusal)) {
        // Keep the probe in attempt diagnostics. The retry determines the candidate's final refusal.
        saturated.push_back(id);
      } else {
        ++finalRefusals;
        allNotExecuted = allNotExecuted && refusal.notExecuted;
        packagesUnavailable = packagesUnavailable && refusal.code == "LOAD_FAILED" &&
            refusal.category == PACKAGE_UNAVAILABLE;
        if (!coworkerd::placementSaturationRefusal(refusal.code)) {
          avoidance.recordFailure(id, {
              monotonicTimeMs(),
              result.attemptStartedAtMs,
              result.sessionOpenedAtMs,
              result.memberIdentity,
              refusal.avoidMs,
              result.connectionFailure,
              config.connectBackoffMs,
              config.avoidMaxMs,
          });
        }
      }
      if (i + 1 < firstPassSize + saturated.size()) server.reroute(result.failure->code);
    }
    failures += ']';
    auto refusal = server.refusal("PLACEMENT_EXHAUSTED", coworkerd::placementExhaustionReason(hops), 503, allocation.ingressRoot);
    // Preserve explicit pre-execution proof through placement aggregation. A failed
    // connection alone is insufficient evidence that another node did not execute.
    if (finalRefusals > 0 && allNotExecuted) refusal.notExecuted = refusal.retryable = true;
    if (finalRefusals > 0 && packagesUnavailable) {
      // No candidate could load the code package: the load failure is the answer.
      refusal = server.refusal("LOAD_FAILED", "the code package could not be fetched or verified on any candidate (" +
          std::to_string(finalRefusals) + (finalRefusals == 1 ? " attempt)" : " attempts)"), 503, allocation.ingressRoot);
      refusal.category = PACKAGE_UNAVAILABLE;
    }
    server.observeLocalRefusal(refusal, allocation.ingressRoot ? "localIngress" : "localBinding");
    auto body = refusal.json(); body.pop_back();
    body += ",\"attempts\":" + failures + ",\"hopsExhausted\":" + (hops == 0 ? "true" : "false") +
        ",\"error\":\"execution rejected before start\"}";
    co_return rpc::EventDispatcher::Client(kj::heap<LeaseRejectionEventDispatcher>(factory, headerTable, 503,
        "Service Unavailable", std::move(body), refusal.code));
  }


private:
  static std::string pinsHash(const SharedVersionPins& pins) {
    std::string value;
    for (const auto& [id, pin] : *pins) value += id + "\n" + pin.definitionHash + "\n";
    return sha256Hex(value);
  }
  coworkerd::PeerAvoidanceTable avoidance;
  uint64_t nextSaturationFallback = 0;

  struct PeerState: coworkerd::PeerConnectionReuse<PeerConnection> {
    kj::Maybe<kj::ForkedPromise<kj::Rc<PeerConnection>>> connecting;
    // The attempt in `connecting` has settled. Its fork is released by the next getConnection(),
    // never from the fork's own continuation: when every caller waiting on it was cancelled, that
    // would destroy the fork while it runs the continuation (a use after free in KJ's ForkHub).
    bool connectingSettled = false;
    uint64_t connectAttempts = 0;
    uint64_t successfulConnections = 0;
    uint64_t disconnects = 0;
    uint64_t peerUnavailableResponses = 0;
    uint64_t signingGeneration = 0;
  };

  kj::Promise<kj::Rc<PeerConnection>> getConnection(
      const std::string& targetServerId,
      const std::string& addressText,
      const std::string& memberIdentity,
      uint32_t timeoutMs) {
    auto& state = peerStates[targetServerId];
    // A connection signed with an earlier signing key is not reused (key rotation); its calls in flight finish
    // on it, and it closes once they have.
    if (state.memberIdentity != memberIdentity || state.signingGeneration != peerAuth.signingGeneration()) {
      KJ_IF_SOME(previous, state.connection) previous->fenceSocketHandoffs();
      state.connection = kj::none;
      state.connecting = kj::none;
      state.connectingSettled = false;
      state.stale = false;
      ++state.generation;
      state.memberIdentity = memberIdentity;
      state.signingGeneration = peerAuth.signingGeneration();
    }
    KJ_IF_SOME(connection, state.connection) {
      if (!state.stale && !connection->isDisconnected()) return connection.addRef();
      connection->fenceSocketHandoffs();
      state.connection = kj::none;
    }
    state.stale = false;
    if (state.connectingSettled) {
      state.connecting = kj::none;
      state.connectingSettled = false;
    }
    KJ_IF_SOME(connecting, state.connecting) {
      return connecting.addBranch();
    }

    const auto generation = ++state.generation;
    ++state.connectAttempts;
    state.connectingSettled = false;
    auto connected = connectPeer(targetServerId, addressText, generation, timeoutMs)
        .then([this, targetServerId, generation](kj::Rc<PeerConnection>&& connection) {
      auto found = peerStates.find(targetServerId);
      if (found != peerStates.end() && found->second.generation == generation) {
        found->second.connection = connection.addRef();
        found->second.connectingSettled = true;
        ++found->second.successfulConnections;
      } else {
        connection->fenceSocketHandoffs();
      }
      connection->watchDisconnect(peerClock, [this, targetServerId]() {
        if (auto found = peerStates.find(targetServerId); found != peerStates.end()) ++found->second.disconnects;
      });
      return std::move(connection);
    }).catch_([this, targetServerId, generation](kj::Exception&& error)
                  -> kj::Promise<kj::Rc<PeerConnection>> {
      auto found = peerStates.find(targetServerId);
      if (found != peerStates.end() && found->second.generation == generation) {
        found->second.connectingSettled = true;
      }
      return kj::mv(error);
    }).fork();
    state.connecting = kj::mv(connected);
    return KJ_ASSERT_NONNULL(state.connecting).addBranch();
  }

  kj::Promise<kj::Rc<PeerConnection>> connectPeer(
      std::string targetServerId,
      std::string addressText,
      uint64_t generation,
      uint32_t timeoutMs) {
    auto permit = co_await peerConnects.acquire(targetServerId + "@" + addressText);
    auto dial = [&]() -> kj::Promise<kj::Rc<PeerConnection>> {
      std::unique_ptr<coworkerd::InvocationSocketCredit> socketCredit;
      if (invocationSockets) {
        socketCredit = std::make_unique<coworkerd::InvocationSocketCredit>(
            invocationSockets, coworkerd::InvocationSocket::PEER_OUTBOUND);
        KJ_REQUIRE(socketCredit->isAcquired(), "node descriptors exhausted for outbound peer session");
      }
      auto address = co_await network.parseAddress(addressText.c_str());
      auto connector = kj::newHttpClient(timer, headerTable, *address);
      // The connection is signed for its target with the cluster key (peer-auth.h); every call it carries is
      // inside the authenticated session.
      kj::HttpHeaders connectHeaders(headerTable);
      connectHeaders.addPtrPtr("X-Coworkerd-Peer-Protocol", "2");
      connectHeaders.addPtrPtr("X-Coworkerd-Peer-Purpose", coworkerd::PEER_PURPOSE_CONTROL);
      auto challenge = peerAuth.signConnect(connectHeaders, targetServerId, advertisedCapabilities);
      auto tunnel = connector->connect("coworkerd-peer", connectHeaders, {});
      // Await the 200 CONNECT response BEFORE creating CoarseTwoPartyClient or
      // sending a Bootstrap message so purpose handoff finishes cleanly first.
      auto status = co_await kj::mv(tunnel.status);
      KJ_REQUIRE(status.statusCode == 200, "peer rejected Cap'n Proto CONNECT");
      KJ_REQUIRE(headerValue(*status.headers, "x-coworkerd-peer-protocol") == "2",
          "incompatible peer protocol revision");
      bool supported = false;
      status.headers->forEach([&](kj::StringPtr name, kj::StringPtr value) {
        std::string key(name.cStr());
        std::transform(key.begin(), key.end(), key.begin(), [](unsigned char c) { return char(std::tolower(c)); });
        if (key == "x-coworkerd-tail-owner" && value == "1") supported = true;
      });
      const auto remote = peerAuth.verifyConnectCapabilities(
          *status.headers, challenge, coworkerd::PeerAuth::ConnectDirection::RESPONSE);
      auto stream = std::move(tunnel.connection);
      auto rpcSystem = kj::heap<coworkerd::CoarseTwoPartyClient>(*stream, rpcMessages);
      auto peerClient = rpcSystem->bootstrap().castAs<rpc::PeerServer>();
      auto connection = kj::rc<PeerConnection>(
          generation,
          monotonicTimeMs(),
          std::move(socketCredit),
          std::move(address),
          std::move(connector),
          std::move(stream),
          std::move(rpcSystem),
          std::move(peerClient), peerAuth);
      connection->setOwnerTailSupport(supported);
      connection->setPeerCapabilities(remote & advertisedCapabilities);
      co_return kj::mv(connection);
    };
    co_return co_await timer.timeoutAfter(timeoutMs * kj::MILLISECONDS, dial());
  }

  void markConnectionDisconnected(
      const std::string& targetServerId,
      kj::Rc<PeerConnection>& connection) {
    if (!connection->markDisconnected()) return;
    auto found = peerStates.find(targetServerId);
    if (found == peerStates.end()) return;
    ++found->second.disconnects;
    if (found->second.generation == connection->getGeneration()) {
      found->second.connection = kj::none;
      // A settled attempt still holds this connection as its result (never called from the
      // attempt's own continuation, so it can be released here).
      if (found->second.connectingSettled) {
        found->second.connecting = kj::none;
        found->second.connectingSettled = false;
      }
      ++found->second.generation;
    }
  }

  ServerCore& server;
  kj::Network& network;
  kj::Timer& timer;
  const kj::HttpHeaderTable& headerTable;
  capnp::HttpOverCapnpFactory& factory;
  coworkerd::PeerAuth& peerAuth;
  const coworkerd::PeerCapabilities advertisedCapabilities;
  std::shared_ptr<coworkerd::InvocationSocketBudget> invocationSockets;
  std::function<std::pair<uint64_t, uint64_t>()> extraMessageCounts;
  coworkerd::RpcMessageCounts rpcMessages;
  capnp::CapabilityServerSet<rpc::EventDispatcher> ingressDispatchers;
  coworkerd::PeerLivenessClock peerClock{timer};
  coworkerd::RecoveryGate peerConnects{timer, 4};
  std::map<std::string, PeerState> peerStates;
};

class DurableDispatch;

struct RemoteInvocationAdmission {
  enum class Outcome { ADMITTED, REJECTED, NEEDS_RELAY };
  Outcome outcome = Outcome::REJECTED;
  std::optional<InvocationRejection> rejection;
  std::shared_ptr<const VersionDefinition> version;
  std::shared_ptr<AdmissionSlot> slot;
  LoadCheck check;
  std::unique_ptr<coworkerd::catalog::PendingPlacement> placement;
};

// Shared validation and admission sequence for peer invocations, called by both
// PeerBootstrap::openInvocation (CONTROL/legacy) and PeerControlServer::preparePeerInvocation
// (forwarding loops) so both paths enforce identical checks in identical order.
kj::Promise<RemoteInvocationAdmission> admitRemoteInvocation(
    ServerCore& server,
    const RemoteInvocationData& invocation,
    const std::string& destinationEpoch,
    double remainingMs,
    bool handleRelayHere,
    std::function<bool()> callerGone) {
  KJ_REQUIRE(coworkerd::workerFullName(invocation.workerId), "invalid remote workerId");
  KJ_REQUIRE(safeName(invocation.versionId), "invalid remote versionId");
  KJ_REQUIRE(validSha256(invocation.contentHash), "invalid remote contentHash");
  KJ_REQUIRE(safeName(invocation.treeId), "invalid remote treeId");
  KJ_REQUIRE((invocation.ingressRoot ? invocation.parentInvocationId.empty() : safeName(invocation.parentInvocationId)),
      "invalid remote parentInvocationId");
  KJ_REQUIRE(!invocation.ingressRoot || (invocation.depth == 0 && invocation.alreadyPlaced &&
      safeName(invocation.ingressServerId)), "invalid forwarded root identity");
  KJ_REQUIRE(!invocation.webSocketUpgrade || invocation.ingressRoot,
      "WebSocket upgrade intent is only valid on a peer ingress root");
  KJ_REQUIRE(safeName(invocation.originServerId), "invalid remote originServerId");
  KJ_REQUIRE(invocation.expiresAtMonotonicMs > 0, "missing remote lease deadline");

  const auto& config = server.placementConfig();
  const auto alreadyPlaced = invocation.alreadyPlaced && !config.disableAlreadyPlacedForTest;
  // When forwarding loops ask CONTROL to prepare a peer call that needs a relay,
  // hand it back before emitting [peer-open] or consuming admission so legacyPeer
  // runs the relay once with the caller's real CallerLease capability.
  if (!handleRelayHere && !invocation.ingressRoot &&
      server.shouldForward(invocation.workerId, alreadyPlaced)) {
    co_return RemoteInvocationAdmission{RemoteInvocationAdmission::Outcome::NEEDS_RELAY};
  }

  server.observePeerOrigin(invocation.originServerId);
  std::cout << "[peer-open] {\"nodeId\":\"" << config.serverId
            << "\",\"treeId\":\"" << invocation.treeId << "\",\"remainingMs\":" << remainingMs
            << ",\"expiresAtMonotonicMs\":" << std::setprecision(17) << invocation.expiresAtMonotonicMs
            << ",\"depth\":" << invocation.depth
            << ",\"ingressRoot\":" << (invocation.ingressRoot ? "true" : "false")
            << ",\"observedAtUnixMs\":" << wallTimeMsForTest() << "}" << std::endl;

  auto reject = [](InvocationRejection refusal) {
    return RemoteInvocationAdmission{RemoteInvocationAdmission::Outcome::REJECTED, std::move(refusal)};
  };
  if (server.draining()) {
    // An invocation from another Server after the announcement: explicitly refused,
    // nothing executed; the sender reroutes as for any refusal.
    server.countDrainRefusal(invocation.ingressRoot ? "peerIngress" : "peerBinding");
    co_return reject(server.drainingRefusal(invocation.ingressRoot));
  }
  // (objectStore) A node whose epoch expired by its own clock still serves the stateless calls addressed to any epoch
  // it held (held epochs accumulate): a store outage longer than the TTL fails no call. Refusal after expiry is
  // ownership work's (0.5).
  if (!destinationEpoch.empty() && !server.holdsEpoch(destinationEpoch)) {
    co_return reject(server.refusal("PEER_UNAVAILABLE", "target epoch changed before execution"));
  }
  if (!server.pinMatches(invocation.pins, {invocation.workerId, invocation.versionId,
      invocation.contentHash, invocation.definitionHash})) {
    auto reason = "RemoteInvocation version fields disagree with version pins";
    server.rejectPinMismatch(reason);
    co_return reject(server.refusal("VERSION_PIN_MISMATCH", reason, 409));
  }
  std::string unavailable;
  std::shared_ptr<const VersionDefinition> version;
  coworkerd::catalog::ReceivedWorker received;
  if (auto* catalog = server.catalogIngress()) {
    auto result = co_await catalog->receiveUntil(invocation.workerId, invocation.pins,
        server.clock(), invocation.expiresAtMonotonicMs);
    if (auto error = std::get_if<coworkerd::catalog::Refusal>(&result)) {
      if (error->code == "VERSION_UNAVAILABLE") server.rejectVersionUnavailable(error->reason);
      if (error->code == "LEASE_EXPIRED") server.rejectExpiredLease(error->reason);
      auto failure = server.refusal(error->code, error->reason, error->status);
      failure.notExecuted = true;
      failure.retryable = error->retryable;
      co_return reject(std::move(failure));
    }
    received = std::get<coworkerd::catalog::ReceivedWorker>(std::move(result));
    KJ_REQUIRE(received.placement != nullptr && received.source &&
        coworkerd::versionPin(received.source->version()) == invocation.pins->at(invocation.workerId),
        "peer lost its admitted Worker");
    // A private pinned definition may be absent from the resident index.
    version = std::shared_ptr<const VersionDefinition>(received.source, &received.source->version());
  } else {
    version = co_await server.availableVersion(invocation.workerId, invocation.pins, unavailable,
        invocation.expiresAtMonotonicMs);
  }
  if (version == nullptr) {
    server.rejectVersionUnavailable(unavailable);
    co_return reject(server.refusal("VERSION_UNAVAILABLE", unavailable, 409));
  }
  if (!handleRelayHere && invocation.webSocketUpgrade && !invocation.ingressRoot && version->hasDurableObjects()) {
    co_return RemoteInvocationAdmission{RemoteInvocationAdmission::Outcome::NEEDS_RELAY,
        std::nullopt, std::move(version), {}, {}, std::move(received.placement)};
  }
  if (!invocation.ingressRoot && server.shouldForward(invocation.workerId, alreadyPlaced)) {
    co_return RemoteInvocationAdmission{RemoteInvocationAdmission::Outcome::NEEDS_RELAY,
        std::nullopt, std::move(version), {}, {}, std::move(received.placement)};
  }
  if (invocation.webSocketUpgrade) {
    if (auto refusal = server.nodeDaemonMemoryRefusal(true, true)) co_return reject(*refusal);
  }
  if (auto refusal = server.admission(version->workerId, invocation.ingressRoot,
      invocation.expiresAtMonotonicMs, false, invocation.ingressRoot, nullptr, true, invocation.preferIdle)) {
    co_return reject(*refusal);
  }
  auto reserved = server.reserve(invocation.ingressRoot, version->workerId);
  if (reserved.refused) co_return reject(*reserved.refused);
  auto slot = std::move(reserved.slot);
  slot->entrypoint = invocation.entrypoint;
  if (invocation.ingressRoot) slot->peerIngressUpgrade = invocation.webSocketUpgrade;
  unavailable = co_await server.prepareWorkerCode(*version, invocation.expiresAtMonotonicMs, *slot, received.source);
  if (!unavailable.empty()) {
    server.rejectVersionUnavailable(unavailable);
    co_return reject(server.refusal("VERSION_UNAVAILABLE", unavailable, 409));
  }
  if (remainingLeaseMs(invocation.expiresAtMonotonicMs) == 0) {
    server.rejectExpiredLease("lease expired before remote execution");
    co_return reject(server.refusal("LEASE_EXPIRED", "lease expired before remote execution", 410));
  }
  if (auto missing = server.secretRefusal(*version, invocation.ingressRoot, false, received.source.get()))
    co_return reject(*missing);
  auto current = co_await server.admit(version->workerId, invocation.ingressRoot,
      invocation.expiresAtMonotonicMs, false, invocation.ingressRoot, nullptr, slot, invocation.preferIdle);
  if (current.refused) co_return reject(*current.refused);
  // The load check: a version that does not load here is refused before acceptance; the sender
  // decides whether another candidate follows (only for a package this Server lacks).
  auto check = co_await server.loadCheck(version, invocation.entrypoint, invocation.expiresAtMonotonicMs,
      invocation.ingressRoot, {}, received.source);
  if (check.refusal) co_return reject(*check.refusal);
  current = co_await server.admit(version->workerId, invocation.ingressRoot,
      invocation.expiresAtMonotonicMs, false, invocation.ingressRoot, nullptr, slot, invocation.preferIdle);
  if (current.refused) co_return reject(*current.refused);
  if (callerGone && callerGone()) {
    server.rejectExpiredLease("the direct caller is gone");
    co_return reject(server.refusal("LEASE_EXPIRED", "the direct caller is gone", 410, invocation.ingressRoot));
  }
  co_return RemoteInvocationAdmission{
      RemoteInvocationAdmission::Outcome::ADMITTED, std::nullopt,
      std::move(version), std::move(slot), std::move(check), std::move(received.placement)};
}

class PeerBootstrap final: public rpc::PeerServer::Server {
public:
  PeerBootstrap(
      ServerCore& server,
      PeerForwarder& peerForwarder,
      DurableDispatch& durable,
      coworkerd::DurableLogPort& logPort,
      capnp::HttpOverCapnpFactory& factory,
      const kj::HttpHeaderTable& headerTable,
      std::shared_ptr<coworkerd::PeerReceiveLiveness> liveness, bool authenticated,
      coworkerd::PeerCapabilities peerCapabilities)
      : server(server),
        peerForwarder(peerForwarder),
        durable(durable),
        logPort(logPort),
        factory(factory),
        headerTable(headerTable), liveness(std::move(liveness)), authenticated(authenticated),
        peerCapabilities(peerCapabilities) {}

  kj::Promise<void> keepAlive(KeepAliveContext) override {
    liveness->receivedPing();
    return kj::READY_NOW;
  }

  // A request to a Durable Object whose shard this node is expected to own (DurableDispatch::receive).
  kj::Promise<void> openObjectInvocation(OpenObjectInvocationContext context) override;

  kj::Promise<void> openInvocation(OpenInvocationContext context) override {
    auto remote = context.getParams().getInvocation();
    const auto remainingMs = remote.getRemainingMs();
    const auto receivedAtMonotonicMs = monotonicTimeMs();
    KJ_REQUIRE(
        std::isfinite(remainingMs) && remainingMs >= 0,
        "remote lease remainingMs is invalid");
    KJ_REQUIRE(
        std::isfinite(receivedAtMonotonicMs + remainingMs),
        "remote lease deadline overflow");
    // The destination starts its local deadline when the request arrives. This leaves up to
    // one one-way network delay of extra lease time, which is an accepted tradeoff.
    const auto expiresAtMonotonicMs = receivedAtMonotonicMs + remainingMs;
    auto pins = std::make_shared<VersionPins>();
    KJ_REQUIRE(remote.getVersionPins().size() > 0 &&
        remote.getVersionPins().size() <= coworkerd::MAX_DEPLOYMENT_CLOSURE, "invalid remote version pin count");
    for (auto pin : remote.getVersionPins()) {
      VersionPin value{pin.getWorkerId().cStr(), pin.getVersionId().cStr(),
          pin.getContentHash().cStr(), pin.getDefinitionHash().cStr()};
      KJ_REQUIRE(coworkerd::workerFullName(value.workerId) && safeName(value.versionId) &&
          validSha256(value.contentHash) && validSha256(value.definitionHash), "invalid remote version pin");
      KJ_REQUIRE(pins->emplace(value.workerId, value).second, "duplicate remote version pin");
    }
    RemoteInvocationData invocation{
      remote.getWorkerId().cStr(),
      remote.getVersionId().cStr(),
      remote.getContentHash().cStr(),
      remote.getTreeId().cStr(),
      remote.getParentInvocationId().cStr(),
      expiresAtMonotonicMs,
      remote.getDepth(),
      remote.getPlacementHops(),
      remote.getAlreadyPlaced(),
      remote.getOriginServerId().cStr(),
      remote.getCallSequence(),
      remote.getOrderSequence(),
      pins,
      remote.getDefinitionHash().cStr(),
      remote.getIngressRoot(),
      remote.getIngressServerId().cStr(),
      remote.getEntrypoint().cStr(),
      copyNativeProps(remote.getCoworkerdProps()),
      remote.getPreferIdle(),
      {},
      remote.getWebSocketUpgrade(),
    };
    if (remote.hasCallerLease()) invocation.requestLease = watchCallerLease(server.clock(), remote.getCallerLease(),
        coworkerd::readCallerLeaseState(server.clock(), remote.getCallerLeaseState()));
    auto reject = [&](InvocationRejection refusal) {
      server.observeRefusal(refusal, invocation.ingressRoot ? "peerIngress" : "peerBinding");
      std::cout << "[refusal] {\"treeId\":\"" << invocation.treeId << "\",\"parentInvocationId\":\""
                << invocation.parentInvocationId << "\",\"target\":\"" << invocation.workerId << "@" << invocation.versionId
                << "\",\"source\":\"" << (invocation.ingressRoot ? "peerIngress" : "peerBinding")
                << "\",\"nodeId\":\"" << server.placementConfig().serverId << "\",\"observedAtUnixMs\":"
                << wallTimeMsForTest() << ",\"failure\":" << refusal.json() << "}" << std::endl;
      writeRefusal(context.initResults().initResult(), refusal);
    };
    const auto destinationEpoch = std::string(remote.getDestinationEpoch().cStr());
    auto admitted = co_await admitRemoteInvocation(
        server, invocation, destinationEpoch, remainingMs, /*handleRelayHere=*/true,
        [&]() { return requestLeaseEnded(invocation.requestLease); });
    if (admitted.outcome == RemoteInvocationAdmission::Outcome::REJECTED) {
      reject(*admitted.rejection);
      co_return;
    }
    if (admitted.outcome == RemoteInvocationAdmission::Outcome::NEEDS_RELAY) {
      const auto& config = server.placementConfig();
      if (invocation.placementHops == 0) {
        auto reason = "placement hops exhausted target=" + invocation.workerId + "@" + invocation.versionId + " node=" + config.serverId;
        server.rejectPlacementHops(reason);
        reject(server.refusal("PLACEMENT_HOPS_EXHAUSTED", reason, 508));
        co_return;
      }
      auto target = server.targetServer(invocation.workerId);
      server.recordRelay(invocation.treeId, invocation.parentInvocationId, admitted.version->key(), target,
          invocation.depth, invocation.expiresAtMonotonicMs);
      --invocation.placementHops; invocation.alreadyPlaced = true;
      auto result = co_await peerForwarder.tryOpen(target, invocation);
      if (result.failure && result.retryable) reject(*result.failure);
      else if (result.failure) context.initResults().initResult().setAccepted(
          rejectedDispatcher(factory, headerTable, *result.failure, invocation.expiresAtMonotonicMs));
      else context.initResults().initResult().setAccepted(result.dispatcher);
      co_return;
    }
    auto slot = std::move(admitted.slot);
    slot->nativeProps = invocation.nativeProps;
    try {
      auto opened = server.openForwarded(std::move(admitted.version), invocation.treeId, invocation.parentInvocationId,
          invocation.depth, invocation.expiresAtMonotonicMs, invocation.callSequence,
          invocation.orderSequence, invocation.pins, slot, invocation.ingressRoot, invocation.ingressServerId,
          admitted.check, invocation.requestLease);
      // A refused owner never received RPC bytes. Propagate that proof on the
      // peer open before exporting a dispatcher and committing this placement.
      co_await kj::mv(opened.ready);
      context.initResults().initResult().setAccepted(kj::mv(opened.dispatcher));
      co_return;
    } catch (const ProcessUnavailable& error) {
      reject(server.processRefusal(error));
    } catch (const kj::Exception& error) {
      reject(server.ordinaryOpenFailure(*slot, error));
    }
  }

private:
  ServerCore& server;
  PeerForwarder& peerForwarder;
  DurableDispatch& durable;
  coworkerd::DurableLogPort& logPort;
  capnp::HttpOverCapnpFactory& factory;
  const kj::HttpHeaderTable& headerTable;
  std::shared_ptr<coworkerd::PeerReceiveLiveness> liveness;
  bool authenticated;
  const coworkerd::PeerCapabilities peerCapabilities;  // negotiated for this incoming session
};

// GET /__coworkerd/logs?worker=<id>[&after=<seq>][&since=<unixMs>][&limit=<n>], on the ingress and the
// peer listener (the control plane reads every member at its advertised address): one Worker's lines as
// this Server's workerd output reader keeps them (WorkerdOutput::workerLogs), with this Server's id.
// After the cursor `after`, oldest first; else the newest `limit` (default 200) from `since` on.
class WorkerLogsEndpoint final {
public:
  WorkerLogsEndpoint(std::string serverId, kj::LowLevelAsyncIoProvider& provider, kj::Timer& timer,
      const kj::HttpHeaderTable& headerTable)
      : serverId(std::move(serverId)), provider(provider), timer(timer), headerTable(headerTable) {}

  static bool matches(kj::StringPtr url) {
    std::string_view path(url.cStr());
    return path == "/__coworkerd/logs" || path.starts_with("/__coworkerd/logs?");
  }

  kj::Promise<void> serve(kj::HttpMethod method, kj::StringPtr url, kj::HttpService::Response& response) {
    if (method != kj::HttpMethod::GET) {
      co_return co_await send(response, 405, "Method Not Allowed",
          "{\"code\":\"METHOD_NOT_ALLOWED\",\"reason\":\"GET /__coworkerd/logs?worker=<id>\"}");
    }
    std::string worker;
    uint64_t after = UINT64_MAX, since = 0, limit = 200;
    bool valid = true;
    std::string query(url.cStr());
    query = query.find('?') == std::string::npos ? std::string() : query.substr(query.find('?') + 1);
    auto number = [&](const std::string& text, uint64_t& out) {
      valid = valid && !text.empty() && text.size() <= 19 && std::all_of(text.begin(), text.end(), [](char c) { return c >= '0' && c <= '9'; });
      if (valid) out = std::stoull(text);
    };
    std::istringstream fields(query);
    for (std::string field; std::getline(fields, field, '&');) {
      const auto equals = field.find('=');
      const auto key = field.substr(0, equals), value = equals == std::string::npos ? std::string() : field.substr(equals + 1);
      if (key == "worker") worker = value;
      else if (key == "after") number(value, after);
      else if (key == "since") number(value, since);
      else if (key == "limit") number(value, limit);
      else if (!field.empty()) valid = false;
    }
    if (!valid || !coworkerd::workerFullName(worker) || limit == 0 || limit > 10000) {
      co_return co_await send(response, 400, "Bad Request", "{\"code\":\"INVALID_LOG_QUERY\",\"reason\":\"worker=<tenant>/<worker> "
          "(required), after=<seq>, since=<unix ms>, limit=1..10000\"}");
    }
    std::string answer, failure;
    try {
      answer = co_await timer.timeoutAfter(2 * kj::SECONDS,
          coworkerd::WorkerdOutput::workerLogs(provider, worker, after, since, static_cast<uint32_t>(limit)));
    } catch (const kj::Exception& error) {
      failure = error.getDescription().cStr();
    }
    if (!answer.starts_with("{\"epoch\":")) {
      co_return co_await send(response, 503, "Service Unavailable", "{\"code\":\"LOGS_UNAVAILABLE\",\"reason\":\"" +
          jsonEscape(cleanReason(failure.empty() ? "the workerd output reader gave no answer" : failure)) + "\"}");
    }
    while (!answer.empty() && answer.back() == '\n') answer.pop_back();
    co_return co_await send(response, 200, "OK", "{\"nodeId\":\"" + jsonEscape(serverId) + "\"," + answer.substr(1));
  }

private:
  kj::Promise<void> send(kj::HttpService::Response& response, uint status, kj::StringPtr text, std::string body) {
    kj::HttpHeaders headers(headerTable);
    headers.setPtr(kj::HttpHeaderId::CONTENT_TYPE, "application/json");
    auto stream = response.send(status, text, headers, body.size());
    co_await stream->write(kj::arrayPtr(body.data(), body.size()).asBytes());
  }

  const std::string serverId;
  kj::LowLevelAsyncIoProvider& provider;
  kj::Timer& timer;
  const kj::HttpHeaderTable& headerTable;
};

// One SQL statement on a tenant's database, defined with the other requests the node makes of an object (below).
kj::Promise<CollectedResponse> queryDatabase(DurableDispatch& durable,
    capnp::HttpOverCapnpFactory& factory, const kj::HttpHeaderTable& headerTable, std::string tenant,
    std::string database, std::string namespaceId, std::string body, std::string resultsFormat, double sqlDeadline);

class PeerRpcService final: public kj::HttpService {
public:
  PeerRpcService(
      ServerCore& server,
      PeerForwarder& peerForwarder,
      DurableDispatch& durable,
      coworkerd::DurableLogPort& logPort,
      capnp::HttpOverCapnpFactory& factory,
      const kj::HttpHeaderTable& headerTable,
      kj::Function<kj::Promise<void>(kj::HttpMethod, const kj::HttpHeaders&, kj::AsyncInputStream&, Response&)> trial,
      WorkerLogsEndpoint& logs, kj::Function<kj::Promise<std::string>()> state, coworkerd::PeerAuth& peerAuth,
      std::shared_ptr<coworkerd::PeerInboundSessionBudget> inboundBudget = {})
      : server(server), headerTable(headerTable),
        trial(kj::mv(trial)), logs(logs), state(kj::mv(state)), peerAuth(peerAuth),
        durable(durable), factory(factory), peerForwarder(peerForwarder), logPort(logPort),
        inboundBudget(std::move(inboundBudget)) {}

  // Besides the Cap'n Proto CONNECT, the peer listener (the address a member
  // advertises) answers the deployment tool's trial loads, and the control
  // plane's reads of the state and the Workers' logs, with the management token
  // when one is set. A handler's failure is answered as JSON, its reason
  // cleaned: 400, or 413 for a body over its limit.
  kj::Promise<void> request(
      kj::HttpMethod method,
      kj::StringPtr url,
      const kj::HttpHeaders& headers,
      kj::AsyncInputStream& body,
      Response& response) override {
    auto tracked = kj::heap<TrackingHttpResponse>(response);
    auto answered = kj::evalNow([&]() { return route(method, url, headers, body, *tracked); });
    return answered.catch_([this, ptr = tracked.get()](kj::Exception&& error) -> kj::Promise<void> {
      if (ptr->hasStarted()) return kj::mv(error);
      const auto reason = cleanReason(error.getDescription().cStr());
      std::cerr << "[server] peer request failed: " << reason << std::endl;
      return sendJson(*ptr, 400, "Bad Request", "{\"code\":\"INVALID_REQUEST\",\"reason\":\"" + jsonEscape(reason) + "\"}");
    }).attach(kj::mv(tracked));
  }

  kj::Promise<void> sendJson(Response& response, uint status, kj::StringPtr statusText, std::string text) {
    auto body = kj::heap<std::string>(std::move(text));
    kj::HttpHeaders headers(headerTable);
    headers.setPtr(kj::HttpHeaderId::CONTENT_TYPE, "application/json");
    auto stream = response.send(status, statusText, headers, body->size());
    auto write = stream->write(kj::arrayPtr(body->data(), body->size()).asBytes());
    return write.attach(kj::mv(stream), kj::mv(body));
  }

  kj::Promise<void> route(
      kj::HttpMethod method,
      kj::StringPtr url,
      const kj::HttpHeaders& headers,
      kj::AsyncInputStream& body,
      Response& response) {
    if (auto refused = server.managementRefusal(url, headers); !refused.empty()) {
      server.managementRefused("peer", method, url, refused);
      return sendUnauthorized(response, headerTable);
    }
    if (url == "/__coworkerd/trial-load") return trial(method, headers, body, response);
    if (WorkerLogsEndpoint::matches(url)) return logs.serve(method, url, response);
    // One SQL statement on a tenant's database, as the control plane forwards it (POST
    // /v1/tenants/{t}/databases/{d}/query): sent on to the shard's owner like any request to an object.
    if (std::string_view(url.cStr()).starts_with("/__coworkerd/databases/") && method == kj::HttpMethod::POST) {
      return sqlQuery(url, headers, body, response);
    }
    if (url == "/__coworkerd/state" && method == kj::HttpMethod::GET) {
      return state().then([this, &response](std::string result) {
        auto text = kj::heap<std::string>(std::move(result));
        kj::HttpHeaders headers(headerTable);
        headers.setPtr(kj::HttpHeaderId::CONTENT_TYPE, "application/json");
        auto stream = response.send(200, "OK", headers, text->size());
        auto write = stream->write(kj::arrayPtr(text->data(), text->size()).asBytes());
        return write.attach(kj::mv(stream), kj::mv(text));
      });
    }
    return response.sendError(404, "Cap'n Proto CONNECT required", headerTable);
  }

  kj::Promise<void> restorePoint(std::string tenant, std::string name, std::string id,
      std::string input, Response& response);
  kj::Promise<void> restoreDatabase(std::string tenant, std::string name, std::string id,
      std::string operation, Response& response);

  // POST /__coworkerd/databases/<tenant>/<database>/<namespaceId>/query, with the management token: the statement's body goes to
  // the database's object (the control plane has already checked the caller's credential and the tenant).
  kj::Promise<void> sqlQuery(kj::StringPtr url, const kj::HttpHeaders& headers,
      kj::AsyncInputStream& body, Response& response) {
    const auto started = monotonicTimeMs();
    uint32_t remaining = coworkerd::SQL_DEADLINE_MS;
    bool malformedDeadline = false;
    headers.forEach([&](kj::StringPtr name, kj::StringPtr value) {
      if (strcasecmp(name.cStr(), coworkerd::SQL_REMAINING_HEADER) != 0) return;
      const auto parsed = std::from_chars(value.begin(), value.end(), remaining);
      malformedDeadline = parsed.ec != std::errc{} || parsed.ptr != value.end() ||
          remaining > coworkerd::SQL_DEADLINE_MS;
    });
    if (malformedDeadline)
      co_return co_await sendJson(response, 400, "Bad Request",
          "{\"code\":\"INVALID_REQUEST\",\"reason\":\"invalid SQL forwarding deadline\"}");
    const auto sqlDeadline = started + remaining;
    constexpr uint64_t LIMIT = 1u << 20;
    std::string path(url.cStr());
    std::string resultsFormat = "ARRAY_OF_OBJECTS";
    if (auto query = path.find('?'); query != std::string::npos) {
      const auto parameters = path.substr(query + 1);
      path.resize(query);
      if (!path.ends_with("/query"))
        co_return co_await sendJson(response, 400, "Bad Request",
            R"({"code":"INVALID_REQUEST","reason":"unexpected restore parameters"})");
      if (parameters == "resultsFormat=ROWS_AND_COLUMNS") resultsFormat = "ROWS_AND_COLUMNS";
      else if (parameters != "resultsFormat=ARRAY_OF_OBJECTS") {
        co_await sendJson(response, 400, "Bad Request",
            "{\"code\":\"INVALID_REQUEST\",\"reason\":\"resultsFormat is ARRAY_OF_OBJECTS or ROWS_AND_COLUMNS\"}");
        co_return;
      }
    }
    path = path.substr(std::string("/__coworkerd/databases/").size());
    const auto first = path.find('/');
    const auto second = first == path.npos ? path.npos : path.find('/', first + 1);
    const auto third = second == path.npos ? path.npos : path.find('/', second + 1);
    if (third == path.npos && path.ends_with("/query"))
      co_return co_await sendJson(response, 400, "Bad Request",
          R"({"code":"INVALID_REQUEST","reason":"missing SQL namespace ID"})");
    const auto action = third == path.npos ? std::string() : path.substr(third);
    const bool point = action == "/restore-point";
    if (!point && action != "/query" && !action.starts_with("/restore/")) {
      co_await sendJson(response, 404, "Not Found",
          "{\"code\":\"NOT_FOUND\",\"reason\":\"POST /__coworkerd/databases/<tenant>/<database>/<namespaceId>/query\"}");
      co_return;
    }
    const auto tenant = path.substr(0, first), database = path.substr(first + 1, second - first - 1);
    const auto namespaceId = path.substr(second + 1, third - second - 1);
    if (!coworkerd::tenantName(tenant) || !coworkerd::apiName(database) || !validSha256(namespaceId))
      co_return co_await sendJson(response, 400, "Bad Request",
          R"({"code":"INVALID_REQUEST","reason":"invalid SQL target"})");
    kj::Maybe<kj::String> text;
    try { text = co_await body.readAllText(LIMIT + 1); } catch (const kj::Exception&) {}
    if (text == kj::none || KJ_ASSERT_NONNULL(text).size() > LIMIT) {
      co_await sendJson(response, 413, "Payload Too Large",
          "{\"code\":\"REQUEST_TOO_LARGE\",\"reason\":\"a statement is at most 1 MiB\"}");
      co_return;
    }
    std::string input(KJ_ASSERT_NONNULL(text).cStr(), KJ_ASSERT_NONNULL(text).size());
    if (point) co_return co_await restorePoint(tenant, database, namespaceId, std::move(input), response);
    if (action != "/query") {
      auto operation = coworkerd::data::restoreOperation(action, input);
      if (!operation)
        co_return co_await sendJson(response, 400, "Bad Request",
            R"({"code":"INVALID_REQUEST","reason":"invalid restore copy request"})");
      co_return co_await restoreDatabase(tenant, database, namespaceId, std::move(*operation), response);
    }
    auto answer = co_await queryDatabase(durable, factory, headerTable, tenant, database, namespaceId,
        std::move(input), resultsFormat, sqlDeadline);
    co_await sendJson(response, answer.status ? answer.status : 503,
        answer.status == 200 ? "OK" : "Error",
        answer.body.empty() ? std::string("{\"code\":\"STORAGE_UNAVAILABLE\",\"reason\":\"the database answered nothing\"}")
                            : std::move(answer.body));
  }

  kj::Promise<void> connectWithSlot(
      kj::StringPtr host,
      const kj::HttpHeaders& headers,
      kj::AsyncIoStream& connection,
      ConnectResponse& response,
      kj::HttpConnectSettings,
      std::unique_ptr<coworkerd::PeerInboundSessionBudget::Slot> slot) {
    KJ_REQUIRE(host == "coworkerd-peer", "invalid peer Cap'n Proto CONNECT host");
    // A peer session only with the cluster key's signature (peer-auth.h); refused, nothing of the session exists.
    auto verdict = peerAuth.verify(headers, "CONNECT", host);
    if (!verdict.refusal.empty()) {
      peerAuth.refused("peer", "CONNECT", verdict);
      response.reject(401, "Unauthorized", kj::HttpHeaders(headerTable), uint64_t(0));
      return kj::READY_NOW;
    }
    if (headerValue(headers, "x-coworkerd-peer-protocol") != "2") {
      response.reject(409, "Incompatible peer protocol", kj::HttpHeaders(headerTable), uint64_t(0));
      return kj::READY_NOW;
    }
    if (slot) slot->promote();
    kj::HttpHeaders accepted(headerTable);
    accepted.addPtrPtr("X-Coworkerd-Tail-Owner", "1");
    accepted.addPtrPtr("X-Coworkerd-Peer-Protocol", "2");
    const auto local = peerForwarder.localPeerCapabilities();
    const auto remote = peerAuth.verifyConnectCapabilities(
        headers, verdict.connect, coworkerd::PeerAuth::ConnectDirection::REQUEST);
    peerAuth.addConnectCapabilities(accepted, verdict.connect, coworkerd::PeerAuth::ConnectDirection::RESPONSE, local);
    response.accept(200, "OK", accepted);
    auto liveness = std::make_shared<coworkerd::PeerReceiveLiveness>(peerForwarder.livenessClock());
    coworkerd::CoarseTwoPartyServer rpcServer(rpc::PeerServer::Client(kj::heap<PeerBootstrap>(
        server, peerForwarder, durable, logPort, factory, headerTable, liveness, !verdict.keyTag.empty(),
        local & remote)));
    auto session = rpcServer.accept(connection, &peerForwarder.messageCounts()).exclusiveJoin(liveness->whenExpired());
    if (verdict.keyTag.empty()) return kj::mv(session).attach(std::move(liveness), std::move(slot));
    // A session accepted with a key that later leaves the key file ends windowMs after it left.
    return kj::mv(session).exclusiveJoin(peerAuth.retired(verdict.keyTag).then(
        [this, tag = verdict.keyTag]() { peerAuth.sessionRetired(tag); })).attach(std::move(liveness), std::move(slot));
  }

  kj::Promise<void> connect(
      kj::StringPtr host,
      const kj::HttpHeaders& headers,
      kj::AsyncIoStream& connection,
      ConnectResponse& response,
      kj::HttpConnectSettings settings) override {
    std::unique_ptr<coworkerd::PeerInboundSessionBudget::Slot> slot;
    if (inboundBudget) {
      slot = inboundBudget->tryAcquirePending();
      if (!slot) {
        response.reject(503, "Service Unavailable", kj::HttpHeaders(headerTable), uint64_t(0));
        return kj::READY_NOW;
      }
    }
    return connectWithSlot(host, headers, connection, response, settings, std::move(slot));
  }

private:
  ServerCore& server;
  const kj::HttpHeaderTable& headerTable;
  kj::Function<kj::Promise<void>(kj::HttpMethod, const kj::HttpHeaders&, kj::AsyncInputStream&, Response&)> trial;
  WorkerLogsEndpoint& logs;
  kj::Function<kj::Promise<std::string>()> state;
  coworkerd::PeerAuth& peerAuth;
  DurableDispatch& durable;
  capnp::HttpOverCapnpFactory& factory;
  PeerForwarder& peerForwarder;
  coworkerd::DurableLogPort& logPort;
  std::shared_ptr<coworkerd::PeerInboundSessionBudget> inboundBudget;
};

// Dispatch of a Binding call to Worker code once its child is allocated:
// dynamic or static placement, admission, code and execution.
class BindingDispatch final {
public:
  BindingDispatch(ServerCore& server, PeerForwarder& peerForwarder, capnp::HttpOverCapnpFactory& factory,
      const kj::HttpHeaderTable& headerTable)
      : server(server), peerForwarder(peerForwarder), factory(factory), headerTable(headerTable) {}

  struct Dispatched {
    rpc::EventDispatcher::Client dispatcher = nullptr;
    kj::Promise<void> ready = kj::READY_NOW;  // the opened event, for a local execution
  };

  using LocalOpen = std::function<kj::Promise<OpenEvent>(
      ServerCore::RootPreparation, std::shared_ptr<AdmissionSlot>)>;

  kj::Promise<Dispatched> dispatch(std::shared_ptr<const VersionDefinition> version, ChildAllocation allocation,
      std::string workerId, LocalOpen localOpen = {}, PeerForwarder::RemoteOpen remoteOpen = {}) {
    const auto expiresAtMonotonicMs = allocation.expiresAtMonotonicMs;
    auto timing = allocation.timing;
    try {
      if (!server.placementConfig().hasPlacement(workerId)) {
        co_return Dispatched{co_await peerForwarder.place(std::move(version), std::move(allocation), nullptr, nullptr,
            std::move(localOpen), std::move(remoteOpen))};
      }
      server.decision("staticOverride");
      auto targetServerId = server.targetServer(workerId);
      if (targetServerId != server.placementConfig().serverId) {
        auto placementHops = server.placementConfig().initialPlacementHops;
        KJ_REQUIRE(placementHops > 0, "placement hops exhausted before first forward");
        server.recordForward(*version, allocation, targetServerId);
        if (!remoteOpen && allocation.fallbackProps) allocation.nativeProps = co_await allocation.fallbackProps();
        RemoteInvocationData invocation{
          workerId,
          allocation.pins->at(workerId).versionId,
          allocation.pins->at(workerId).contentHash,
          allocation.treeId,
          allocation.parentInvocationId,
          allocation.expiresAtMonotonicMs,
          allocation.depth,
          static_cast<uint8_t>(placementHops - 1),
          true,
          server.placementConfig().serverId,
          allocation.callSequence,
          allocation.orderSequence,
          allocation.pins,
          allocation.pins->at(workerId).definitionHash,
          false,
          allocation.ingressServerId,
          allocation.entrypoint,
          allocation.nativeProps,
          false,
          allocation.requestLease,
        };
        if (!remoteOpen) co_return Dispatched{peerForwarder.open(targetServerId, std::move(invocation))};
        auto opened = co_await remoteOpen(targetServerId, std::move(invocation));
        server.observeStaticAttempt(targetServerId, opened.failure);
        if (opened.failure)
          co_return Dispatched{rejectedDispatcher(factory, headerTable, *opened.failure, expiresAtMonotonicMs)};
        co_return Dispatched{kj::mv(opened.dispatcher)};
      }
      auto admitted = co_await server.admit(version->workerId, false, expiresAtMonotonicMs);
      if (admitted.refused) {
        server.observeStaticAttempt(targetServerId, admitted.refused);
        co_return Dispatched{rejectedDispatcher(factory, headerTable, *admitted.refused, expiresAtMonotonicMs)};
      }
      pathMark(timing, "admission-end");
      auto slot = std::move(admitted.slot);
      pathMark(timing, "code-start");
      auto unavailable = co_await server.prepareWorkerCode(*version, expiresAtMonotonicMs,
          *slot, allocation.workerSource);
      pathMark(timing, "code-end");
      if (!unavailable.empty()) {
        server.rejectVersionUnavailable(unavailable);
        server.observeLocalRefusal(server.refusal("VERSION_UNAVAILABLE", unavailable, 409), "localBinding");
        server.observeStaticAttempt(targetServerId, server.refusal("VERSION_UNAVAILABLE", unavailable, 409));
        co_return Dispatched{makeRejectionDispatcher(factory, headerTable, 409, "Conflict",
            "VERSION_UNAVAILABLE", unavailable, expiresAtMonotonicMs)};
      }
      if (auto missing = server.secretRefusal(*version, false, false, allocation.workerSource.get())) {
        server.observeLocalRefusal(*missing, "localBinding");
        server.observeStaticAttempt(targetServerId, missing);
        co_return Dispatched{rejectedDispatcher(factory, headerTable, *missing, expiresAtMonotonicMs)};
      }
      auto current = co_await server.admit(version->workerId, false,
          expiresAtMonotonicMs, true, false, nullptr, slot);
      if (current.refused) {
        server.observeStaticAttempt(targetServerId, current.refused);
        co_return Dispatched{rejectedDispatcher(factory, headerTable, *current.refused, expiresAtMonotonicMs)};
      }
      auto check = co_await server.loadCheck(version, allocation.entrypoint, expiresAtMonotonicMs, false,
          {}, allocation.workerSource);
      if (check.refusal) {
        server.observeLocalRefusal(*check.refusal, "localBinding");
        server.observeStaticAttempt(targetServerId, check.refusal);
        if (check.refusal->code == "LOAD_FAILED") server.loadFailed(*version, *check.refusal, targetServerId, "binding", false);
        co_return Dispatched{rejectedDispatcher(factory, headerTable, *check.refusal, expiresAtMonotonicMs)};
      }
      current = co_await server.admit(version->workerId, false,
          expiresAtMonotonicMs, true, false, nullptr, slot);
      if (current.refused) {
        server.observeStaticAttempt(targetServerId, current.refused);
        co_return Dispatched{rejectedDispatcher(factory, headerTable, *current.refused, expiresAtMonotonicMs)};
      }
      if (requestLeaseEnded(allocation.requestLease)) {
        server.rejectExpiredLease("lease expired before execution");
        auto refusal = server.refusal("LEASE_EXPIRED", "lease expired before execution", 410);
        server.observeStaticAttempt(targetServerId, refusal);
        co_return Dispatched{rejectedDispatcher(factory, headerTable, refusal, expiresAtMonotonicMs)};
      }
      OpenEvent opened{nullptr, kj::READY_NOW};
      try {
        auto preparation = server.prepareAllocated(std::move(version), "binding", std::move(allocation), slot, check, nullptr, bool(localOpen));
        opened = localOpen ? co_await localOpen(kj::mv(preparation), slot)
            : server.startExecutionPreparation(kj::mv(preparation));
        co_await kj::mv(opened.ready);
      } catch (const kj::Exception& error) {
        auto refusal = server.ordinaryOpenFailure(*slot, error);
        server.observeStaticAttempt(targetServerId, refusal);
        co_return Dispatched{rejectedDispatcher(factory, headerTable, refusal, expiresAtMonotonicMs)};
      }
      server.observeStaticAttempt(targetServerId, std::nullopt);
      pathMark(timing, "attempt-logs");
      co_return Dispatched{std::move(opened.dispatcher), kj::READY_NOW};
    } catch (const ProcessUnavailable& error) {
      server.observeLocalRefusal(server.processRefusal(error), "localBinding");
      server.observeStaticAttempt(server.placementConfig().serverId, server.processRefusal(error));
      co_return Dispatched{rejectedDispatcher(factory, headerTable, server.processRefusal(error), expiresAtMonotonicMs)};
    }
  }

private:
  ServerCore& server;
  PeerForwarder& peerForwarder;
  capnp::HttpOverCapnpFactory& factory;
  const kj::HttpHeaderTable& headerTable;
};

// A policy has exactly one local admission path. Its Service Bindings use the
// ordinary dispatcher, but this entrypoint never selects a peer or retries a
// second placement candidate.
class OutboundPolicyHttpService final: public kj::HttpService {
public:
  OutboundPolicyHttpService(ServerCore& server, capnp::HttpOverCapnpFactory& factory,
      ServerCore::OutboundSelection selected)
      : server(server), factory(factory), selected(std::move(selected)) {}

  kj::Promise<void> request(kj::HttpMethod method, kj::StringPtr url, const kj::HttpHeaders& headers,
      kj::AsyncInputStream& body, Response& response) override {
    KJ_REQUIRE(!used, "an outbound policy service carries one fetch");
    used = true;
    auto lease = selected.allocation.requestLease;
    bool completed = false;
    KJ_DEFER(if (completed) lease->beginDrain(); else lease->abandon());
    const auto deadline = selected.allocation.expiresAtMonotonicMs;
    auto remaining = static_cast<int64_t>(std::max(0.0, deadline - monotonicTimeMs())) * kj::MILLISECONDS;
    auto opening = open().exclusiveJoin(lease->whenPendingCallInterrupted().then([]() -> kj::Promise<OpenEvent> {
      return coworkerd::tagRpcError(KJ_EXCEPTION(DISCONNECTED, "outbound caller ended before dispatch"),
          "OUTBOUND_UNAVAILABLE");
    }));
    auto opened = co_await server.clock().timeoutAfter(remaining, kj::mv(opening));
    auto http = opened.dispatcher.getHttpServiceRequest().send();
    auto service = factory.capnpToKj(http.getHttp());
    PolicyResponse tracked(response, outcome, lease);
    auto call = service->request(method, url, headers, body, tracked).catch_(
        [result = outcome](kj::Exception&& error) -> kj::Promise<void> {
      const auto code = result->code.empty() ? rpcFailureCode(error) : result->code;
      return coworkerd::tagRpcError(kj::mv(error), mappedCode(code));
    });
    // This timer stops constraining the exchange once response headers arrive;
    // the body and WebSocket retain their own invocation lease.
    remaining = static_cast<int64_t>(std::max(0.0, selected.headerDeadline - monotonicTimeMs())) * kj::MILLISECONDS;
    auto headerLimit = server.clock().afterDelay(remaining).then([&tracked]() -> kj::Promise<void> {
      if (tracked.started) return kj::NEVER_DONE;
      return coworkerd::tagRpcError(KJ_EXCEPTION(OVERLOADED, "outbound policy response headers timed out"),
          "OUTBOUND_TIMEOUT");
    });
    auto ended = lease->whenClosed().then([]() -> kj::Promise<void> {
      return coworkerd::tagRpcError(KJ_EXCEPTION(DISCONNECTED, "outbound invocation lifetime ended"),
          "OUTBOUND_UNAVAILABLE");
    });
    co_await kj::mv(call).exclusiveJoin(kj::mv(headerLimit)).exclusiveJoin(kj::mv(ended));
    completed = true;
  }

private:
  struct Outcome { std::string code; };
  static kj::StringPtr mappedCode(const std::string& code) {
    if (code == "OUTBOUND_UNAVAILABLE" || code == "VERSION_UNAVAILABLE" || code == "LOAD_FAILED" ||
        code == "NOT_SUPPORTED" || code == "LEASE_EXPIRED") return "OUTBOUND_UNAVAILABLE";
    if (code == "CPU_LIMIT_EXCEEDED" || code == "MEMORY_LIMIT_EXCEEDED" ||
        code == "SUBREQUEST_BUDGET_EXHAUSTED" || code == "PROCESS_MEMORY_PRESSURE" ||
        code == "OUTBOUND_LIMIT") return "OUTBOUND_LIMIT";
    return "OUTBOUND_ERROR";
  }
  class PolicyResponse final: public Response {
  public:
    PolicyResponse(Response& inner, std::shared_ptr<Outcome> outcome,
        std::shared_ptr<coworkerd::RequestLease> lease)
        : inner(inner), outcome(std::move(outcome)), lease(std::move(lease)) {}
    kj::Own<kj::AsyncOutputStream> send(uint status, kj::StringPtr text, const kj::HttpHeaders& headers,
        kj::Maybe<uint64_t> length) override {
      check();
      return inner.send(status, text, headers, length);
    }
    kj::Own<kj::WebSocket> acceptWebSocket(const kj::HttpHeaders& headers) override {
      check();
      return inner.acceptWebSocket(headers);
    }
    bool started = false;
  private:
    void check() {
      if (!outcome->code.empty()) kj::throwFatalException(coworkerd::tagRpcError(
          KJ_EXCEPTION(FAILED, "outbound policy execution failed"), mappedCode(outcome->code)));
      started = true;
      // The accepted body/socket now owns this operation. In particular, the
      // ingress starts its ordinary request drain at a WebSocket upgrade;
      // that deadline must not close the independently retained connection.
      // Transport cancellation still abandons the operation in request().
      lease->stopWatchingCaller();
    }
    Response& inner;
    std::shared_ptr<Outcome> outcome;
    std::shared_ptr<coworkerd::RequestLease> lease;
  };

  kj::Promise<OpenEvent> open() {
    const auto deadline = selected.allocation.expiresAtMonotonicMs;
    auto refused = [&](const InvocationRejection& failure, bool capacity) -> void {
      server.observeLocalRefusal(failure, "outboundPolicy");
      const bool limited = failure.category == "limit" ||
          (capacity && (failure.code == "OVERLOADED" || failure.code == "PROCESS_MEMORY_PRESSURE" ||
                       failure.code == "WORKER_QUARANTINED"));
      auto code = limited ? "OUTBOUND_LIMIT" : "OUTBOUND_UNAVAILABLE";
      kj::throwFatalException(coworkerd::tagRpcError(KJ_EXCEPTION(FAILED, failure.reason.c_str()), code));
    };
    try {
      auto admitted = co_await server.admit(selected.version->workerId, false, deadline);
      if (admitted.refused) refused(*admitted.refused, true);
      auto slot = std::move(admitted.slot);
      auto unavailable = co_await server.prepareWorkerCode(*selected.version, deadline,
          *slot, selected.allocation.workerSource);
      if (!unavailable.empty()) refused(server.refusal("VERSION_UNAVAILABLE", unavailable, 409), false);
      if (auto missing = server.secretRefusal(*selected.version, false, false,
              selected.allocation.workerSource.get())) refused(*missing, false);
      auto current = co_await server.admit(selected.version->workerId, false, deadline, true, false, nullptr, slot);
      if (current.refused) refused(*current.refused, true);
      auto check = co_await server.loadCheck(selected.version, selected.allocation.entrypoint, deadline, false,
          {}, selected.allocation.workerSource);
      if (check.refusal) refused(*check.refusal, false);
      current = co_await server.admit(selected.version->workerId, false, deadline, true, false, nullptr, slot);
      if (current.refused) refused(*current.refused, true);
      if (requestLeaseEnded(selected.allocation.requestLease))
        refused(server.refusal("LEASE_EXPIRED", "outbound caller ended before execution", 410), false);
      slot->outcome = [result = outcome](uint, const std::string& code) { result->code = code; };
      auto opened = server.executeAllocated(selected.version, "outboundPolicy", std::move(selected.allocation), slot, check);
      try {
        co_await kj::mv(opened.ready);
      } catch (const kj::Exception& error) {
        auto failure = server.ordinaryOpenFailure(*slot, error);
        refused(failure, slot->capacityRejected);
      }
      opened.ready = kj::READY_NOW;
      co_return std::move(opened);
    } catch (const ProcessUnavailable& error) {
      refused(server.processRefusal(error), true);
    }
    KJ_UNREACHABLE;
  }

  ServerCore& server;
  capnp::HttpOverCapnpFactory& factory;
  ServerCore::OutboundSelection selected;
  std::shared_ptr<Outcome> outcome = std::make_shared<Outcome>();
  bool used = false;
};

// Accept a peer open before preparing the object. Only the first event asks for recovery or opens workerd;
// keeping the ready promise here preserves the event until its dispatcher and response are finished.
class DeferredObjectDispatcher final: public rpc::EventDispatcher::Server {
public:
  explicit DeferredObjectDispatcher(kj::Function<kj::Promise<BindingDispatch::Dispatched>()> open)
      : open(kj::mv(open)) {}
  explicit DeferredObjectDispatcher(BindingDispatch::Dispatched dispatched)
      : inner(kj::mv(dispatched.dispatcher)),
        ready(kj::mv(dispatched.ready).eagerlyEvaluate([](kj::Exception&&) {})), preparing(kj::Promise<void>(kj::READY_NOW).fork()) {}
  kj::Promise<void> getHttpService(GetHttpServiceContext context) override {
    co_await prepare();
    co_await context.tailCall(inner.getHttpServiceRequest());
  }
  kj::Promise<void> jsRpcSession(JsRpcSessionContext context) override {
    co_await prepare();
    co_await context.tailCall(inner.jsRpcSessionRequest(capnp::MessageSize{4, 0}));
  }
private:
  kj::Promise<void> prepare() {
    if (preparing == kj::none) {
      preparing = open().then([this](BindingDispatch::Dispatched dispatched) {
        inner = kj::mv(dispatched.dispatcher);
        ready = kj::mv(dispatched.ready).eagerlyEvaluate([](kj::Exception&&) {});
      }).fork();
    }
    return KJ_ASSERT_NONNULL(preparing).addBranch();
  }
  kj::Function<kj::Promise<BindingDispatch::Dispatched>()> open;
  rpc::EventDispatcher::Client inner = nullptr;
  kj::Maybe<kj::Promise<void>> ready;
  kj::Maybe<kj::ForkedPromise<void>> preparing;
};

// A Binding call answered by the asset layer first. For a Service Binding to a
// Worker with assets (default entrypoint) the request goes to the Worker when
// the asset layer routes it there: dispatch happens then, with the child
// allocated when the call started. For the ASSETS Binding the assets answer.
class AssetFirstHttpService final: public kj::HttpService {
public:
  AssetFirstHttpService(coworkerd::AssetLayer& assets, BindingDispatch& dispatch, capnp::HttpOverCapnpFactory& factory,
      std::shared_ptr<const VersionDefinition> version, std::optional<ChildAllocation> allocation, std::string workerId,
      double deadline, std::shared_ptr<coworkerd::AssetReader> selected)
      : reader(std::move(selected)), assets(assets.withReader(reader.get())),
        dispatch(dispatch), factory(factory), version(std::move(version)),
        allocation(std::move(allocation)), workerId(std::move(workerId)), deadline(deadline) {}

  kj::Promise<void> request(kj::HttpMethod method, kj::StringPtr url, const kj::HttpHeaders& headers,
      kj::AsyncInputStream& body, Response& response) override {
    KJ_REQUIRE(!used, "a Binding call carries one request");
    used = true;
    const auto source = allocation ? coworkerd::AssetLayer::Source::BINDING : coworkerd::AssetLayer::Source::ASSETS_BINDING;
    if (co_await assets.serve(*version, source, method, coworkerd::requestPath(url), headers, response, deadline)) co_return;
    KJ_ASSERT(allocation.has_value(), "the ASSETS Binding never reaches a Worker");
    auto dispatched = co_await dispatch.dispatch(version, std::move(*allocation), workerId);
    auto ready = kj::mv(dispatched.ready).eagerlyEvaluate([](kj::Exception&&) {});
    auto http = factory.capnpToKj(dispatched.dispatcher.getHttpServiceRequest().send().getHttp());
    co_await http->request(method, url, headers, body, response);
  }

  // A method call on the Binding: the asset layer answers requests, never a method, so the call goes to the Worker.
  kj::Promise<rpc::EventDispatcher::Client> openWorker() {
    KJ_REQUIRE(!used, "a Binding call carries one request");
    used = true;
    KJ_REQUIRE(allocation.has_value(), "the ASSETS Binding has no methods");
    auto dispatched = co_await dispatch.dispatch(version, std::move(*allocation), workerId);
    co_return kj::mv(dispatched.dispatcher);
  }

private:
  std::shared_ptr<coworkerd::AssetReader> reader;
  coworkerd::AssetLayer assets;
  BindingDispatch& dispatch;
  capnp::HttpOverCapnpFactory& factory;
  std::shared_ptr<const VersionDefinition> version;
  std::optional<ChildAllocation> allocation;
  std::string workerId;
  double deadline;
  bool used = false;
};

class AssetFirstDispatcher final: public rpc::EventDispatcher::Server {
public:
  AssetFirstDispatcher(capnp::HttpOverCapnpFactory& factory, kj::Own<AssetFirstHttpService> service)
      : factory(factory), service(std::move(service)) {}
  kj::Promise<void> getHttpService(GetHttpServiceContext context) override {
    KJ_REQUIRE(service.get() != nullptr, "a Binding call carries one request");
    context.initResults(capnp::MessageSize{4, 1}).setHttp(factory.kjToCapnp(kj::mv(service)));
    return kj::READY_NOW;
  }
  // The same event as a method call: it goes to the Worker, since the asset layer has no methods.
  kj::Promise<void> jsRpcSession(JsRpcSessionContext context) override {
    KJ_REQUIRE(service.get() != nullptr, "a Binding call carries one request");
    auto dispatcher = co_await service->openWorker();
    auto opened = dispatcher.jsRpcSessionRequest(capnp::MessageSize{4, 0}).send();
    auto results = context.initResults(capnp::MessageSize{4, 2});
    results.setTopLevel(opened.getTopLevel());
    results.setSession(opened.getSession());
  }
private:
  capnp::HttpOverCapnpFactory& factory;
  kj::Own<AssetFirstHttpService> service;
};

// The receiving loop calls this capability only on a Service Binding's
// Worker route. It owns the original allocation and opens it at most once.
class BindingAfterAssets final: public rpc::EventDispatcher::Server {
public:
  using Open = std::function<kj::Promise<std::optional<rpc::EventDispatcher::Client>>()>;
  explicit BindingAfterAssets(Open open): open(std::move(open)) {}

  kj::Promise<void> getHttpService(GetHttpServiceContext context) override {
    auto start = std::exchange(open, {});
    KJ_REQUIRE(bool(start), "a Binding call carries one request");
    auto dispatched = co_await start();
    if (dispatched) {
      auto result = co_await dispatched->getHttpServiceRequest().send();
      context.getResults().setHttp(result.getHttp());
    }
    // A native open has already given the accepting owner its execution.
  }

private:
  Open open;
};

// A request to a Durable Object (docs/compatibility.md, section 7): from a stateless Worker's namespace Binding, or from
// an object's. In this release the owner of every object is this node: the request runs on the object's durable process
// (ProcessPool::selectDurable: d0, ... by the object's id), which dispatches it to the object's home -- the active
// version of the Worker, its class declared and its namespace active. A durable process being replaced or restarted is
// waited for, at most DURABLE_WAIT_MS within the request's lease. One [do] line per request, with its outcome.
class DurableDispatch final {
public:
  static constexpr double DURABLE_WAIT_MS = 5000;
  DurableDispatch(ServerCore& server, PeerForwarder& peerForwarder, coworkerd::DurableShards& shards,
      coworkerd::DurableLogPort& logPort, coworkerd::AlarmSchedule& alarmSchedule, capnp::HttpOverCapnpFactory& factory,
      const kj::HttpHeaderTable& headerTable, kj::Timer& timer,
      coworkerd::catalog::LiveCatalog<coworkerd::ObjectStore>* catalog, std::filesystem::path restoreScratch)
      : server(server), peerForwarder(peerForwarder), shards(shards), logPort(logPort),
        alarmSchedule(alarmSchedule), factory(factory), headerTable(headerTable), timer(timer),
        namespaces(catalog ? &catalog->dispatch() : nullptr), catalog(catalog),
        restoreScratch(std::move(restoreScratch)) {}

  // A disconnected peer may have left a conditional upload in flight.
  // The owner keeps it and the destination exclusion until settlement.
  kj::Promise<std::optional<int64_t>> copyDatabase(std::string tenant, std::string name,
      std::string id, std::string operation) {
    KJ_REQUIRE(catalog);
    auto& source = catalog->restoreSource();
    // The preview may have loaded the tenant before the reservation
    // was published. Bring that resident through normal catalog admission
    // to at least the published revision. The owner verifies the full
    // reservation again at the term and publication boundaries.
    {
      auto latest = co_await source.read(tenant);
      KJ_REQUIRE(latest.has_value() && latest->tenantId == tenant && latest->status == "active",
          "restore tenant unavailable");
      auto loaded = co_await catalog->restoreBase(tenant, latest->revision);
      auto ticket = std::get_if<coworkerd::catalog::Tenant>(&loaded);
      KJ_REQUIRE(ticket && *ticket && (*ticket)->manifest.revision >= latest->revision &&
          catalog->tenants().isCurrent(*ticket), "restore revision unavailable");
    }
    auto copy = shards.restoreDatabase(source, restorePool(), std::move(tenant),
        std::move(name), std::move(id), std::move(operation)).fork();
    restoreJobs.add(copy.addBranch().ignoreResult());
    co_return co_await copy.addBranch();
  }

  // A preview and a subsequent copy use the same D1 retention policy
  // and worker budget. Neither needs to open the live SQLite database.
  coworkerd::data::RestoreWorkers& restorePool() {
    namespace data = coworkerd::data;
    if (!restoreWorkers) {
      const auto& config = server.placementConfig();
      // With the default four recovery slots two databases can be
      // inspected for one tenant while a second tenant is copying.
      using Workers = data::RestoreWorkers;
      auto slots = config.durableLog.recoverParallelism;
      auto perTenant = (slots + 1) / 2;
      auto bytes = std::min<uint64_t>(config.durableLog.objectBytes, uint64_t(UINT32_MAX) * 65536) +
          Workers::WINDOW_BYTES;
      restoreWorkers.emplace(slots, Workers::Limits{slots, perTenant, slots * bytes, perTenant * bytes},
          config.desiredState.objectStore, restoreScratch, data::D1_RETENTION_MS);
    }
    return *restoreWorkers;
  }

  kj::Promise<coworkerd::data::RestoreSelection> selectRestorePoint(std::string tenant, std::string name,
      coworkerd::data::Database source, coworkerd::data::RestoreAddress address) {
    namespace data = coworkerd::data;
    namespace catalog = coworkerd::catalog;
    KJ_REQUIRE(namespaces != nullptr);
    auto& id = source.object.namespaceId;
    auto binding = [&]() -> kj::Promise<catalog::NamespaceOwner> {
      auto result = co_await namespaces->resolve(id);
      auto owner = std::get_if<catalog::NamespaceOwner>(&result);
      KJ_REQUIRE(owner && owner->database() && owner->registration.tenantId == tenant &&
          owner->classOrDatabase == name, "inactive restore source");
      co_return std::move(*owner);
    };
    auto owner = co_await binding();
    auto& space = owner.registration;
    auto& reader = namespaces->checkedReader();
    KJ_REQUIRE(co_await reader.confirm(id, tenant, {}, space), "restore source removed");
    auto first = owner.tenant->manifest.databases.at(name).restoredAtUnixMs;
    if (data::beforeFirstFile(address, first)) co_return nullptr;
    auto lookup = restorePool().schedule(tenant);
    auto selected = co_await lookup(source, address);
    KJ_REQUIRE(co_await reader.confirm(id, tenant, {}, space), "restore source removed");
    auto current = co_await binding();
    KJ_REQUIRE(current.registration == space &&
        current.tenant->manifest.databases.at(name).restoredAtUnixMs == first, "restore binding changed");
    if (selected) {
      auto& request = selected->request;
      KJ_REQUIRE(request.sourceNamespaceId == id && request.requested == address &&
          request.resolved.database == source, "wrong restore source");
    }
    co_return selected;
  }

  using RemoteOpen = std::function<kj::Promise<InvocationAttempt>(
      std::string, ObjectInvocationData, std::string, double, const VersionDefinition&)>;

  struct Request {
    std::string workerId;
    DurableTarget target;
    // A stateless Worker's call: its child allocation in the caller's call tree. None: an object or node's call.
    std::optional<ChildAllocation> allocation;
    SharedPathTiming timing;
    // An object's call: the calling object. Both empty for a node's SQL or alarm request.
    std::string callerNamespaceId, callerObjectId;
    std::optional<PeerSocketHandoffOffer> peerSocketHandoff;
    BindingDispatch::LocalOpen localOpen;
    RemoteOpen remoteOpen;
    std::optional<coworkerd::catalog::NamespaceOwner> selectedOwner;
    // Node events start their own tree and have no caller allocation.
    std::shared_ptr<const WorkerSource> eventSource;
    SharedVersionPins eventPins;

    const std::shared_ptr<const WorkerSource>& source() const {
      return allocation ? allocation->workerSource : eventSource;
    }
  };

  // A request from a caller on this node -- a stateless Worker's Binding call, or an object's call. The object's shard
  // decides where it runs (durable-shards.h): here when this node holds the shard or takes it now, else on the shard's
  // owner through the peer session, with the shard's epoch this node expects the owner to hold. An open refused or
  // lost before dispatch can refresh the shard route once. Transport failure after dispatch is RESULT_UNCERTAIN.
  kj::Promise<BindingDispatch::Dispatched> dispatch(Request request) {
    const auto started = monotonicTimeMs();
    if (request.target.isDatabase() && !request.target.alarmAtUnixMs && !request.target.sqlDeadline)
      request.target.sqlDeadline = started + coworkerd::SQL_DEADLINE_MS;
    const auto deadline = request.allocation ? request.allocation->expiresAtMonotonicMs : server.rootDeadline();
    const auto workerId = request.workerId;
    Line line{workerId, {}, request.allocation ? "worker" :
        request.callerNamespaceId.empty() && request.callerObjectId.empty() ? "node" : "object", "local", {}};
    auto refused = [&](const InvocationRejection& refusal) {
      server.observeLocalRefusal(refusal, "durableObject");
      log(line, request.target, nullptr, refusal.status, refusal.code, started);
      return BindingDispatch::Dispatched{rejectedDispatcher(factory, headerTable, refusal, deadline)};
    };
    if (request.target.isDatabase() && server.catalogIngress()) {
      if (auto error = co_await resolveDatabase(request)) co_return refused(*error);
    }
    std::string code, reason;
    auto version = checked(request, line, code, reason);
    if (!version) co_return refused(server.refusal(code, reason, code == "DO_HOP_LIMIT" ? 508 : code == "DO_NAMESPACE_UNAVAILABLE" ? 409 : 503));
    if (server.usesDisposableDurableStorage()) {
      if (request.target.isDatabase() || request.target.alarmAtUnixMs) {
        co_return refused(server.refusal("NOT_SUPPORTED", "the durable test role supports object events", 501));
      }
      request.target.shardEpoch = 1;
      request.target.dataEpoch = 1;
      auto ran = co_await runHere(std::move(request), std::move(version), line, started, deadline);
      if (ran.refusal) co_return BindingDispatch::Dispatched{rejectedDispatcher(factory, headerTable, *ran.refusal, deadline)};
      co_return kj::mv(ran.dispatched);
    }
    auto route = co_await shards.route(request.target.namespaceId, request.target.shard);
    for (uint32_t attempt = 1;; ++attempt) {
      if (route.kind == coworkerd::ShardRoute::Kind::REFUSE) {
        shards.countRefusal(route.code);
        shardRefused(request.target, route.code, route.reason, 0, {}, "caller", started);
        co_return refused(server.refusal(route.code, route.reason, route.status));
      }
      if (route.kind == coworkerd::ShardRoute::Kind::LOCAL) {
        request.target.shardEpoch = route.epoch;
        request.target.dataEpoch = route.dataEpoch;
        line.route = "local";
        line.node.clear();
        auto ran = co_await runHere(std::move(request), std::move(version), line, started, deadline);
        if (ran.refusal) co_return BindingDispatch::Dispatched{rejectedDispatcher(factory, headerTable, *ran.refusal, deadline)};
        co_return kj::mv(ran.dispatched);
      }
      // The owner, or the shard's default owner asked to take it (epoch 0).
      const bool designated = route.epoch == 0;
      line.route = "forwarded";
      line.node = route.nodeId;
      request.target.shardEpoch = route.epoch;
      request.target.dataEpoch = route.dataEpoch;
      auto makeInvocation = [&]() {
        return ObjectInvocationData{workerId, request.target, route.epoch, route.nodeEpoch,
            request.allocation, request.callerNamespaceId, request.callerObjectId};
      };
      auto controlOpen = [&]() {
        return peerForwarder.tryOpenObject(route.nodeId, makeInvocation(), *version, route.address);
      };
      auto result = request.remoteOpen && request.target.alarmAtUnixMs == 0
          ? co_await coworkerd::retryStaleDurablePeerOpen(
                request.remoteOpen(route.nodeId, makeInvocation(), route.address, deadline, *version), controlOpen)
          : co_await controlOpen();
      if (!result.failure) {
        shards.forwarded(designated, "accepted");
        // The owner writes the request's own line, with its answer.
        log(line, request.target, nullptr, 0, "", started);
        co_return BindingDispatch::Dispatched{kj::mv(result.dispatcher)};
      }
      const auto failure = *result.failure;
      shards.forwarded(designated, failure.code);
      if (!result.retryable || failure.code == "LEASE_EXPIRED" || attempt >= 2) co_return refused(failure);
      // Refused before it ran, or never sent: its own line, then the owner looked for once more.
      server.observeLocalRefusal(failure, "durableObject");
      log(line, request.target, nullptr, failure.status, failure.code, started);
      line.attempt = attempt + 1;
      const auto previous = route;
      route = co_await shards.route(request.target.namespaceId, request.target.shard);
      // Refresh ownership once, but do not spend a second peer timeout on the same unavailable owner instance.
      // A new owner or epoch can still take the request, since no event has been sent.
      if (failure.code == "PEER_UNAVAILABLE" && route.kind == coworkerd::ShardRoute::Kind::FORWARD &&
          route.nodeId == previous.nodeId && route.nodeEpoch == previous.nodeEpoch && route.epoch == previous.epoch)
        co_return refused(failure);
    }
  }

  struct LocalEventResult {
    std::optional<InvocationRejection> refusal;
    BindingDispatch::Dispatched dispatched{nullptr};
  };

  // Node events never move to another home during admission. Preserve the
  // refusal as data so a socket owner never needs to send a rejected frame.
  kj::Promise<LocalEventResult> prepareLocalEvent(Request request, uint32_t shard, double deadline,
      const coworkerd::DurableAlarm* alarm = nullptr) {
    Line line{request.workerId, {}, "node", "local", {}};
    std::string code, reason;
    auto version = checked(request, line, code, reason);
    if (!version || request.target.shard != shard ||
        shards.heldShardEpoch(request.target.namespaceId, shard) != request.target.shardEpoch) {
      co_return LocalEventResult{version ? server.refusal("DO_SHARD_EPOCH_MISMATCH", "the event shard changed", 409)
                            : server.refusal(code, reason, 409)};
    }
    co_return co_await runHere(std::move(request), std::move(version), line, monotonicTimeMs(), deadline, alarm);
  }

  kj::Promise<coworkerd::AlarmNamespace> resolveAlarm(Request& request, const coworkerd::DurableAlarm& alarm) {
    KJ_REQUIRE(namespaces != nullptr);
    auto lookup = co_await namespaces->resolve(alarm.namespaceId);
    auto space = coworkerd::catalog::alarmNamespace(lookup);
    if (space.status != coworkerd::AlarmNamespace::Status::ACTIVE) co_return space;
    auto& owner = std::get<coworkerd::catalog::NamespaceOwner>(lookup);
    if (!namespaces->alarm(owner, {alarm.namespaceId, alarm.shard},
        alarm.shardEpoch, {alarm.namespaceId, alarm.objectId}, alarm.tenant))
      co_return coworkerd::AlarmNamespace{coworkerd::AlarmNamespace::Status::UNKNOWN, {}};
    request.selectedOwner = std::move(owner);
    co_return space;
  }

  kj::Promise<BindingDispatch::Dispatched> dispatchLocalAlarm(Request request, const coworkerd::DurableAlarm& alarm) {
    const auto deadline = server.rootDeadline();
    std::unique_ptr<coworkerd::catalog::PendingPlacement> placement;
    if (request.selectedOwner && !request.target.isDatabase()) {
      if (auto failure = co_await admitOwner(request, placement, deadline))
        co_return BindingDispatch::Dispatched{rejectedDispatcher(factory, headerTable, *failure, deadline)};
    }
    auto ran = co_await prepareLocalEvent(std::move(request), alarm.shard, deadline, &alarm);
    if (ran.refusal)
      co_return BindingDispatch::Dispatched{rejectedDispatcher(factory, headerTable, *ran.refusal, deadline)};
    co_return kj::mv(ran.dispatched);
  }

  kj::Promise<LocalEventResult> dispatchLocalSocket(DurableSocketEvent event, BindingDispatch::LocalOpen open) {
    auto& object = event.object;
    const auto deadline = server.rootDeadline();
    // Join a switch already in progress, exactly as a matching forward
    // would. Never send a pending socket event to a replacement home.
    auto route = co_await shards.acceptHome(object.namespaceId, object.shard, object.dataEpoch);
    if (route.kind != coworkerd::ShardRoute::Kind::LOCAL || route.dataEpoch != object.dataEpoch)
      co_return LocalEventResult{server.refusal("DO_SHARD_EPOCH_MISMATCH", "the socket home has changed", 409)};
    object.shardEpoch = route.epoch;
    Request request;
    std::unique_ptr<coworkerd::catalog::PendingPlacement> placement;
    if (namespaces) {
      auto lookup = co_await namespaces->resolve(object.namespaceId);
      auto owner = std::get_if<coworkerd::catalog::NamespaceOwner>(&lookup);
      if (!owner || !event.pin || !namespaces->socket(*owner, {object.namespaceId, object.shard},
          object.shardEpoch, {object.namespaceId, object.objectId},
          object.tenant, *event.pin))
        co_return LocalEventResult{server.refusal("DO_NAMESPACE_UNAVAILABLE", "the socket binding is unavailable", 409)};
      request.workerId = owner->worker;
      request.target.className = owner->classOrDatabase;
      request.selectedOwner = std::move(*owner);
      if (auto failure = co_await admitOwner(request, placement, deadline))
        co_return LocalEventResult{std::move(*failure)};
    } else {
      auto owner = server.namespaceOwner(object.namespaceId);
      if (!owner || !owner->active() || owner->isDatabase() || owner->tenant != object.tenant)
        co_return LocalEventResult{server.refusal("DO_NAMESPACE_UNAVAILABLE", "the socket namespace is unavailable", 409)};
      request.workerId = owner->workerId;
      request.target.className = owner->className;
    }
    request.target.namespaceId = object.namespaceId;
    request.target.objectId = object.objectId;
    request.target.tenant = object.tenant;
    request.target.dataEpoch = object.dataEpoch;
    request.target.shardEpoch = object.shardEpoch;
    request.target.socket = std::move(event.socket);
    request.localOpen = std::move(open);
    co_return co_await prepareLocalEvent(std::move(request), object.shard, deadline);
  }

  struct SocketOpen {
    coworkerd::DurableLog::ObjectIdentity object;
    coworkerd::DurableLog::SocketOpenAuthority authority;
  };
  // To be used in the turn in which the answer arrives.
  kj::Promise<std::optional<SocketOpen>> authorizeSocketOpen(rpc::ThreadedSocketOpen::Reader open) {
    const std::string ns = open.getNamespaceId().cStr();
    const std::string id = open.getObjectId().cStr();
    const auto homeEpoch = open.getShardEpoch();
    std::optional<coworkerd::catalog::NamespaceOwner> selected;
    if (namespaces) {
      auto lookup = co_await namespaces->resolve(ns);
      auto owner = std::get_if<coworkerd::catalog::NamespaceOwner>(&lookup);
      if (!owner || !owner->version || owner->database()) co_return std::nullopt;
      selected = std::move(*owner);
    }
    const auto held = [&]() -> std::optional<coworkerd::DurableLog::ObjectIdentity> {
      const auto owner = selected ? std::optional{selected->deployment()} : server.namespaceOwner(ns);
      if (!owner || !owner->active() || owner->isDatabase()) return std::nullopt;
      const auto shard = coworkerd::durableShardOf(id, owner->shards);
      const auto shardEpoch = shards.heldHomeTerm(ns, shard, open.getDataEpoch(), homeEpoch);
      if (!shardEpoch) return std::nullopt;
      if (selected && !namespaces->alarm(*selected, {ns, shard}, shardEpoch,
          {ns, id}, owner->tenant)) return std::nullopt;
      return coworkerd::DurableLog::ObjectIdentity{ns, id, owner->tenant, open.getDataEpoch(), shardEpoch, shard};
    };
    auto object = held();
    if (!object) co_return std::nullopt;
    auto authority = co_await logPort.authorizeSocketOpen(*object, open.getGeneration(), open.getWalOpenId());
    // The shard or the selected view can have left in the meantime.
    auto current = held();
    if (!authority || !current || current->shardEpoch != object->shardEpoch) co_return std::nullopt;
    co_return SocketOpen{std::move(*object), std::move(*authority)};
  }

  // A request another node sent here (PeerServer.openObjectInvocation), expecting this node to hold the object's shard at
  // `expectedEpoch` (0: asking it to take the shard): checked, then run as dispatch() runs one of this node's own. It is
  // never sent on. A refusal comes back as one (nothing ran), the dispatcher otherwise.
  struct Received {
    std::optional<InvocationRejection> refusal;
    kj::Function<kj::Promise<BindingDispatch::Dispatched>()> open;
  };
  kj::Promise<Received> receive(Request request, uint32_t shard, uint64_t expectedEpoch, std::string from) {
    if (server.usesDisposableDurableStorage()) {
      co_return Received{server.refusal("NOT_SUPPORTED", "the durable test role only accepts local dispatch", 501)};
    }
    const auto started = monotonicTimeMs();
    const auto deadline = request.allocation ? request.allocation->expiresAtMonotonicMs : server.rootDeadline();
    Line line{request.workerId, {}, request.allocation ? "worker" :
        request.callerNamespaceId.empty() && request.callerObjectId.empty() ? "node" : "object", "received", from};
    auto refused = [&](const InvocationRejection& refusal) {
      server.observeRefusal(refusal, "peerDurableObject");
      log(line, request.target, nullptr, refusal.status, refusal.code, started);
      return Received{refusal};
    };
    if (!coworkerd::acceptsForwardedAlarm(request.target.alarmAtUnixMs)) {
      co_return refused(server.refusal("NOT_SUPPORTED", "the threaded durable role only accepts local alarm dispatch", 501));
    }
    // The owner admits the namespace for either form of forwarded
    // call, including an actor starting a new tree on a cold node.
    std::unique_ptr<coworkerd::catalog::PendingPlacement> placement;
    if (server.catalogIngress() && (request.allocation || !request.callerObjectId.empty()) &&
        !request.target.isDatabase() && request.target.hops <= MAX_DURABLE_HOPS) {
      KJ_REQUIRE(namespaces != nullptr);
      auto lookup = co_await namespaces->resolve(request.target.namespaceId);
      if (auto error = std::get_if<coworkerd::catalog::LookupError>(&lookup);
          error && *error != coworkerd::catalog::LookupError::NOT_FOUND)
        co_return refused(server.refusal("STORAGE_UNAVAILABLE", "cannot verify the object namespace"));
      if (auto owner = std::get_if<coworkerd::catalog::NamespaceOwner>(&lookup))
        request.selectedOwner = std::move(*owner);
      if (auto failure = co_await admitOwner(request, placement, deadline)) co_return refused(*failure);
      if (request.allocation && requestLeaseEnded(request.allocation->requestLease))
        co_return refused(server.refusal("LEASE_EXPIRED", "lease expired during object lookup", 410));
    }
    if (request.target.isDatabase() && server.catalogIngress()) {
      if (auto error = co_await resolveDatabase(request)) co_return refused(*error);
    }
    std::string code, reason;
    auto version = checked(request, line, code, reason);
    if (!version) co_return refused(server.refusal(code, reason, code == "DO_HOP_LIMIT" ? 508 : code == "DO_NAMESPACE_UNAVAILABLE" ? 409 : 503));
    if (request.target.shard != shard)
      co_return refused(server.refusal("DO_SHARD_EPOCH_MISMATCH", "the request names shard " + std::to_string(shard) +
          " of the object, which this node counts in shard " + std::to_string(request.target.shard), 409));
    auto pendingRoute = shards.accept(request.target.namespaceId, shard, expectedEpoch).fork();
    // A restart can be reclaiming this shard for the proactive healer. Keep
    // immediate route refusals in open(), but do not spend its two-second RPC
    // budget waiting for a slow epoch create. The accepted capability starts
    // no object event until the first dispatcher operation below.
    auto immediate = co_await pendingRoute.addBranch().then([](coworkerd::ShardRoute route) {
      return std::optional<coworkerd::ShardRoute>(std::move(route));
    }).exclusiveJoin(timer.afterDelay(50 * kj::MILLISECONDS).then([]() {
      return std::optional<coworkerd::ShardRoute>{};
    }));
    if (immediate && immediate->kind != coworkerd::ShardRoute::Kind::LOCAL) {
      shards.countRefusal(immediate->code);
      shardRefused(request.target, immediate->code, immediate->reason, expectedEpoch, from, "owner", started);
      co_return refused(server.refusal(immediate->code, immediate->reason, immediate->status));
    }
    auto open = [this, request = std::move(request), version = std::move(version), line, started, deadline,
            placement = std::move(placement), pendingRoute = kj::mv(pendingRoute), shard, expectedEpoch,
            from = std::move(from)]() mutable
            -> kj::Promise<BindingDispatch::Dispatched> {
      auto route = co_await pendingRoute.addBranch().catch_([](kj::Exception&& error) {
        return coworkerd::ShardRoute::refuse(503, "STORAGE_UNAVAILABLE",
            "the shard could not be reclaimed before object dispatch: " + std::string(error.getDescription().cStr()));
      });
      if (route.kind != coworkerd::ShardRoute::Kind::LOCAL) {
        shards.countRefusal(route.code);
        shardRefused(request.target, route.code, route.reason, expectedEpoch, from, "owner", started);
        auto refusal = server.refusal(route.code, route.reason, route.status);
        server.observeRefusal(refusal, "peerDurableObject");
        log(line, request.target, nullptr, refusal.status, refusal.code, started);
        co_return BindingDispatch::Dispatched{rejectedDispatcher(factory, headerTable, refusal, deadline)};
      }
      request.target.shardEpoch = route.epoch;request.target.dataEpoch = route.dataEpoch;
      auto ran = co_await runHere(std::move(request), std::move(version), line, started, deadline);
      if (ran.refusal) co_return BindingDispatch::Dispatched{
          rejectedDispatcher(factory, headerTable, *ran.refusal, deadline)};
      co_return kj::mv(ran.dispatched);
    };
    co_return Received{std::nullopt, kj::mv(open)};
  }

private:
  // What the request's [do] line says besides the target: the caller's Worker and version, who called ("worker" or
  // "object" or "node"), where it ran ("local": here, for a caller here; "forwarded": sent to the owner `node`; "received": sent here
  // by `node`).
  struct Line {
    std::string workerId, versionId, caller, route, node;
    uint32_t attempt = 1;
    // How long the object's rebuild from its replicated history took, when this request waited for one.
    double recovered = 0;
    bool retriedOpen = false;
  };
  // The checks before the shard: the hop limit, the version and its class's namespace, the tenant; the object's shard.
  kj::Promise<std::optional<InvocationRejection>> resolveDatabase(Request& request) {
    KJ_REQUIRE(namespaces != nullptr);
    auto& target = request.target;
    auto lookup = co_await namespaces->resolve(target.namespaceId);
    if (auto error = std::get_if<coworkerd::catalog::LookupError>(&lookup);
        error && *error != coworkerd::catalog::LookupError::NOT_FOUND)
      co_return server.refusal("STORAGE_UNAVAILABLE", "cannot verify the database namespace");
    auto owner = std::get_if<coworkerd::catalog::NamespaceOwner>(&lookup);
    if (!owner || !owner->database() || owner->registration.tenantId != target.tenant ||
        owner->classOrDatabase != target.database ||
        (request.source() && !coworkerd::data::bindsDatabase(*request.source(),
            target.tenant, target.database, target.namespaceId)))
      co_return server.refusal("DO_NAMESPACE_UNAVAILABLE", "the database binding is unavailable", 409);
    request.selectedOwner = std::move(*owner);
    co_return std::nullopt;
  }

  // Forwarded calls, alarms and socket events need the owner's active
  // version and service bindings. Keep the placement until local admission.
  kj::Promise<std::optional<InvocationRejection>> admitOwner(Request& request,
      std::unique_ptr<coworkerd::catalog::PendingPlacement>& placement, double deadline) {
    auto* catalog = server.catalogIngress();
    KJ_REQUIRE(catalog != nullptr);
    auto pins = request.selectedOwner ? coworkerd::data::forwardedRootPins(catalog->installedRuntime(),
        *request.selectedOwner, request.workerId, request.target.className) : nullptr;
    if (!pins) co_return server.refusal("DO_NAMESPACE_UNAVAILABLE",
        "the Worker is not active for this Durable Object namespace", 409);
    auto prepared = co_await catalog->receiveUntil(request.workerId, pins, timer, deadline);
    if (auto error = std::get_if<coworkerd::catalog::Refusal>(&prepared)) {
      auto failure = server.refusal(error->code, error->reason, error->status);
      failure.retryable = error->retryable;
      co_return failure;
    }
    auto& admitted = std::get<coworkerd::catalog::ReceivedWorker>(prepared);
    placement = std::move(admitted.placement);
    if (request.allocation) {
      request.allocation->workerSource = std::move(admitted.source);
      request.allocation->pins = std::move(pins);
    } else {
      request.eventSource = std::move(admitted.source);
      request.eventPins = std::move(pins);
    }
    co_return std::nullopt;
  }

  std::shared_ptr<const VersionDefinition> checked(Request& request, Line& line, std::string& code,
      std::string& reason) {
    auto& target = request.target;
    if (target.hops > MAX_DURABLE_HOPS) {
      code = "DO_HOP_LIMIT";
      reason = "more than " + std::to_string(MAX_DURABLE_HOPS) + " Durable Object calls in a row (an object calling an object, ...)";
      return nullptr;
    }
    std::shared_ptr<const VersionDefinition> version;
    uint32_t shardCount = 0;
    if (target.isDatabase()) {
      const auto owner = server.databaseNamespace(target);
      if (!owner || owner->tenant != coworkerd::tenantOf(request.workerId)) {
        code = "DO_NAMESPACE_UNAVAILABLE";
        reason = "the database namespace is unavailable";
        return nullptr;
      }
      target.platformClass = owner->platformClass;
      shardCount = server.catalogIngress() ? owner->shards : 1;
      version = server.databaseVersion(owner->tenant);
    } else if (server.catalogIngress()) {
      auto source = request.source();
      auto owner = source ? server.catalogClass(*source, request.workerId, target) : std::nullopt;
      if (!owner) {
        code = "DO_NAMESPACE_UNAVAILABLE";
        reason = "the admitted Worker is not active for this Durable Object namespace";
        return nullptr;
      }
      shardCount = owner->shards;
      target.platformClass = owner->platformClass;
      version = std::shared_ptr<const VersionDefinition>(source, &source->version());
    } else {
      version = server.durableVersion(request.workerId, target, code, reason);
      target.platformClass = server.platformClassFor(request.workerId, target);
      shardCount = server.durableShardCount(request.workerId, target.className);
    }
    if (!version) return nullptr;
    line.workerId = version->workerId;
    line.versionId = version->versionId;
    if (const auto unavailable = server.tenantUnavailable(coworkerd::tenantOf(version->workerId)); !unavailable.empty()) {
      code = "TENANT_UNAVAILABLE";
      reason = unavailable;
      return nullptr;
    }
    // A database has one root. Its registration determines that root's shard.
    target.shard = coworkerd::durableShardOf(target.objectId, shardCount);
    return version;
  }

  // The request on this node's durable process for the object (the shard is this node's).
  kj::Promise<LocalEventResult> runHere(Request request, std::shared_ptr<const VersionDefinition> version, Line line, double started,
      double deadline, const coworkerd::DurableAlarm* alarm = nullptr,
      std::shared_ptr<coworkerd::ProcessCall> retired = {}) {
    const auto target = request.target;
    const bool disposable = server.usesDisposableDurableStorage();
    const auto requestedVersion = version;
    const auto nodeEpoch = std::strtoull(server.epoch().c_str(), nullptr, 10);
    auto refused = [&](const InvocationRejection& refusal) {
      server.observeLocalRefusal(refusal, "durableObject");
      log(line, target, nullptr, refusal.status, refusal.code, started);
      return LocalEventResult{refusal};
    };
    if (target.platformClass) {
      const auto* definition = server.platformDefinition(target.platformClass->definition);
      if (definition == nullptr)
        co_return refused(server.refusal("DO_NAMESPACE_UNAVAILABLE", "the platform definition is unavailable", 409));
      auto platformVersion = definition->version(coworkerd::tenantOf(version->workerId));
      // The owner selected the database's accounting identity. The platform supplies its code and copy fingerprint.
      if (target.isDatabase()) platformVersion.workerId = version->workerId;
      version = std::make_shared<const VersionDefinition>(std::move(platformVersion));
      line.workerId = version->workerId;
      line.versionId = version->versionId;
    }
    if (alarm == nullptr && !coworkerd::acceptsForwardedAlarm(target.alarmAtUnixMs)) {
      co_return refused(server.refusal("NOT_SUPPORTED", "the threaded durable role only accepts local alarm dispatch", 501));
    }
    const auto objectKey = target.key();
    const coworkerd::DurableLog::ObjectIdentity object{target.namespaceId, target.objectId,
        coworkerd::tenantOf(version->workerId), target.dataEpoch, target.shardEpoch, target.shard};
    if (auto recovering = server.durableCloseRecoveryRefusal(objectKey)) co_return refused(*recovering);
    // This machine's files for the object are brought up to date with its replicated history first: a shard taken
    // over from another node, or an object whose write was not confirmed, is rebuilt before it serves anything
    // (node/durable-log.h). The object's data is its log, not this machine's files.
    // Recovery brings files up to date; the selected dispatch writes its open marker only after catalog checks.
    if (target.alarmAtUnixMs) {
      if (auto capacity = server.admission(version->workerId, false, deadline,
              false, false, &target)) co_return refused(*capacity);
    }
    if (!disposable) {
      auto ready = co_await logPort.openObject(object, nodeEpoch);
      if (!ready.ready) {
        line.recovered = ready.elapsedMs;
        co_return refused(server.refusal(ready.code, ready.reason, ready.status));
      }
      if (ready.rebuilt) line.recovered = ready.elapsedMs;
    }
    if (target.platformClass && target.sqlDeadline && monotonicTimeMs() >= *target.sqlDeadline)
      co_return refused(server.refusal("SQL_LIMIT_EXCEEDED", coworkerd::SQL_DEADLINE_REASON));
    // Recovery may close the durable process to discard refused local frames. Wait for its replacement after
    // rebuilding as well as after an independent restart, before admission or opening the event.
    const auto waitUntil = std::min(deadline, monotonicTimeMs() + DURABLE_WAIT_MS);
    while (!target.alarmAtUnixMs && !server.durableReady(objectKey) && monotonicTimeMs() < waitUntil) {
      if (auto recovering = server.durableCloseRecoveryRefusal(objectKey)) co_return refused(*recovering);
      co_await server.clock().afterDelay(10 * kj::MILLISECONDS);
    }
    auto admitted = co_await server.admit(version->workerId, false, deadline, false, false,
        &target);
    if (admitted.refused) co_return refused(*admitted.refused);
    auto slot = std::move(admitted.slot);
    slot->durable = true;
    slot->durableObject = object;
    if (!disposable) slot->durableLog = &logPort;
    slot->timing = request.timing;
    // The admitting daemon serves platform packages directly to the durable kernel.
    if (!target.isDatabase() && !target.platformClass) {
      auto unavailable = co_await (server.catalogIngress()
          ? server.prepareWorkerCode(*version, deadline, *slot, request.source())
          : server.ensureCode(*version, deadline, true));
      if (!unavailable.empty()) {
        server.rejectVersionUnavailable(unavailable);
        co_return refused(server.refusal("VERSION_UNAVAILABLE", unavailable, 409));
      }
      if (auto missing = server.secretRefusal(*version, false, true, slot->workerSource.get()))
        co_return refused(*missing);
    }
    // A call another node sent carries no lock table: its lease names the object's version here.
    if (request.allocation && !request.allocation->pins)
      request.allocation->pins = std::make_shared<const VersionPins>(VersionPins{{version->workerId, coworkerd::versionPin(*version)}});
    auto current = co_await server.admit(version->workerId, false,
        deadline, false, false, &target, slot);
    if (current.refused) co_return refused(*current.refused);
    if (request.selectedOwner && !co_await coworkerd::data::reselectRoot(*namespaces, *request.selectedOwner))
      co_return refused(server.refusal("DO_NAMESPACE_UNAVAILABLE", "the object binding changed during admission", 409));
    // What the node alone knows. The log cannot judge it, so it is compared again in the turn of the log's last answer.
    auto lost = [&]() -> std::optional<InvocationRejection> {
      const bool held = disposable || shards.heldShardEpoch(target.namespaceId, target.shard) == target.shardEpoch;
      if (alarm && (!held || !alarmSchedule.alarmFireIsCurrent(*alarm)))
        return server.refusal("DO_ALARM_STALE", "the alarm lost its dispatch authority", 409);
      if (!held) return server.refusal("DO_SHARD_EPOCH_MISMATCH", "the object's shard changed before dispatch", 409);
      if (request.selectedOwner && !namespaces->forwarded(*request.selectedOwner,
          {target.namespaceId, target.shard}, target.shardEpoch,
          {target.namespaceId, target.objectId},
          {object.tenant, requestedVersion->workerId, target.className, target.database, "active",
              request.selectedOwner->registration.shards, target.isDatabase() ? target.platformClass : std::nullopt},
          target.isDatabase() ? nullptr : &request.source()->bound().pin))
        return server.refusal("DO_NAMESPACE_UNAVAILABLE", "the object binding changed before dispatch", 409);
      if (request.allocation && requestLeaseEnded(request.allocation->requestLease)) {
        server.rejectExpiredLease("lease expired before object execution");
        return server.refusal("LEASE_EXPIRED", "lease expired before object execution", 410);
      }
      if (target.platformClass && target.sqlDeadline && monotonicTimeMs() >= *target.sqlDeadline)
        return server.refusal("SQL_LIMIT_EXCEEDED", coworkerd::SQL_DEADLINE_REASON);
      return std::nullopt;
    };
    if (auto refusal = lost()) co_return refused(*refusal);
    if (target.alarmAtUnixMs) alarmSchedule.alarmCapacityAvailable(server.durableProcessFor(target.key()));
    // A request that was not sent may be prepared once more, while its caller still waits.
    auto mayRetry = [&]() {
      return !line.retriedOpen && (!request.allocation || !requestLeaseEnded(request.allocation->requestLease)) &&
          remainingLeaseMs(deadline) > 0;
    };
    try {
      if (target.isDatabase()) {
        if (const auto* test = std::getenv("COWORKERD_DO_TEST_LIFECYCLE_DIR")) {
          const auto gate = fs::path(test) / "hold-durable-process-selection";
          std::error_code error;
          if (fs::exists(gate, error)) {
            std::cout << "[durable-process-test] selection held" << std::endl;
            auto& timer = server.clock();
            co_await timer.timeoutAfter(8 * kj::SECONDS, waitForSocketTestGate(timer, gate));
          }
        }
      }
      auto prepared = server.prepareDurable(*version, target, *slot, retired.get(),
          target.platformClass && !target.isDatabase() ? request.source() : nullptr);
      coworkerd::DurableLogPort::ObjectReservation place;
      if (!prepared.process->threadedDurableTestRole()) {
        place = co_await logPort.reserveObject(object, nodeEpoch, prepared.process->processId,
            prepared.process->generation, slot->durableDefinition);
        if (auto refusal = lost()) co_return refused(*refusal);
      }
      auto preparation = server.prepareDurableExecution(version, target, request.allocation, slot, std::move(prepared), kj::mv(place),
          retired.get(), bool(request.localOpen), request.eventPins);
      auto opened = request.localOpen ? co_await request.localOpen(kj::mv(preparation), slot)
          : server.startExecutionPreparation(kj::mv(preparation));
      // A durable HTTP response can return admission before this activity ends.
      slot->beginObjectActivity(target.key(), target.hops);
      slot->outcome = [this, line, target, process = slot->process, started](uint status, const std::string& code) {
        log(line, target, process.get(), status, code, started);
      };
      if (slot->process->threadedDurableRole()) {
        // The child can confirm refusal in the raw admission reply or before issuing the event dispatcher.
        const auto reason = co_await kj::mv(opened.preExecutionRefusal);
        if (reason != coworkerd::PreExecutionRefusal::NONE) {
          slot->outcome = {};
          slot->decide(false);
          auto refusal = server.durableStartRefusal(reason);
          server.observeLocalRefusal(refusal, "durableObject");
          slot->report(refusal.status, refusal.code);
          log(line, target, slot->process.get(), refusal.status, refusal.code, started);
          if (refusal.code == "LOAD_FAILED") {
            server.loadFailed(*version, refusal, server.placementConfig().serverId, "durableObject", false);
          }
          const bool retryWal = reason == coworkerd::PreExecutionRefusal::WAL_UNAVAILABLE &&
              line.attempt == 1 && request.allocation && request.allocation->requestLease;
          if ((retryWal || reason == coworkerd::PreExecutionRefusal::RETIRING) && mayRetry()) {
            auto previous = retryWal ? nullptr : slot->process;
            slot->finish();
            line.retriedOpen = true;
            ++line.attempt;
            co_return co_await runHere(std::move(request), requestedVersion, std::move(line),
                started, deadline, alarm, std::move(previous));
          }
          if (target.socket) co_return LocalEventResult{std::move(refusal)};
          co_return LocalEventResult{std::nullopt, {rejectedDispatcher(factory, headerTable, refusal, deadline, target.isDatabase())}};
        }
        slot->decide(true);
      }
      // A pre-dispatch retry can still use the original peer offer. Once a
      // native attempt can serve the request, only its response may take it.
      if (request.peerSocketHandoff) {
        slot->peerSocketHandoff = std::move(request.peerSocketHandoff);
      } else if (request.allocation && request.callerObjectId.empty()) {
        slot->socketHandoffParent = server.socketHandoffParent(*request.allocation);
      }
      co_return LocalEventResult{std::nullopt, BindingDispatch::Dispatched{std::move(opened.dispatcher), std::move(opened.ready)}};
    } catch (const coworkerd::DurableAttemptMemoryRefused&) {
      co_return refused(server.durableStartRefusal(
          coworkerd::PreExecutionRefusal::CAPACITY, "node attempt memory"));
    } catch (const DurableDispatchRefused& failure) {
      if (!failure.result.notReady || !mayRetry())
        co_return refused(server.refusal(failure.result.code, failure.result.reason, failure.result.status));
    } catch (const ProcessUnavailable& error) {
      // Nothing was sent: the durable process is not ready, or the secret dictionary could not take the values.
      const auto contract = coworkerd::durablePreparationRefusal(error.completionMemory, error.secretDictionary,
          error.reason, server.durableProcessFor(target.key()));
      auto result = server.refusal(contract.code, contract.reason, contract.status);
      result.notExecuted = contract.notExecuted; result.retryable = contract.retryable;
      co_return refused(result);
    }
    // Between the two questions to the log the object or its process stopped being ready.
    slot->finish();
    line.retriedOpen = true;
    ++line.attempt;
    co_return co_await runHere(std::move(request), requestedVersion, std::move(line), started, deadline, alarm);
  }

  // [do-shard] refused: a request to an object of the shard turned away for its ownership -- at the caller's node (no owner
  // could be had, or this node's own state forbids it) or at the node it was sent to (`from`, with the epoch it expected).
  void shardRefused(const DurableTarget& target, const std::string& code, const std::string& reason, uint64_t expectedEpoch,
      const std::string& from, const char* side, double started) {
    std::cout << std::setprecision(6) << "[do-shard] {\"nodeId\":\"" << jsonEscape(server.placementConfig().serverId)
              << "\",\"event\":\"refused\",\"namespaceId\":\"" << target.namespaceId.substr(0, 12) << "\",\"shard\":" << target.shard
              << ",\"side\":\"" << side << "\",\"code\":\"" << jsonEscape(code) << "\",\"expectedEpoch\":\"" << expectedEpoch
              << "\",\"from\":\"" << jsonEscape(from) << "\",\"reason\":\"" << jsonEscape(cleanReason(reason)) << "\",\"elapsedMs\":"
              << monotonicTimeMs() - started << ",\"observedAtUnixMs\":" << wallTimeMsForTest() << "}" << std::endl;
  }

  // [do]: the object's class and the first 12 hexadecimal digits of its namespace and id, its shard and the shard's epoch,
  // how many calls led to it, where it ran (the route and the other node), its process, and the outcome -- the response's
  // status, the code of a refusal or of the limit that ended it; a request sent to its owner has status 0 here and its own
  // line on the owner.
  void log(const Line& line, const DurableTarget& target, const coworkerd::ProcessCall* process, uint status, const std::string& code,
      double started) {
    if (process != nullptr && process->preExecutionRefusal == coworkerd::PreExecutionRefusal::NONE &&
        !process->threadedDurableTestRole() && status >= 500)
      logPort.objectFailed(target.namespaceId, target.objectId, target.shardEpoch, "request",
          code.empty() ? "HTTP " + std::to_string(status) : code);
    std::cout << std::setprecision(17) << "[do] {\"nodeId\":\"" << jsonEscape(server.placementConfig().serverId) << "\",\"workerId\":\""
              << jsonEscape(line.workerId) << "\",\"versionId\":\"" << jsonEscape(line.versionId) << "\",\"className\":\""
              << jsonEscape(target.className) << "\",\"namespaceId\":\"" << target.namespaceId.substr(0, 12) << "\",\"objectId\":\""
              << target.objectId.substr(0, 12) << "\",\"shard\":" << target.shard << ",\"shardEpoch\":\"" << target.shardEpoch
              << "\",\"hops\":" << target.hops << ",\"caller\":\"" << line.caller << "\",\"route\":\"" << line.route << "\",\"node\":\""
              << jsonEscape(line.node) << "\",\"attempt\":" << line.attempt << ",\"recoveredMs\":" << line.recovered
              << ",\"invocationId\":\""
              << (process ? jsonEscape(process->invocationId) : std::string())
              << "\",\"processId\":\"" << (process ? process->processId : std::string()) << "\",\"processGeneration\":"
              << (process ? process->generation : 0) << ",\"status\":" << status
              << ",\"code\":" << (code.empty() ? std::string("null") : "\"" + jsonEscape(code) + "\"") << ",\"elapsedMs\":"
              << monotonicTimeMs() - started << ",\"observedAtUnixMs\":" << wallTimeMsForTest() << "}" << std::endl;
  }
  ServerCore& server;
  PeerForwarder& peerForwarder;
  coworkerd::DurableShards& shards;
  coworkerd::DurableLogPort& logPort;
  coworkerd::AlarmSchedule& alarmSchedule;
  capnp::HttpOverCapnpFactory& factory;
  const kj::HttpHeaderTable& headerTable;
  kj::Timer& timer;
  coworkerd::catalog::NamespaceDispatch* namespaces;
  coworkerd::catalog::LiveCatalog<coworkerd::ObjectStore>* catalog;
  std::filesystem::path restoreScratch;
  std::optional<coworkerd::data::RestoreWorkers> restoreWorkers;
  struct RestoreErrors final: kj::TaskSet::ErrorHandler {
    void taskFailed(kj::Exception&& e) override { KJ_LOG(WARNING, "database restore incomplete", e); }
  } restoreErrors;
  kj::TaskSet restoreJobs{restoreErrors};
};

kj::Promise<void> PeerRpcService::restoreDatabase(std::string tenant, std::string name,
    std::string id, std::string operation, Response& response) {
  std::optional<int64_t> first;
  bool failed = false;
  try {
    first = co_await durable.copyDatabase(std::move(tenant), std::move(name), id, operation);
  } catch (const kj::Exception&) {
    failed = true;
  }
  if (failed) co_return co_await sendJson(response, 503, "Service Unavailable",
      R"({"code":"STORAGE_UNAVAILABLE","retryable":true,"reason":"cannot verify restore copy"})");
  if (!first) co_return co_await sendJson(response, 409, "Conflict", R"({"code":"RESTORE_NOT_OWNER"})");
  co_await sendJson(response, 200, "OK", R"({"namespaceId":)" + coworkerd::json::quote(id) +
      R"(,"operationId":)" + coworkerd::json::quote(operation) +
      R"(,"firstFileUnixMs":)" + coworkerd::json::quote(std::to_string(*first)) + "}");
}

kj::Promise<void> PeerRpcService::restorePoint(std::string tenant, std::string name,
    std::string id, std::string input, Response& response) {
  namespace data = coworkerd::data;
  data::Database source{{id, coworkerd::state::databaseRootId(id)}, 0};
  auto address = data::restoreAddress(source, input);
  data::RestoreSelection selected;
  bool failed = false;
  try {
    selected = co_await durable.selectRestorePoint(std::move(tenant), std::move(name),
        std::move(source), std::move(address));
  } catch (const kj::Exception&) {
    failed = true;
  }
  if (failed) co_return co_await sendJson(response, 503, "Service Unavailable",
      R"({"code":"STORAGE_UNAVAILABLE","retryable":true,"reason":"cannot verify restore source"})");
  if (!selected) co_return co_await sendJson(response, 404, "Not Found",
      R"({"code":"RESTORE_POINT_NOT_FOUND"})");
  co_await sendJson(response, 200, "OK", data::restorePointJson(*selected));
}

// One request the node makes of an object itself, through the ordinary dispatch: the shard's owner runs it, which
// may be another node. There is no caller's call tree, so it opens one of its own, as an object's call does.
kj::Promise<CollectedResponse> collectObjectResponse(BindingDispatch::Dispatched dispatched,
    capnp::HttpOverCapnpFactory& factory, const kj::HttpHeaderTable& headerTable, kj::StringPtr path, std::string body) {
  auto ready = kj::mv(dispatched.ready).eagerlyEvaluate([](kj::Exception&&) {});
  auto getHttp = dispatched.dispatcher.getHttpServiceRequest().send();
  auto service = factory.capnpToKj(getHttp.getHttp());
  co_return co_await coworkerd::postToObject(*service, headerTable, path,
      kj::arrayPtr(body.data(), body.size()).asBytes(), "application/json");
}

kj::Promise<CollectedResponse> askObject(DurableDispatch& durable, capnp::HttpOverCapnpFactory& factory,
    const kj::HttpHeaderTable& headerTable, DurableDispatch::Request request, kj::StringPtr path, std::string body) {
  co_return co_await collectObjectResponse(co_await durable.dispatch(std::move(request)), factory, headerTable,
      path, std::move(body));
}

// The path the runtime answers for an alarm, and for one SQL statement on a database's object.
// Absolute: the runtime remakes the request for the object's facet, and a Request is made from a full URL.
constexpr const char* DURABLE_ALARM_PATH = "http://coworkerd-node/__coworkerd/durable-alarm";
// The object answers D1's own protocol, so a statement from the control plane goes to /query like one from a
// d1_databases Binding does (src/cloudflare/internal/d1-api.ts).

// Fires one object's alarm. The firing is a request to the object like any other: its Worker's active version and
// class, admission, the CPU topped up for the event, a lease of its own, its lines kept and one [do] line. The
// answer says what the object's own database held -- that is the truth, so a schedule that has fallen behind it
// fires nothing and is corrected instead.
coworkerd::AlarmNamespace alarmNamespaceStatus(ServerCore& server, const std::string& ns) {
  using Status = coworkerd::AlarmNamespace::Status;auto owner = server.namespaceOwner(ns);
  if (!owner) return {Status::UNKNOWN, {}};
  if (owner->status == "deleting" || owner->status == "deleted") return {Status::DELETED, owner->tenant};
  if (!owner->active()) return {Status::PAUSED, owner->tenant};
  if (!owner->isDatabase()) {
    DurableTarget target;target.namespaceId = ns;target.className = owner->className;
    std::string code, reason;
    if (!server.durableVersion(owner->workerId, target, code, reason)) return {Status::PAUSED, owner->tenant};
  }
  return {Status::ACTIVE, owner->tenant};
}
bool alarmCapacityRefusal(const std::string& code, const std::string& reason) {
  return code == "OVERLOADED" || code == "PROCESS_UNAVAILABLE" ||
      (code == "DO_UNAVAILABLE" && reason.starts_with("the durable process of this object ("));
}
kj::Promise<coworkerd::AlarmResult> fireDurableAlarm(DurableDispatch& durable, ServerCore& server,
    coworkerd::DurableShards& shards, coworkerd::DurableLogPort& logPort, coworkerd::AlarmSchedule& alarmSchedule,
    capnp::HttpOverCapnpFactory& factory, const kj::HttpHeaderTable& headerTable, coworkerd::DurableAlarm alarm) {
  DurableDispatch::Request request;
  const auto space = server.catalogIngress() ? co_await durable.resolveAlarm(request, alarm)
      : alarmNamespaceStatus(server, alarm.namespaceId);
  if (space.status != coworkerd::AlarmNamespace::Status::ACTIVE)
    co_return coworkerd::AlarmResult{space.status == coworkerd::AlarmNamespace::Status::DELETED
        ? coworkerd::AlarmOutcome::DELETED : coworkerd::AlarmOutcome::NAMESPACE_WAIT, 0, "alarm namespace is not active yet"};
  auto owner = request.selectedOwner ? std::optional(request.selectedOwner->deployment())
      : server.namespaceOwner(alarm.namespaceId);
  KJ_REQUIRE(owner.has_value());
  request.workerId = owner->isDatabase()
      ? owner->tenant + "/" + coworkerd::DATABASE_WORKER_NAME
      : owner->workerId;
  request.target.namespaceId = alarm.namespaceId;
  request.target.objectId = alarm.objectId;
  request.target.className = owner->className;
  request.target.tenant = owner->tenant;
  request.target.database = owner->database;
  request.target.alarmAtUnixMs = alarm.atUnixMs;
  request.target.alarmRetryCount = alarm.retryCount;
  request.target.alarmFacetId = alarm.facetId;
  request.target.clearAlarm = alarm.clear;
  const auto destination = server.durableProcessFor(request.target.key());
  auto capacityResult = [&destination](std::string code, std::string reason) {
    coworkerd::AlarmResult result{coworkerd::AlarmOutcome::DEFERRED, 0, std::move(reason)};
    result.capacityKey = code == "OVERLOADED" ? "node" : "process:" + destination;
    result.capacityObservedMs = monotonicTimeMs();return result;
  };
  if (auto capacity = server.admission(request.workerId, false, server.rootDeadline(), false, false, &request.target)) {
    if (alarmCapacityRefusal(capacity->code, capacity->reason)) co_return capacityResult(capacity->code, capacity->reason);
    co_return coworkerd::AlarmResult{coworkerd::AlarmOutcome::UNAVAILABLE, 0, capacity->reason};
  }
  alarmSchedule.alarmCapacityAvailable(destination);
  auto route = co_await shards.route(alarm.namespaceId, alarm.shard);
  if (route.kind != coworkerd::ShardRoute::Kind::LOCAL || route.epoch != alarm.shardEpoch ||
      (alarm.dataEpoch && route.dataEpoch != alarm.dataEpoch))
    co_return coworkerd::AlarmResult{coworkerd::AlarmOutcome::UNAVAILABLE, 0, "the alarm is no longer held locally"};
  coworkerd::DurableLog::ObjectIdentity identity{alarm.namespaceId, alarm.objectId, owner->tenant,
      route.dataEpoch, route.epoch, alarm.shard};
  alarmSchedule.alarmOpening(identity);
  auto ready = co_await logPort.openObject(identity, std::strtoull(server.epoch().c_str(), nullptr, 10));
  if (!ready.ready) {
    if (ready.code == "DO_ALARM_REBUILDING") {
      coworkerd::AlarmResult result{coworkerd::AlarmOutcome::REBUILDING};
      result.resume = logPort.waitForAlarmRebuild(identity);co_return kj::mv(result);
    }
    co_return coworkerd::AlarmResult{coworkerd::AlarmOutcome::UNAVAILABLE, 0, ready.reason};
  }
  alarmSchedule.objectLocal(identity, true);
  CollectedResponse answer;
  try {
    request.target.shardEpoch = route.epoch;
    request.target.dataEpoch = route.dataEpoch;
    auto dispatched = co_await durable.dispatchLocalAlarm(std::move(request), alarm);
    answer = co_await collectObjectResponse(kj::mv(dispatched), factory, headerTable, DURABLE_ALARM_PATH, "{}");
  } catch (const kj::Exception& error) {
    co_return coworkerd::AlarmResult{coworkerd::AlarmOutcome::UNAVAILABLE, 0,
        std::string(error.getDescription().cStr())};
  }
  if (answer.overflowed)
    co_return coworkerd::AlarmResult{coworkerd::AlarmOutcome::UNAVAILABLE, 0, CollectedResponse::OVERFLOW_REASON};
  // Tenant code that cannot load is a handler failure too; platform refusals count against nothing.
  std::string outcome, reason, code, category;
  uint64_t atUnixMs = 0;
  try {
    capnp::MallocMessageBuilder message;
    auto value = message.initRoot<capnp::JsonValue>();
    capnp::JsonCodec().decodeRaw(kj::arrayPtr(answer.body.data(), answer.body.size()), value);
    auto reader = value.asReader();
    if (auto field = coworkerd::json::field(reader, "outcome"); field.isString()) outcome = field.getString().cStr();
    if (auto field = coworkerd::json::field(reader, "reason"); field.isString()) reason = field.getString().cStr();
    if (auto field = coworkerd::json::field(reader, "code"); field.isString()) code = field.getString().cStr();
    if (auto field = coworkerd::json::field(reader, "category"); field.isString()) category = field.getString().cStr();
    if (auto field = coworkerd::json::field(reader, "atUnixMs"); field.isNumber() && field.getNumber() > 0)
      atUnixMs = uint64_t(field.getNumber());
  } catch (const kj::Exception&) {
    outcome.clear();
  }
  if (outcome == "fired") co_return coworkerd::AlarmResult{coworkerd::AlarmOutcome::FIRED, 0, {}};
  if (outcome == "cleared") co_return coworkerd::AlarmResult{coworkerd::AlarmOutcome::CLEARED, 0, {}};
  if (outcome == "stop") co_return coworkerd::AlarmResult{coworkerd::AlarmOutcome::STOP, 0, {}};
  if (outcome == "notDue") co_return coworkerd::AlarmResult{coworkerd::AlarmOutcome::NOT_DUE, atUnixMs, {}};
  if (outcome == "failed") co_return coworkerd::AlarmResult{coworkerd::AlarmOutcome::FAILED, 0, reason};
  if (code == "DO_ALARM_REBUILDING") {
    coworkerd::AlarmResult result{coworkerd::AlarmOutcome::REBUILDING};
    result.resume = logPort.waitForAlarmRebuild(identity);co_return kj::mv(result);
  }
  if (alarmCapacityRefusal(code, reason)) co_return capacityResult(code, reason);
  if (coworkerd::alarmAnswerFailed(answer.status, code, category))
    co_return coworkerd::AlarmResult{coworkerd::AlarmOutcome::FAILED, 0, reason};
  co_return coworkerd::AlarmResult{coworkerd::AlarmOutcome::UNAVAILABLE, 0,
      reason.empty() ? "the object answered " + std::to_string(answer.status) : reason};
}

// Admission needs the object, delivery position and frame metadata only. In
// particular it cannot retain the decoder buffer or release its byte credit.
kj::Promise<DurableDispatch::LocalEventResult> prepareDurableSocket(
    DurableDispatch& durable, ServerCore& server, coworkerd::ManagedWebSocketDelivery frame,
    BindingDispatch::LocalOpen open, kj::Own<WebSocketRelay::SocketDelivery>* completion = nullptr) {
  auto event = [&]() -> std::optional<DurableSocketEvent> {
    auto* relay = dynamic_cast<WebSocketRelay*>(server.webSockets().managedSocket(frame.id));
    if (!relay) return std::nullopt;
    auto claimed = relay->beginDelivery(frame);
    if (claimed && completion) *completion = relay->holdDelivery(frame);
    return claimed;
  }();
  if (!event)
    co_return DurableDispatch::LocalEventResult{server.refusal("DO_UNAVAILABLE", "the socket frame is no longer pending", 409)};
  co_return co_await durable.dispatchLocalSocket(std::move(*event), std::move(open));
}

kj::Promise<DurableSocketResult> deliverDurableSocket(
    kj::Promise<DurableDispatch::LocalEventResult> preparation,
    capnp::HttpOverCapnpFactory& factory, const kj::HttpHeaderTable& headers,
    kj::Own<coworkerd::ManagedWebSocketUpload> upload) {
  auto opened = co_await preparation;
  if (opened.refusal) co_return coworkerd::managedSocketRefusal(opened.refusal->code);
  auto ready = kj::mv(opened.dispatched.ready).eagerlyEvaluate([](kj::Exception&&) {});
  auto getHttp = opened.dispatched.dispatcher.getHttpServiceRequest().send();
  co_return co_await coworkerd::deliverManagedWebSocketFrame(getHttp.getHttp(), factory, headers, kj::mv(upload));
}

// One SQL statement on a database's object (POST /v1/tenants/{t}/databases/{d}/query, forwarded by the control
// plane to any node, which sends it on to the shard's owner).
kj::Promise<CollectedResponse> queryDatabase(DurableDispatch& durable,
    capnp::HttpOverCapnpFactory& factory, const kj::HttpHeaderTable& headerTable, std::string tenant,
    std::string database, std::string namespaceId, std::string body, std::string resultsFormat, double sqlDeadline) {
  // The dispatcher checks this exact root against the active tenant and
  // database. Resolving the name again could redirect a delayed statement.
  DurableDispatch::Request request;
  request.workerId = tenant + "/" + coworkerd::DATABASE_WORKER_NAME;
  request.target.namespaceId = std::move(namespaceId);
  request.target.objectId = coworkerd::durableObjectIdFromName(request.target.namespaceId, coworkerd::DATABASE_OBJECT_NAME);
  request.target.className = coworkerd::DATABASE_CLASS_NAME;
  request.target.tenant = tenant;
  request.target.database = database;
  request.target.sqlDeadline = sqlDeadline;
  const auto path = "http://coworkerd-node/query?resultsFormat=" + resultsFormat;
  co_return co_await askObject(durable, factory, headerTable, std::move(request), path.c_str(), std::move(body));
}

// A request to an object whose shard this node is expected to own (or to take): the fields checked as an invocation
// from another node is, the caller's call tree rebuilt from what it carries, then DurableDispatch::receive.
kj::Promise<DurableDispatch::Received> receivePeerObject(ServerCore& server, DurableDispatch& durable,
    rpc::ObjectInvocation::Reader remote, double receivedAtMonotonicMs, bool authenticated,
    coworkerd::PeerCapabilities peerCapabilities, coworkerd::CallerLeaseSnapshot callerState,
    BindingDispatch::LocalOpen localOpen = {},
    std::shared_ptr<coworkerd::RequestLease> callerLeaseOverride = {}) {
  const auto remainingMs = remote.getRemainingMs();
  KJ_REQUIRE(std::isfinite(remainingMs) && remainingMs >= 0 && std::isfinite(receivedAtMonotonicMs + remainingMs),
      "remote lease remainingMs is invalid");
  DurableDispatch::Request request;
  request.workerId = remote.getWorkerId().cStr();
  request.localOpen = std::move(localOpen);
  request.target = {remote.getNamespaceId().cStr(), remote.getObjectId().cStr(), remote.getClassName().cStr(), remote.getHops()};
  request.target.database = remote.getDatabase().cStr();
  request.target.alarmAtUnixMs = remote.getAlarmAtUnixMs();
  request.target.alarmRetryCount = remote.getAlarmRetryCount();
  request.target.alarmFacetId = remote.getAlarmFacetId();
  // The shard owner's catalog selects the class. This build can serve peers that send older class hints.
  if (!request.target.database.empty()) {
    request.target.tenant = coworkerd::tenantOf(request.workerId);
    KJ_REQUIRE(coworkerd::apiName(request.target.database) &&
            request.target.className == coworkerd::DATABASE_CLASS_NAME,
        "invalid remote database call: the database's name or class");
    if (request.target.alarmAtUnixMs == 0) {
      const auto sqlRemaining = remote.getSqlRemainingMs();
      KJ_REQUIRE(sqlRemaining == -1 || (sqlRemaining >= 0 && sqlRemaining <= coworkerd::SQL_DEADLINE_MS),
          "invalid SQL wall time from peer");
      request.target.sqlDeadline = receivedAtMonotonicMs +
          (sqlRemaining == -1 ? coworkerd::SQL_DEADLINE_MS : sqlRemaining);
    }
  }
  const std::string origin = remote.getOriginServerId().cStr(), treeId = remote.getTreeId().cStr();
  KJ_REQUIRE(coworkerd::workerFullName(request.workerId), "invalid remote Durable Object call: workerId");
  KJ_REQUIRE(validSha256(request.target.namespaceId) && validSha256(request.target.objectId) &&
      coworkerd::environmentName(request.target.className), "invalid remote Durable Object call: namespace, object id or class");
  if (remote.hasActorName()) request.target.actorName = coworkerd::checkedDurableObjectName(
      request.target.namespaceId, request.target.objectId, remote.getActorName());
  KJ_REQUIRE(safeName(origin), "invalid remote originServerId");
  server.observePeerOrigin(origin);
  // The epoch the sender addressed: this process must have held it (a node that started again holds only its new one).
  const std::string destinationEpoch = remote.getDestinationEpoch().cStr();
  if (!destinationEpoch.empty() && !server.holdsEpoch(destinationEpoch)) {
    co_return DurableDispatch::Received{server.refusal("PEER_UNAVAILABLE", "target epoch changed before execution")};
  }
  if (!treeId.empty()) {
    const std::string parent = remote.getParentInvocationId().cStr(), ingress = remote.getIngressServerId().cStr();
    KJ_REQUIRE(safeName(treeId) && safeName(parent) && (ingress.empty() || safeName(ingress)),
        "invalid remote Durable Object call: the caller's call tree");
    KJ_REQUIRE(remote.getCallerObjectId().size() == 0, "invalid remote Durable Object call: both a call tree and an object");
    // The object inherits the caller's deadline and starts its own budget when dispatched.
    ChildAllocation allocation{treeId, parent, remote.getCallSequence(), remote.getOrderSequence(), 0, 0,
        remote.getDepth(), receivedAtMonotonicMs + remainingMs, nullptr, false, ingress};
    if (callerLeaseOverride) {
      allocation.requestLease = std::move(callerLeaseOverride);
    } else if (remote.hasCallerLease()) {
      allocation.requestLease = watchCallerLease(server.clock(), remote.getCallerLease(), callerState);
    }
    request.allocation = std::move(allocation);
    const auto nonce = remote.getSocketHandoffNonce();
    if (authenticated && (peerCapabilities & coworkerd::PEER_SOCKET_HANDOFF) && remote.getDepth() == 1 &&
        !request.target.isDatabase() && !request.target.alarmAtUnixMs && remote.hasSocketHandoff() &&
        validSocketHandoffNonce(std::string_view(nonce.begin(), nonce.size()))) {
      request.peerSocketHandoff.emplace(PeerSocketHandoffOffer{nonce.cStr(), remote.getSocketHandoff()});
    }
  } else {
    request.callerNamespaceId = remote.getCallerNamespaceId().cStr();
    request.callerObjectId = remote.getCallerObjectId().cStr();
    if (request.callerNamespaceId.empty() && request.callerObjectId.empty()) {
      // The trusted peer node originates HTTP SQL and alarms without a calling object or call tree.
      KJ_REQUIRE(request.target.hops == 0 &&
          (!request.target.database.empty() || request.target.alarmAtUnixMs != 0),
          "invalid remote Durable Object call: the calling node");
    } else {
      KJ_REQUIRE(validSha256(request.callerNamespaceId) && validSha256(request.callerObjectId),
          "invalid remote Durable Object call: the calling object");
    }
  }
  std::cout << "[peer-open] {\"nodeId\":\"" << server.placementConfig().serverId << "\",\"durableObject\":true,\"treeId\":\""
            << treeId << "\",\"remainingMs\":" << remainingMs << ",\"shard\":" << remote.getShard() << ",\"shardEpoch\":\""
            << remote.getShardEpoch() << "\",\"from\":\"" << jsonEscape(origin) << "\",\"observedAtUnixMs\":" << wallTimeMsForTest()
            << "}" << std::endl;
  co_return co_await durable.receive(std::move(request), remote.getShard(), remote.getShardEpoch(), origin);
}

kj::Promise<void> PeerBootstrap::openObjectInvocation(OpenObjectInvocationContext context) {
  auto remote = context.getParams().getInvocation();
  auto received = co_await receivePeerObject(server, durable, remote, monotonicTimeMs(), authenticated,
      peerCapabilities, coworkerd::readCallerLeaseState(server.clock(), remote.getCallerLeaseState()));
  auto result = context.initResults().initResult();
  if (received.refusal) writeRefusal(result, *received.refusal);
  else result.setAccepted(kj::heap<DeferredObjectDispatcher>(kj::mv(received.open)));
}

class BindingBootstrap;

// The native kernel opens this session to ask the node for a binding target over RPC.
class RpcSessionDispatcher final: public rpc::EventDispatcher::Server {
public:
  RpcSessionDispatcher(BindingBootstrap& bootstrap, NativeProps props): bootstrap(bootstrap), nativeProps(std::move(props)) {}
  kj::Promise<void> getHttpService(GetHttpServiceContext) override {
    KJ_FAIL_REQUIRE("a JS RPC session carries no HTTP request");
  }
  kj::Promise<void> jsRpcSession(JsRpcSessionContext context) override;

private:
  BindingBootstrap& bootstrap;
  NativeProps nativeProps;
};

// The top-level target of such a session: the one call made on it names the envelope and is answered with the
// target's own entrypoint, behind the call tree's lease. The session this object holds -- the caller's view of it and
// the one the executing node opened -- lasts exactly as long as this object, which the caller drops when it has let
// go of the entrypoint and everything reached through it.
class RpcBindTarget final: public rpc::JsRpcTarget::Server {
public:
  RpcBindTarget(BindingBootstrap& bootstrap, kj::Own<kj::PromiseFulfiller<void>> done, NativeProps props)
      : bootstrap(bootstrap), done(kj::mv(done)), nativeProps(std::move(props)) {}
  // Nothing was handed out: the session is over with this object. Once the bind answered, the capability's own
  // membrane holds the fulfiller instead, so the session lasts as long as the caller's capabilities.
  ~RpcBindTarget() noexcept(false) { if (done.get() != nullptr) done->fulfill(); }
  KJ_DISALLOW_COPY_AND_MOVE(RpcBindTarget);

  DispatchCallResult dispatchCall(uint64_t interfaceId, uint16_t methodId,
      capnp::CallContext<capnp::AnyPointer, capnp::AnyPointer> context) override {
    return {bind(interfaceId, methodId, kj::mv(context)), false, true};
  }

private:
  kj::Promise<void> bind(uint64_t interfaceId, uint16_t methodId,
      capnp::CallContext<capnp::AnyPointer, capnp::AnyPointer> context);
  BindingBootstrap& bootstrap;
  NativeProps nativeProps;
  kj::Own<kj::PromiseFulfiller<void>> done;
  bool used = false;
};

class DurableSocketControl final: public rpc::ThreadedSocketControl::Server {
public:
  DurableSocketControl(ServerCore& server, DurableDispatch& durable): server(server), durable(durable) {}

  kj::Promise<void> send(SendContext context) override {
    const auto params = context.getParams();
    const auto authority = params.getAuthority();
    const auto frame = params.getFrame();
    auto* relay = find(authority);
    KJ_REQUIRE(relay != nullptr && relay->managedAuthority(epoch(), authority, frame.isClose()),
        "stale Durable Object socket");
    auto output = server.webSockets().copyOutput(frame);
    context.releaseParams();
    KJ_IF_SOME(message, output) {
      co_await relay->managedSend(kj::mv(message));
    } else {
      relay->refuseManagedWrite();
      kj::throwRecoverableException(KJ_EXCEPTION(OVERLOADED, "WebSocket frame capacity"));
    }
  }

  kj::Promise<void> setAutoResponse(SetAutoResponseContext context) override {
    const auto params = context.getParams();
    const auto authority = params.getAuthority();
    auto* relay = find(authority);
    std::optional<std::pair<std::string, std::string>> response;
    if (params.getEnabled()) {
      const auto request = params.getRequest();
      const auto reply = params.getResponse();
      KJ_REQUIRE(request.size() <= 2048 && reply.size() <= 2048);
      response.emplace(std::string(request.begin(), request.size()), std::string(reply.begin(), reply.size()));
    }
    context.getResults().setAccepted(relay != nullptr &&
        relay->configureManaged(epoch(), authority, std::move(response)));
    return kj::READY_NOW;
  }

  kj::Promise<void> park(ParkContext context) override {
    struct Socket {
      WebSocketRelay* relay;
      WebSocketRelay::ManagedSocket::Snapshot snapshot;
    };
    const auto* test = std::getenv("COWORKERD_DO_TEST_LIFECYCLE_DIR");
    if (test != nullptr) {
      co_await waitForSocketTestGate(server.clock(), fs::path(test) / "hold-socket-park");
    }
    const auto params = context.getParams();
    const auto open = params.getOpen();
    const auto current = co_await durable.authorizeSocketOpen(open);
    const auto attempt = params.getAttempt();
    if (!current || attempt == 0) co_return;
    auto& park = current->authority.transitions->park;
    if (attempt <= park.attempt) {
      context.getResults().setAccepted(park.attempt == attempt && park.accepted);
      co_return;
    }
    std::vector<Socket> prepared;
    std::set<WebSocketRelay*> unique;
    const auto facets = params.getFacets();
    KJ_REQUIRE(facets.size() <= UINT16_MAX);
    uint64_t startWords = 0;
    for (const auto facet : facets) {
      const auto size = facet.totalSize();
      KJ_REQUIRE(size.capCount == 0 && size.wordCount <= rpc::THREADED_SOCKET_FACET_MAX_WORDS &&
          size.wordCount <= rpc::THREADED_SOCKET_TREE_MAX_WORDS - startWords,
          "WebSocket facet startup options exceed the park limit");
      startWords += size.wordCount;
    }
    std::shared_ptr<WebSocketRelay::ParkedTree> starts;
    if (facets.size() != 0 || params.hasRootName()) {
      starts = std::make_shared<WebSocketRelay::ParkedTree>();
      if (params.hasRootName()) starts->rootName = coworkerd::checkedDurableObjectName(
          current->object.namespaceId, current->object.objectId, params.getRootName());
      starts->message.setRoot(facets);
      for (auto facet : starts->message.getRoot<capnp::List<rpc::ThreadedSocketFacet>>().asReader()) {
        const auto id = facet.getId();
        KJ_REQUIRE(id > 0 && id <= UINT16_MAX && facet.getParent() < id);
        KJ_REQUIRE(starts->byId.emplace(id, facet).second);
      }
      for (const auto& [_, facet] : starts->byId) {
        KJ_REQUIRE(facet.getParent() == 0 || starts->byId.contains(facet.getParent()));
      }
    }
    bool eligible = true;
    for (const auto entry : params.getSockets()) {
      auto* relay = find(entry.getAuthority());
      // A closed node transport no longer needs a snapshot. A live relay
      // with an outstanding application frame keeps the whole home active.
      if (!relay) continue;
      KJ_REQUIRE(relay->facetId() == entry.getFacetId());
      KJ_REQUIRE(relay->facetId() == 0 || (starts && starts->byId.contains(relay->facetId())));
      if (!unique.insert(relay).second || !relay->canPark(current->object, open.getGeneration(), entry.getLastFrame())) {
        eligible = false;
        continue;
      }
      const auto tags = entry.getTags();
      const auto attachment = entry.getAttachment();
      KJ_REQUIRE(tags.size() <= 10 && attachment.size() <= 16 * 1024);
      WebSocketRelay::ManagedSocket::Snapshot snapshot;
      for (const auto tag : tags) {
        KJ_REQUIRE(tag.size() <= 256);
        snapshot.tags.emplace_back(tag.begin(), tag.size());
      }
      if (entry.getHasAttachment())
        snapshot.attachment.emplace(reinterpret_cast<const char*>(attachment.begin()), attachment.size());
      snapshot.lastFrame = entry.getLastFrame();
      snapshot.closedOutgoing = entry.getClosedOutgoing();
      prepared.push_back({relay, std::move(snapshot)});
    }
    if (!eligible) co_return;
    current->authority.transitions->parkedOpen.store(open.getWalOpenId(), std::memory_order_release);
    // A root socket can be the only survivor. All relays share the same tree.
    for (auto& entry : prepared) {
      entry.relay->park(open.getGeneration(), std::move(entry.snapshot), starts);
    }
    park = {attempt, true};
    if (test != nullptr) co_await waitForSocketTestGate(server.clock(), fs::path(test) / "hold-socket-park-reply");
    context.getResults().setAccepted(true);
    co_return;
  }

  kj::Promise<void> resolvePark(ResolveParkContext context) override {
    const auto params = context.getParams();
    const auto current = co_await durable.authorizeSocketOpen(params.getOpen());
    const auto attempt = params.getAttempt();
    if (current && attempt != 0) {
      // A timed-out RPC can still be outstanding. Either report its commit or
      // fence it here before the actor accepts another event.
      auto& park = current->authority.transitions->park;
      if (park.attempt < attempt) park = {attempt, false};
      context.getResults().setAccepted(park.attempt == attempt && park.accepted);
    }
  }

  kj::Promise<void> closeAborted(CloseAbortedContext context) override {
    const auto params = context.getParams();
    if (const auto current = co_await durable.authorizeSocketOpen(params.getOpen())) {
      for (const auto id : params.getSocketIds()) {
        auto* relay = find(id);
        if (relay && relay->facetId() != 0 && relay->belongsTo(current->object)) {
          relay->goAway("facet-aborted");
        }
      }
    }
  }

  kj::Promise<void> adopt(AdoptContext context) override {
    const auto params = context.getParams();
    const bool resolving = params.getResolveOnly();
    const auto* test = std::getenv("COWORKERD_DO_TEST_LIFECYCLE_DIR");
    if (!resolving && test != nullptr) {
      co_await waitForSocketTestGate(server.clock(), fs::path(test) / "hold-socket-adopt");
    }
    const auto open = params.getOpen();
    const auto current = co_await durable.authorizeSocketOpen(open);
    const auto attempt = params.getAttempt();
    if (!current || attempt == 0) co_return;
    auto& adoption = current->authority.transitions->adopt;
    if (resolving && adoption.attempt < attempt) adoption = {attempt, false};
    if (adoption.attempt > attempt || (adoption.attempt == attempt && !adoption.accepted)) co_return;
    const auto invocation = open.getInvocationId();
    KJ_REQUIRE(invocation.size() > 0 && invocation.size() <= 255);
    const WebSocketRelay::ManagedSocket::Home home{invocation.cStr(), open.getGeneration()};
    std::vector<std::pair<WebSocketRelay*, const WebSocketRelay::ManagedSocket::Snapshot*>> selected;
    std::map<uint32_t, rpc::ThreadedSocketFacet::Reader> facets;
    const std::string* rootName = nullptr;
    for (auto* candidate : server.webSockets().managedObject(current->object.namespaceId, current->object.objectId)) {
      auto* relay = static_cast<WebSocketRelay*>(candidate);
      if (const auto* snapshot = relay->adoptable(current->object, home)) {
        selected.emplace_back(relay, snapshot);
        const auto* starts = relay->parkedTree();
        if (starts && starts->rootName) rootName = &*starts->rootName;
        for (auto facetId = relay->facetId(); facetId != 0;) {
          KJ_ASSERT(starts != nullptr);
          const auto facet = starts->byId.at(facetId);
          if (!facets.emplace(facetId, facet).second) break;
          facetId = facet.getParent();
        }
      } else if (relay->belongsTo(current->object)) {
        // This root is a successor. A connection left attached without
        // parking lost its previous actor and cannot be adopted.
        relay->goAway("home-closed");
      }
    }
    if (rootName) context.getResults().setRootName(kj::StringPtr(rootName->c_str(), rootName->size()));
    auto result = context.getResults().initSockets(selected.size());
    for (size_t i = 0; i < selected.size(); ++i) {
      const auto [relay, snapshot] = selected[i];
      auto out = result[i];
      out.setFacetId(relay->facetId());
      auto authority = out.initAuthority();
      const auto id = relay->managedId();
      authority.setSocketId(kj::str(kj::arrayPtr(id.begin(), id.size())));
      authority.setInvocationId(invocation);
      out.setLastFrame(snapshot->lastFrame);
      out.setClosedOutgoing(snapshot->closedOutgoing);
      auto tags = out.initTags(snapshot->tags.size());
      for (size_t j = 0; j < snapshot->tags.size(); ++j) {
        const auto& tag = snapshot->tags[j];
        tags.set(j, kj::str(kj::arrayPtr(tag.data(), tag.size())));
      }
      if (const auto& attachment = snapshot->attachment) {
        out.setHasAttachment(true);
        out.setAttachment(kj::arrayPtr(attachment->data(), attachment->size()).asBytes());
      }
      if (snapshot->autoResponseTime) out.setAutoResponseUnixMs(*snapshot->autoResponseTime);
      if (const auto& pair = relay->automaticResponse()) {
        out.setAutoResponseEnabled(true);
        out.setAutoRequest(kj::str(kj::arrayPtr(pair->first.data(), pair->first.size())));
        out.setAutoResponse(kj::str(kj::arrayPtr(pair->second.data(), pair->second.size())));
      }
    }
    auto facetList = context.getResults().initFacets(facets.size());
    size_t index = 0;
    for (const auto& [_, facet] : facets) facetList.setWithCaveats(index++, facet);
    for (const auto& [relay, _] : selected)
      relay->adopt(home, current->authority.process);
    adoption = {attempt, true};
    if (!resolving && test != nullptr)
      co_await waitForSocketTestGate(server.clock(), fs::path(test) / "hold-socket-adopt-reply");
    context.getResults().setAccepted(true);
    co_return;
  }

private:
  uint64_t epoch() const { return std::strtoull(server.epoch().c_str(), nullptr, 10); }
  WebSocketRelay* find(rpc::ThreadedSocketAuthority::Reader authority) const {
    return find(authority.getSocketId());
  }
  WebSocketRelay* find(kj::StringPtr id) const {
    return dynamic_cast<WebSocketRelay*>(server.webSockets().managedSocket({id.begin(), id.size()}));
  }
  ServerCore& server;
  DurableDispatch& durable;
};

// CONTROL policy for one local Binding candidate. No pointer to this state is
// carried by the grant or captured by a forwarding-loop callback.
class LocalBindingExecutionPolicy final: public coworkerd::IngressExecutionPolicy {
public:
  LocalBindingExecutionPolicy(ServerCore& server, const kj::HttpHeaderTable& headers,
      std::shared_ptr<AdmissionSlot> slot, std::string target,
      std::shared_ptr<coworkerd::IngressAttemptMailbox> attempts = {})
      : server(server), headers(headers), slot(std::move(slot)), target(std::move(target)), attempts(std::move(attempts)) {}
  void bindSocketOutput(rpc::ManagedSocketOutput::Client output) override {
    KJ_REQUIRE(attempts != nullptr && slot->durable && !slot->socketOutput.get());
    slot->socketOutput = kj::heap<coworkerd::ManagedSocketOutput>(attempts->socketOutput(), kj::mv(output));
  }
  ~LocalBindingExecutionPolicy() noexcept(false) {
    if (rpcStarted && !rpcReleased) server.observeRpcReleased();
  }
  kj::Own<kj::HttpService> handoffUpgrade(kj::Own<kj::HttpService> native) override {
    KJ_REQUIRE(!upgrade && !rpcStarted, "Binding execution already consumed");
    auto owner = std::make_shared<coworkerd::BindingUpgradeControl>(slot->process->executionClientState(),
        [slot = slot] { slot->finish(); });
    auto service = kj::heap<coworkerd::BindingUpgradeHttpService>(kj::heap<AdmissionHttpService>(
        kj::mv(native), slot, headers, std::nullopt, coworkerd::ExecutionHttpCallbacks{}), owner);
    owner->activate();
    server.takeBindingHttpOwnership(slot);
    upgrade = std::move(owner);
    return service;
  }
  void withdrawUpgrade() override {
    KJ_REQUIRE(upgrade != nullptr, "Binding upgrade was not handed off");
    upgrade->withdraw();
  }
  kj::Maybe<kj::Function<void()>> upgradeResponseComplete() override {
    if (slot->durable && !slot->threadedSql) {
      return kj::Function<void()>([slot = slot] { slot->markDurableResponseComplete(); });
    }
    return kj::none;
  }
  rpc::CallerLease::Client callerLease() override {
    return slot->requestLease ? rpc::CallerLease::Client(kj::heap<CallerLeaseServer>(slot->requestLease))
                              : rpc::CallerLease::Client(nullptr);
  }
  coworkerd::CallerLeaseSnapshot callerLeaseSnapshot() override {
    return slot->requestLease ? coworkerd::snapshotCallerLease(server.clock(), *slot->requestLease)
                              : coworkerd::CallerLeaseSnapshot{};
  }
  kj::Promise<void> watchExit() override {
    return slot->process->onExit().exclusiveJoin(server.whenLeaseExpires(slot->deadline, slot->requestLease))
        .catch_([this](kj::Exception&& error) -> kj::Promise<void> {
      ended = error.clone();
      if (rpcStarted && rpcFailureCode(error) == "LEASE_EXPIRED") server.observeRpcFailure("LEASE_EXPIRED");
      return kj::mv(error);
    });
  }
  void rpcEvent(coworkerd::ExecutionRpcEvent event, const std::string& code, uint64_t calls) override {
    using Event = coworkerd::ExecutionRpcEvent;
    if (event == Event::CALL || event == Event::RELEASED) {
      KJ_REQUIRE(rpcStarted && !rpcReleased && calls >= rpcCallsReported);
      server.observeRpcCall(slot->durable, calls - rpcCallsReported);
      rpcCallsReported = calls;
    }
    switch (event) {
      case Event::STARTED:
        KJ_REQUIRE(!rpcStarted && !rpcReleased, "RPC session was already started");
        KJ_IF_SOME(error, ended) { kj::throwFatalException(error.clone()); }
        rpcStarted = true; server.observeRpcSession(slot->durable); server.observeRpcProxied(); break;
      case Event::CALL:
        break;
      case Event::RELEASED:
        KJ_REQUIRE(rpcStarted && !rpcReleased); rpcReleased = true; server.observeRpcReleased(); break;
      case Event::FAILED:
        KJ_REQUIRE(rpcStarted); server.observeRpcFailure(code); break;
    }
  }
  void rpcFailure(const std::string& code, uint64_t count) override {
    KJ_REQUIRE(rpcStarted);
    server.observeRpcFailure(code, count);
  }
  kj::Promise<coworkerd::IngressFailureResolution> failure(coworkerd::IngressExecutionFailure value) override {
    server.drainExecutionReports();
    auto error = coworkerd::tagRpcError(
        kj::Exception(value.type, __FILE__, __LINE__, kj::str(value.detail.c_str())), value.code.c_str());
    try { co_await slot->process->rejectAfterCrash(error.clone()); }
    catch (const kj::Exception&) {}
    server.drainExecutionReports();
    if (value.opening) {
      auto result = server.ordinaryOpenFailure(*slot, error);
      server.observeLocalRefusal(result, "localBinding");
      co_return coworkerd::IngressFailureResolution{kj::heap<LeaseRejectionHttpService>(
          headers, result.status, statusText(result.status), refusalBody(result, slot->deadline))};
    }
    auto code = limitCode();
    if (value.responseStatus != 0) {
      slot->report(value.responseStatus, code);
      co_return coworkerd::IngressFailureResolution{};
    }
    const auto detail = rpcFailureCode(error) == "LEASE_EXPIRED"
        ? "caller lease ended during execution" : value.detail;
    auto result = executionFailureResponse(std::move(code), rpcFailureCode(error), detail,
        slot->threadedSql, slot->outboundPolicy);
    slot->report(result.status, result.code);
    co_return coworkerd::IngressFailureResolution{kj::heap<LeaseRejectionHttpService>(
        headers, result.status, statusText(result.status), rejectionJson(result.code, result.reason, 0))};
  }
  void responseDone(int64_t, uint64_t) override {
    server.drainExecutionReports();
    if (slot->durable && !slot->threadedSql) slot->markDurableResponseComplete();
  }
  void lateFailure(coworkerd::IngressExecutionFailure value, uint64_t at) override {
    server.drainExecutionReports();
    if (value.responseStatus != 0) slot->report(value.responseStatus, limitCode());
    auto error = coworkerd::tagRpcError(
        kj::Exception(value.type, __FILE__, __LINE__, kj::str(value.detail.c_str())), value.code.c_str());
    server.lateBackendFailure(target, error, at);
  }
private:
  std::string limitCode() const {
    if (slot->process->processMemoryPressure()) return "PROCESS_MEMORY_PRESSURE";
    if (slot->process->memoryLimitExceeded()) return "MEMORY_LIMIT_EXCEEDED";
    if (slot->process->cpuLimitExceeded()) return "CPU_LIMIT_EXCEEDED";
    return {};
  }
  ServerCore& server;
  const kj::HttpHeaderTable& headers;
  std::shared_ptr<AdmissionSlot> slot;
  std::string target;
  kj::Maybe<kj::Exception> ended;
  bool rpcStarted = false, rpcReleased = false;
  uint64_t rpcCallsReported = 0;
  std::shared_ptr<coworkerd::BindingUpgradeControl> upgrade;
  std::shared_ptr<coworkerd::IngressAttemptMailbox> attempts;
};

// A remote Binding owns no native admission slot on the caller's node.
class RemoteBindingExecutionPolicy final: public coworkerd::IngressExecutionPolicy {
public:
  RemoteBindingExecutionPolicy(ServerCore& server, const kj::HttpHeaderTable& headers,
      std::shared_ptr<coworkerd::RequestLease> caller, double deadline, std::string target, bool durable)
      : server(server), headers(headers), caller(std::move(caller)), deadline(deadline),
        target(std::move(target)), durable(durable) {}
  void setOffer(PeerForwarder::PeerOffer value) {
    handoff = std::move(value.attempt);
    receipt.emplace(kj::mv(value.receipt));
  }
  std::optional<rpc::PeerSocketHandoff::Client> takePeerReceipt() override {
    return std::exchange(receipt, std::nullopt);
  }
  coworkerd::OpenedAcceptingWebSocket openWebSocket(kj::StringPtr,
      rpc::IngressExecutionControl::AcceptingWebSocket::Client owner, std::string_view nonce) override {
    if (!handoff || handoff->loopBinding != kj::none || nonce != handoff->nonce ||
        !handoff->sessionIsCurrent() || monotonicTimeMs() >= handoff->expiresAt) return {"", false};
    handoff->loopBinding = kj::mv(owner);
    handoff->readiness.notify();
    return {"", true};
  }
  ~RemoteBindingExecutionPolicy() noexcept(false) override {
    if (rpcStarted && !rpcReleased) server.observeRpcReleased();
  }
  rpc::CallerLease::Client callerLease() override {
    return caller ? rpc::CallerLease::Client(kj::heap<CallerLeaseServer>(caller)) : rpc::CallerLease::Client(nullptr);
  }
  coworkerd::CallerLeaseSnapshot callerLeaseSnapshot() override {
    return caller ? coworkerd::snapshotCallerLease(server.clock(), *caller) : coworkerd::CallerLeaseSnapshot{};
  }
  kj::Promise<void> watchExit() override {
    return server.whenLeaseExpires(deadline, caller).exclusiveJoin(server.ingressCutoff());
  }
  void rpcEvent(coworkerd::ExecutionRpcEvent event, const std::string& code, uint64_t calls) override {
    using Event = coworkerd::ExecutionRpcEvent;
    if (event == Event::STARTED) {
      KJ_REQUIRE(!rpcStarted);
      rpcStarted = true;
      server.observeRpcSession(durable);
      server.observeRpcProxied();
    } else if (event == Event::FAILED) {
      server.observeRpcFailure(code);
    } else {
      KJ_REQUIRE(rpcStarted && !rpcReleased && calls >= reportedCalls);
      server.observeRpcCall(durable, calls - reportedCalls);
      reportedCalls = calls;
      if (event == Event::RELEASED) {
        rpcReleased = true;
        server.observeRpcReleased();
      }
    }
  }
  void rpcFailure(const std::string& code, uint64_t count) override { server.observeRpcFailure(code, count); }
  void responseDone(int64_t, uint64_t) override {}
  void lateFailure(coworkerd::IngressExecutionFailure value, uint64_t at) override {
    auto error = coworkerd::tagRpcError(
        kj::Exception(value.type, __FILE__, __LINE__, kj::str(value.detail.c_str())), value.code.c_str());
    server.lateBackendFailure(target, error, at);
  }
  kj::Promise<coworkerd::IngressFailureResolution> failure(coworkerd::IngressExecutionFailure value) override {
    if (value.responseStatus != 0) co_return coworkerd::IngressFailureResolution{};
    auto reason = "peer request result uncertain node=" + target + " detail=" + value.detail;
    std::cerr << "[server] RESULT_UNCERTAIN: " << cleanReason(reason) << std::endl;
    co_return coworkerd::IngressFailureResolution{kj::heap<LeaseRejectionHttpService>(
        headers, 503, statusText(503), rejectionJson("RESULT_UNCERTAIN", reason, deadline))};
  }
private:
  ServerCore& server;
  const kj::HttpHeaderTable& headers;
  std::shared_ptr<coworkerd::RequestLease> caller;
  double deadline;
  std::string target;
  bool durable;
  std::shared_ptr<PeerSocketHandoffAttempt> handoff;
  std::optional<rpc::PeerSocketHandoff::Client> receipt;
  bool rpcStarted = false, rpcReleased = false;
  uint64_t reportedCalls = 0;
};

class BindingBootstrap final: public rpc::ThreadedBootstrap::Server {
public:
  BindingBootstrap(
      ServerCore& server,
      PeerForwarder& peerForwarder,
      DurableDispatch& durable,
      capnp::HttpOverCapnpFactory& factory,
      const kj::HttpHeaderTable& headerTable)
      : server(server),
        peerForwarder(peerForwarder),
        factory(factory),
        headerTable(headerTable),
        assets(server.assetLayer(headerTable)),
        dispatcher(server, peerForwarder, factory, headerTable),
        durable(durable) {}

  kj::Promise<OpenEvent> openOnOwner(coworkerd::IngressAttemptOpener& opener, bool& nativeOpened,
      ServerCore::RootPreparation preparation, std::shared_ptr<AdmissionSlot> slot, std::string target,
      std::shared_ptr<coworkerd::IngressAttemptMailbox> attempts = {}) {
    auto grant = server.releaseBindingExecution(preparation);
    KJ_REQUIRE(grant.has_value(), "local execution requires an owned native grant");
    auto policy = kj::heap<LocalBindingExecutionPolicy>(server, headerTable, slot, target, std::move(attempts));
    kj::Maybe<kj::Exception> failure;
    try { co_await opener.open({std::move(*grant), kj::mv(policy)}); }
    catch (const kj::Exception& error) { failure = error.clone(); }
    server.drainExecutionReports();
    KJ_IF_SOME(error, failure) {
      try { co_await slot->process->rejectAfterCrash(error.clone()); }
      catch (const kj::Exception&) {}
      server.drainExecutionReports();
      if (slot->durable && slot->process->preExecutionRefusal != coworkerd::PreExecutionRefusal::NONE)
        co_return OpenEvent{nullptr, kj::READY_NOW, slot->process->preExecutionRefusal};
      co_return co_await kj::Promise<OpenEvent>(error.clone());
    }
    nativeOpened = true;
    co_return OpenEvent{nullptr, kj::READY_NOW};
  }

  kj::Promise<coworkerd::BindingPreparationOwner::SocketAdmission> prepareSocket(
      coworkerd::ManagedWebSocketDelivery frame, coworkerd::IngressAttemptOpener& opener) {
    using Admission = coworkerd::BindingPreparationOwner::SocketAdmission;
    if (server.perCallForTest() || server.usesDisposableDurableStorage()) co_return Admission{false, {}};
    bool opened = false;
    auto localOpen = [&](ServerCore::RootPreparation preparation, std::shared_ptr<AdmissionSlot> slot) {
      KJ_REQUIRE(slot->durable && !slot->requestLease && !slot->threadedSql);
      auto target = slot->process->workerId + "@" + slot->process->versionId;
      return openOnOwner(opener, opened, kj::mv(preparation), std::move(slot), std::move(target));
    };
    kj::Own<WebSocketRelay::SocketDelivery> delivery;
    auto result = co_await prepareDurableSocket(durable, server, std::move(frame), localOpen, &delivery);
    if (result.refusal) {
      KJ_REQUIRE(!opened, "cannot refuse a socket frame after opening it");
      auto refusal = coworkerd::managedSocketRefusal(result.refusal->code);
      if (delivery.get()) delivery->complete(refusal);
      co_return Admission{false, std::move(refusal.terminalCode)};
    }
    KJ_REQUIRE(opened, "socket event did not reach its native owner");
    co_return Admission{true, {}, kj::mv(delivery)};
  }

  kj::Promise<rpc::EventDispatcher::Client> prepareBinding(
      std::shared_ptr<const coworkerd::SelectedIngressRequest> selected,
      std::shared_ptr<coworkerd::IngressAttemptOpener> opener, coworkerd::BindingPreparationOwner::FallbackProps fallbackProps) {
    KJ_REQUIRE(selected->binding.has_value() && selected->binding->size() <= 65536, "invalid owned Binding descriptor");
    capnp::MallocMessageBuilder message;
    auto descriptor = message.initRoot<rpc::BindingDescriptor>();
    capnp::JsonCodec json; json.setRejectUnknownFields(true);
    json.decode(kj::StringPtr(selected->binding->c_str()), descriptor);
    if (selected->bindingSocketObservation) {
      server.applySocketBindingObservation(descriptor.getParentInvocationId().cStr(), *selected->bindingSocketObservation);
    }
    const auto target = std::string(descriptor.getWorkerId().cStr()) + "@" + descriptor.getVersionId().cStr();
    const auto startedAt = monotonicTimeMs();
    const double presented = descriptor.getExpiresAtMonotonicMs();
    const double rpcDeadline = selected->bindingRpc
        ? (presented > 0 ? presented : server.rootDeadline()) : 0;
    auto nativeOpened = std::make_shared<bool>(false);
    auto localOpen = [this, opener, nativeOpened, target, attempts = selected->attempts](
        ServerCore::RootPreparation preparation, std::shared_ptr<AdmissionSlot> slot) {
      return openOnOwner(*opener, *nativeOpened, kj::mv(preparation), std::move(slot), target, attempts);
    };
    auto openPeer = [this, opener, nativeOpened](std::string node, coworkerd::RemotePeerAttempt attempt,
        std::shared_ptr<coworkerd::RequestLease> caller,
        std::optional<PeerForwarder::PeerOffer> offer = {}) -> kj::Promise<InvocationAttempt> {
      auto policy = kj::heap<RemoteBindingExecutionPolicy>(server, headerTable, std::move(caller),
          attempt.expiresAtMonotonicMs, node, attempt.object.has_value());
      if (offer) policy->setOffer(kj::mv(*offer));
      auto result = co_await peerForwarder.tryBindingOnLoop(*opener, std::move(node), std::move(attempt), kj::mv(policy));
      if (!result.failure) *nativeOpened = true;
      co_return result;
    };
    PeerForwarder::RemoteOpen remoteOpen;
    DurableDispatch::RemoteOpen remoteObjectOpen;
    if (opener->supportsPeerAttempts()) {
      remoteOpen = [openPeer](std::string node, RemoteInvocationData invocation) -> kj::Promise<InvocationAttempt> {
        co_return co_await openPeer(std::move(node), {
            .workerId = std::move(invocation.workerId),
            .versionId = std::move(invocation.versionId),
            .contentHash = std::move(invocation.contentHash),
            .definitionHash = std::move(invocation.definitionHash),
            .treeId = std::move(invocation.treeId),
            .parentInvocationId = std::move(invocation.parentInvocationId),
            .expiresAtMonotonicMs = invocation.expiresAtMonotonicMs,
            .depth = invocation.depth,
            .placementHops = invocation.placementHops,
            .alreadyPlaced = invocation.alreadyPlaced,
            .originServerId = std::move(invocation.originServerId),
            .callSequence = invocation.callSequence,
            .orderSequence = invocation.orderSequence,
            .pins = std::move(invocation.pins),
            .ingressRoot = false,
            .ingressServerId = std::move(invocation.ingressServerId),
            .entrypoint = std::move(invocation.entrypoint),
            .preferIdle = invocation.preferIdle,
        }, std::move(invocation.requestLease));
      };
      remoteObjectOpen = [this, openPeer](std::string node, ObjectInvocationData invocation, std::string address, double deadline,
                             const VersionDefinition& version) -> kj::Promise<InvocationAttempt> {
        auto offer = peerForwarder.offerPeerSocket(node, invocation, version);
        const auto& object = invocation.target;
        const auto& allocation = invocation.allocation;
        coworkerd::RemotePeerAttempt attempt{
            .targetAddress = std::move(address),
            .destinationEpoch = std::to_string(invocation.destinationEpoch),
            .workerId = std::move(invocation.workerId),
            .expiresAtMonotonicMs = deadline,
            .originServerId = server.placementConfig().serverId,
            .ingressRoot = false,
            .ingressServerId = server.placementConfig().serverId,
            .object = coworkerd::RemotePeerObject{
                object.namespaceId, object.objectId, object.className, object.database,
                std::move(invocation.callerNamespaceId), std::move(invocation.callerObjectId),
                object.platformClass && !object.isDatabase() ? object.platformClass->definition : std::string(),
                object.platformClass && !object.isDatabase() ? object.platformClass->name : std::string(),
                object.shard, invocation.expectedEpoch, object.hops, object.sqlDeadline, object.actorName},
        };
        if (allocation) {
          attempt.treeId = allocation->treeId;
          attempt.parentInvocationId = allocation->parentInvocationId;
          attempt.depth = allocation->depth;
          attempt.callSequence = allocation->callSequence;
          attempt.orderSequence = allocation->orderSequence;
          attempt.ingressServerId = allocation->ingressServerId;
          attempt.object->callerNamespaceId.clear();
          attempt.object->callerObjectId.clear();
        }
        if (offer) attempt.object->socketOffer = offer->attempt->loopOffer;
        co_return co_await openPeer(std::move(node), std::move(attempt),
            allocation ? allocation->requestLease : nullptr, kj::mv(offer));
      };
    }
    BindingDispatch::Dispatched result;
    auto assetHandoff = selected->bindingAsset;
    if (server.perCallForTest()) {
      auto props = co_await fallbackProps();
      co_await openBinding(descriptor.asReader(), pathTiming("binding"), result, !selected->bindingRpc,
          std::move(props), {}, {}, {}, {}, assetHandoff, nativeOpened);
    } else {
      co_await openBinding(descriptor.asReader(), pathTiming("binding"), result, !selected->bindingRpc, {}, std::move(localOpen),
          std::move(fallbackProps), std::move(remoteOpen), std::move(remoteObjectOpen), assetHandoff, nativeOpened);
    }
    if (selected->bindingRpc) {
      if (*nativeOpened) {
        recordRpcBinding(descriptor.asReader(), startedAt, rpcDeadline);
      } else {
        auto done = kj::newPromiseAndFulfiller<void>();
        auto target = co_await finishRpcTarget(descriptor.asReader(), std::move(result), kj::mv(done.fulfiller), startedAt, rpcDeadline);
        auto session = done.promise.then([] { return rpc::JsRpcSession::Client(nullptr); },
            [](kj::Exception&&) { return rpc::JsRpcSession::Client(nullptr); });
        co_return rpc::EventDispatcher::Client(kj::heap<coworkerd::binding_rpc::PreparedRpcDispatcher>(
            kj::mv(target), rpc::JsRpcSession::Client(kj::mv(session))));
      }
    }
    co_return kj::mv(result.dispatcher);
  }

  kj::Promise<void> socketControl(SocketControlContext context) override {
    context.getResults().setControl(kj::heap<DurableSocketControl>(server, durable));
    return kj::READY_NOW;
  }

  // A Binding call's own event: the descriptor the caller's runtime sent, decoded, then either a call to a Durable
  // Object of the Worker or a Service Binding call -- allocated in the caller's call tree, placed, dispatched. The
  // dispatcher goes to `out` exactly where the results used to take it, so that the `fetch` path and a JS RPC
  // session (jsRpcSession below) open an event in one and the same way. With `awaitReady` this promise waits for
  // the opened event, as `startEvent` always did; a session does not, because its answer is the target's own
  // capability and the open travels with it.
  kj::Promise<void> openBinding(rpc::BindingDescriptor::Reader descriptor, SharedPathTiming timing,
      BindingDispatch::Dispatched& out, bool awaitReady, NativeProps nativeProps = {},
      BindingDispatch::LocalOpen localOpen = {}, coworkerd::BindingPreparationOwner::FallbackProps fallbackProps = {},
      PeerForwarder::RemoteOpen remoteOpen = {}, DurableDispatch::RemoteOpen remoteObjectOpen = {},
      std::shared_ptr<coworkerd::BindingAssetHandoff> assetHandoff = {}, std::shared_ptr<bool> nativeOpened = {}) {
    // `context` below is this one, not the RPC call's: the body is what `startEvent` has always been, and it names
    // the dispatcher it chose in the one way it always has, so that the `fetch` path's behaviour is unchanged while a
    // method call opens its event through the very same code.
    struct Results {
      BindingDispatch::Dispatched& out;
      void setDispatcher(rpc::EventDispatcher::Client client) { out.dispatcher = kj::mv(client); }
    };
    struct Context {
      BindingDispatch::Dispatched& out;
      Results initResults(capnp::MessageSize = capnp::MessageSize{4, 1}) { return Results{out}; }
    } context{out};
    auto workerId = std::string(descriptor.getWorkerId().cStr());
    auto versionId = std::string(descriptor.getVersionId().cStr());
    auto contentHash = std::string(descriptor.getContentHash().cStr());
    auto entrypoint = std::string(descriptor.getEntrypoint().cStr());
    KJ_REQUIRE(entrypoint.empty() || safeName(entrypoint), "invalid Binding entrypoint");
    auto definitionHash = std::string(descriptor.getDefinitionHash().cStr());
    auto treeId = std::string(descriptor.getTreeId().cStr());
    auto parentInvocationId = std::string(descriptor.getParentInvocationId().cStr());
    auto callSequence = descriptor.getCallSequence();
    auto orderSequence = descriptor.getOrderSequence();
    auto expiresAtMonotonicMs = descriptor.getExpiresAtMonotonicMs();
    // An ASSETS Binding call names the calling version itself and allocates no child.
    const bool assetsCall = descriptor.getAssets();
    server.observeSequenceMapSize(descriptor.getSequenceMapSize());
    if (descriptor.hasDurableObject()) {
      // A call to a Durable Object of the calling Worker uses a namespace binding. From a stateless Worker a binding
      // call of its call tree, from an object (callerObjectId) a call of that object's.
      auto call = descriptor.getDurableObject();
      DurableDispatch::Request request;
      request.workerId = workerId;
      request.timing = timing;
      request.localOpen = std::move(localOpen);
      request.remoteOpen = std::move(remoteObjectOpen);
      request.target = {call.getNamespaceId().cStr(), call.getObjectId().cStr(), call.getClassName().cStr(), 0};
      // A d1_databases Binding's call: the database is the tenant's, and its class is the platform's own -- the
      // calling Worker's version declares nothing for it, so the dispatch takes its own path (databaseVersion).
      request.target.database = call.getDatabase().cStr();
      if (!request.target.database.empty()) {
        request.target.tenant = coworkerd::tenantOf(workerId);
        KJ_REQUIRE(coworkerd::apiName(request.target.database) &&
                request.target.className == coworkerd::DATABASE_CLASS_NAME,
            "invalid database call: the database's name or class");
        if (!server.catalogIngress()) {
          const auto* space = server.database(request.target.tenant, request.target.database);
          KJ_REQUIRE(space != nullptr && space->id == request.target.namespaceId,
              "invalid database call: the Binding names another namespace");
        }
      }
      const std::string callerNamespace = call.getCallerNamespaceId().cStr(), callerObject = call.getCallerObjectId().cStr();
      KJ_REQUIRE(coworkerd::workerFullName(workerId) && safeName(versionId) && validSha256(contentHash) && validSha256(definitionHash),
          "invalid Durable Object call: the calling version");
      KJ_REQUIRE(validSha256(request.target.namespaceId) && validSha256(request.target.objectId) &&
          coworkerd::environmentName(request.target.className), "invalid Durable Object call: namespace, object id or class");
      if (call.hasActorName()) request.target.actorName = coworkerd::checkedDurableObjectName(
          request.target.namespaceId, request.target.objectId, call.getActorName());
      KJ_REQUIRE(!assetsCall && entrypoint.empty(), "a Durable Object call names no entrypoint");
      try {
        if (!callerObject.empty()) {
          KJ_REQUIRE(validSha256(callerNamespace) && validSha256(callerObject), "invalid Durable Object call: the calling object");
          if (!request.target.isDatabase()) {
            request.target.hops = static_cast<uint16_t>(server.objectHops(callerNamespace + "/" + callerObject) + 1);
          }
          request.callerNamespaceId = callerNamespace;
          request.callerObjectId = callerObject;
        } else {
          KJ_REQUIRE(callerNamespace.empty(), "invalid Durable Object call: a caller namespace without an object");
        }
        const VersionPin caller{workerId, versionId, contentHash, definitionHash};
        const bool actor = !callerObject.empty();
        const bool namesEvent = !treeId.empty() || !parentInvocationId.empty();
        if (!actor || namesEvent) {
          KJ_REQUIRE(!treeId.empty() && safeName(treeId) && !parentInvocationId.empty() &&
              safeName(parentInvocationId) && expiresAtMonotonicMs > 0,
              "invalid Durable Object call: the caller's invocation");
        }
        if (actor) {
          // Use the same event the runtime selected for the debit, including
          // a newer request that took over the actor's outstanding work.
          request.allocation = server.allocateActorChild(treeId, parentInvocationId,
              expiresAtMonotonicMs, request.target.isDatabase(), caller, callerNamespace,
              request.eventSource, request.eventPins);
          expiresAtMonotonicMs = request.allocation ? request.allocation->expiresAtMonotonicMs : server.rootDeadline();
        } else {
          auto allocation = server.allocateChild(treeId, parentInvocationId, callSequence, orderSequence,
              expiresAtMonotonicMs, request.target.isDatabase() ? SubrequestKind::d1 : SubrequestKind::object);
          expiresAtMonotonicMs = allocation.expiresAtMonotonicMs;
          allocation.timing = timing;
          request.allocation = std::move(allocation);
        }
        if (!server.perCallForTest() && (!actor || (request.source() && !request.target.isDatabase()))) {
          const auto& pins = request.allocation ? request.allocation->pins : request.eventPins;
          if (!pins || !(request.source()
              ? coworkerd::data::matchesObjectCaller(*request.source(), *pins, caller)
              : server.pinMatches(pins, caller))) {
            auto reason = "Durable Object call: the calling version disagrees with its lease's version pins";
            server.rejectPinMismatch(reason);
            server.observeLocalRefusal(server.refusal("VERSION_PIN_MISMATCH", reason, 409), "durableObject");
            context.initResults().setDispatcher(makeRejectionDispatcher(factory, headerTable, 409, "Conflict",
                "VERSION_PIN_MISMATCH", reason, expiresAtMonotonicMs));
            co_return;
          }
        }
      } catch (const kj::Exception& error) {
        std::string reason = error.getDescription().cStr();
        if (reason.find("D1 query budget exhausted") != std::string::npos) {
          auto detail = server.lastRejectionReason();
          server.observeLocalRefusal(server.refusal("D1_QUERY_BUDGET_EXHAUSTED", detail, 429), "durableObject");
          context.initResults().setDispatcher(makeD1BudgetRejection(factory, headerTable, "D1_QUERY_BUDGET_EXHAUSTED", detail));
          co_return;
        }
        const bool budget = reason.find("subrequest budget exhausted") != std::string::npos;
        const bool expired = reason.find("lease expired before execution") != std::string::npos;
        if (!budget && !expired) throw;
        auto detail = server.lastRejectionReason();
        if (detail.empty()) detail = reason;
        const char* code = budget ? "SUBREQUEST_BUDGET_EXHAUSTED" : "LEASE_EXPIRED";
        server.observeLocalRefusal(server.refusal(code, detail, budget ? 429 : 410), "durableObject");
        context.initResults().setDispatcher(budget && request.target.isDatabase()
            ? makeD1BudgetRejection(factory, headerTable, code, detail)
            : makeRejectionDispatcher(factory, headerTable, budget ? 429 : 410,
                budget ? "Too Many Requests" : "Gone", code, std::move(detail), expiresAtMonotonicMs));
        co_return;
      }
      auto dispatched = co_await durable.dispatch(std::move(request));
      context.initResults().setDispatcher(std::move(dispatched.dispatcher));
      if (awaitReady) co_return co_await std::move(dispatched.ready);
      out.ready = std::move(dispatched.ready);
      co_return;
    }
    KJ_REQUIRE(coworkerd::workerFullName(workerId), "invalid bound workerId");
    KJ_REQUIRE(safeName(versionId), "invalid bound versionId");
    KJ_REQUIRE(validSha256(contentHash), "invalid bound contentHash");
    KJ_REQUIRE(!treeId.empty(), "missing bound treeId");
    KJ_REQUIRE(safeName(treeId), "invalid bound treeId");
    KJ_REQUIRE(!parentInvocationId.empty(), "missing bound parent invocationId");
    KJ_REQUIRE(safeName(parentInvocationId), "invalid bound parent invocationId");
    KJ_REQUIRE(expiresAtMonotonicMs > 0, "missing bound lease deadline");
    if (server.requiresChildSequence() && !assetsCall) {
      KJ_REQUIRE(callSequence > 0, "missing bound call sequence");
      KJ_REQUIRE(orderSequence > 0, "missing bound order sequence");
    } else {
      KJ_REQUIRE(callSequence == 0, "unexpected bound call sequence");
      KJ_REQUIRE(orderSequence == 0, "unexpected bound order sequence");
    }
    pathMark(timing, "binding-descriptor");
    try {
      if (assetsCall) {
        KJ_REQUIRE(entrypoint.empty(), "an ASSETS Binding call names no entrypoint");
        auto pin = server.liveAssetPin(treeId, parentInvocationId,
            {workerId, versionId, contentHash, definitionHash}, expiresAtMonotonicMs);
        if (!pin) {
          auto reason = "ASSETS Binding version fields disagree with parent lease version pins";
          server.rejectPinMismatch(reason);
          server.observeLocalRefusal(server.refusal("VERSION_PIN_MISMATCH", reason, 409), "localBinding");
          context.initResults().setDispatcher(makeRejectionDispatcher(factory, headerTable, 409, "Conflict",
              "VERSION_PIN_MISMATCH", reason, expiresAtMonotonicMs));
          co_return;
        }
        std::string unavailable;
        std::shared_ptr<const VersionDefinition> version;
        std::shared_ptr<coworkerd::AssetReader> reader;
        if (server.catalogIngress()) {
          if (auto target = server.bindingTarget(parentInvocationId, *pin, true)) {
            version = std::move(target->version);
            reader = std::move(target->assets);
          } else {
            unavailable = "missing admitted ASSETS Binding";
          }
        } else {
          version = co_await server.resolveVersion(*pin, expiresAtMonotonicMs, unavailable);
        }
        if (version != nullptr && !(version->assets && version->assetsBinding())) {
          version = nullptr;
          unavailable = coworkerd::reasons::detail(coworkerd::reasons::DEFINITION_INCONSISTENT, "the version has no ASSETS Binding");
        }
        if (version == nullptr) {
          server.rejectVersionUnavailable(unavailable);
          server.observeLocalRefusal(server.refusal("VERSION_UNAVAILABLE", unavailable, 409), "localBinding");
          context.initResults().setDispatcher(makeRejectionDispatcher(factory, headerTable, 409, "Conflict",
              "VERSION_UNAVAILABLE", unavailable, expiresAtMonotonicMs));
          co_return;
        }
        if (assetHandoff) {
          assetHandoff->publish({std::move(version), expiresAtMonotonicMs, true, std::move(reader)});
          co_return;
        }
        context.initResults().setDispatcher(rpc::EventDispatcher::Client(kj::heap<AssetFirstDispatcher>(factory,
            kj::heap<AssetFirstHttpService>(assets, dispatcher, factory, std::move(version), std::nullopt, workerId,
                expiresAtMonotonicMs, std::move(reader)))));
        co_return;
      }
      if (auto refused = server.nodeDaemonMemoryRefusal(false)) {
        server.observeLocalRefusal(*refused, "localBinding");
        context.initResults().setDispatcher(rejectedDispatcher(factory, headerTable, *refused, expiresAtMonotonicMs));
        co_return;
      }
      auto allocation = server.allocateChild(
          treeId,
          parentInvocationId,
          callSequence,
          orderSequence,
          expiresAtMonotonicMs);
      // From here on the lease's own deadline: a WebSocket connection's is renewed past the one its runtime presents.
      expiresAtMonotonicMs = allocation.expiresAtMonotonicMs;
      allocation.timing = timing;
      allocation.entrypoint = entrypoint;
      allocation.nativeProps = std::move(nativeProps);
      allocation.fallbackProps = std::move(fallbackProps);
      pathMark(timing, "allocate-child");
      const VersionPin pin{workerId, versionId, contentHash, definitionHash};
      auto loopback = server.loopbackTarget(parentInvocationId, pin);
      const bool selfExport = loopback.has_value();
      if (!selfExport && !server.perCallForTest() && !server.pinMatches(allocation.pins, pin)) {
        auto reason = "Binding version fields disagree with parent lease version pins";
        server.rejectPinMismatch(reason);
        server.observeLocalRefusal(server.refusal("VERSION_PIN_MISMATCH", reason, 409), "localBinding");
        context.initResults().setDispatcher(makeRejectionDispatcher(factory, headerTable, 409, "Conflict",
            "VERSION_PIN_MISMATCH", reason, expiresAtMonotonicMs));
        co_return;
      }
      std::string unavailable;
      std::shared_ptr<const VersionDefinition> version;
      std::shared_ptr<coworkerd::AssetReader> reader;
      if (server.catalogIngress()) {
        auto target = selfExport ? std::move(loopback) : server.bindingTarget(parentInvocationId, pin, false);
        if (target) {
          version = std::move(target->version);
          allocation.workerSource = std::move(target->source);
          reader = std::move(target->assets);
          if (allocation.workerSource && allocation.workerSource->needsPolicy()) {
            auto prepared = co_await server.catalogIngress()->bindPolicyUntil(
                std::move(allocation.workerSource), server.clock(), expiresAtMonotonicMs, allocation.requestLease);
            if (auto error = std::get_if<coworkerd::catalog::Refusal>(&prepared)) {
              auto failure = server.refusal(error->code, error->reason, error->status);
              failure.notExecuted = true;
              failure.retryable = error->retryable;
              server.observeLocalRefusal(failure, "localBinding");
              context.initResults().setDispatcher(rejectedDispatcher(factory, headerTable, failure, expiresAtMonotonicMs));
              co_return;
            }
            allocation.workerSource = std::get<std::shared_ptr<const WorkerSource>>(std::move(prepared));
            KJ_REQUIRE(allocation.workerSource != nullptr && &allocation.workerSource->version() == version.get() &&
                allocation.workerSource->attached(), "binding policy changed the selected Worker");
          }
        } else {
          unavailable = "missing admitted Service Binding";
        }
      } else {
        version = co_await server.availableVersion(workerId, allocation.pins, unavailable, expiresAtMonotonicMs);
      }
      pathMark(timing, "resolve-definition");
      if (version == nullptr) {
        server.rejectVersionUnavailable(unavailable);
        server.observeLocalRefusal(server.refusal("VERSION_UNAVAILABLE", unavailable, 409), "localBinding");
        context.initResults().setDispatcher(makeRejectionDispatcher(factory, headerTable, 409, "Conflict",
            "VERSION_UNAVAILABLE", unavailable, expiresAtMonotonicMs));
        co_return;
      }
      // Forwarding-loop RPC calls already have an accepting owner and go
      // straight to its Worker preparation. Only fetch needs asset routing.
      if (!selfExport && version->assets && (awaitReady || !localOpen) &&
          (entrypoint.empty() || entrypoint == "default")) {
        if (assetHandoff) {
          assetHandoff->publish({version, expiresAtMonotonicMs, false, std::move(reader)});
          auto open = [this, version = std::move(version), allocation = std::move(allocation),
              workerId = std::move(workerId), localOpen = std::move(localOpen), remoteOpen = std::move(remoteOpen),
              nativeOpened]() mutable
              -> kj::Promise<std::optional<rpc::EventDispatcher::Client>> {
            const auto deadline = allocation.expiresAtMonotonicMs;
            try {
              auto dispatched = co_await dispatcher.dispatch(std::move(version), std::move(allocation),
                  std::move(workerId), std::move(localOpen), std::move(remoteOpen));
              co_await kj::mv(dispatched.ready);
              if (*nativeOpened) co_return std::nullopt;
              co_return std::move(dispatched.dispatcher);
            } catch (const kj::Exception& error) {
              if (coworkerd::rpcFailureCode(error) != "OVERLOADED" ||
                  !error.getDescription().contains("node Binding capability memory")) throw;
              auto refused = server.refusal("OVERLOADED", "node Binding capability memory", 503, true);
              co_return rejectedDispatcher(factory, headerTable, refused, deadline);
            }
          };
          context.initResults().setDispatcher(kj::heap<BindingAfterAssets>(std::move(open)));
          co_return;
        }
        if (allocation.fallbackProps) {
          allocation.nativeProps = co_await allocation.fallbackProps();
          allocation.fallbackProps = {};
        }
        // As at the ingress, the target's asset layer runs before its Worker
        // (wrangler routes a Binding without a named entrypoint through it).
        context.initResults().setDispatcher(rpc::EventDispatcher::Client(kj::heap<AssetFirstDispatcher>(factory,
            kj::heap<AssetFirstHttpService>(assets, dispatcher, factory, std::move(version), std::move(allocation), workerId,
                expiresAtMonotonicMs, std::move(reader)))));
        co_return;
      }
      auto dispatched = co_await dispatcher.dispatch(std::move(version), std::move(allocation), workerId,
          std::move(localOpen), std::move(remoteOpen));
      context.initResults().setDispatcher(std::move(dispatched.dispatcher));
      if (awaitReady) co_return co_await std::move(dispatched.ready);
      out.ready = std::move(dispatched.ready);
      co_return;
    } catch (const kj::Exception& error) {
      std::string reason = error.getDescription().cStr();
      if (reason.find("Binding call depth exceeds the hop limit") != std::string::npos) {
        std::string detail = "more than " + std::to_string(MAX_BINDING_DEPTH) + " nested calls to a Worker in one tree";
        server.observeLocalRefusal(server.refusal("BINDING_HOP_LIMIT", detail, 508), "localBinding");
        context.initResults().setDispatcher(makeRejectionDispatcher(factory, headerTable, 508, "Loop Detected",
            "BINDING_HOP_LIMIT", std::move(detail), expiresAtMonotonicMs));
        co_return;
      }
      const bool budget = reason.find("subrequest budget exhausted") != std::string::npos;
      const bool order = reason.find("Binding arrival out of order") != std::string::npos;
      const bool expired = reason.find("lease expired before execution") != std::string::npos;
      if (!budget && !order && !expired) throw;

      const uint status = budget ? 429 : expired ? 410 : 409;
      const char* statusText =
          budget ? "Too Many Requests" : expired ? "Gone" : "Conflict";
      auto detail = server.lastRejectionReason();
      if (detail.empty()) detail = reason;
      server.observeLocalRefusal(server.refusal(budget ? "SUBREQUEST_BUDGET_EXHAUSTED" :
          expired ? "LEASE_EXPIRED" : "BINDING_ARRIVAL_OUT_OF_ORDER", detail, status), "localBinding");
      context.initResults().setDispatcher(makeRejectionDispatcher(
          factory,
          headerTable,
          status,
          statusText,
          budget ? "SUBREQUEST_BUDGET_EXHAUSTED" :
              expired ? "LEASE_EXPIRED" : "BINDING_ARRIVAL_OUT_OF_ORDER",
          std::move(detail),
          expiresAtMonotonicMs));
      co_return;
    }  }

  kj::Promise<void> startEvent(StartEventContext context) override {
    auto metadata = context.getParams().getCfBlobJson();
    // A JS RPC session carries no cf: workerd sends none for one, in either direction (see JS_RPC_TARGET_TYPE_ID
    // above), so the envelope arrives as the name of the one method the session takes.
    if (metadata.size() == 0) {
      context.initResults(capnp::MessageSize{4, 1}).setDispatcher(kj::heap<RpcSessionDispatcher>(*this, NativeProps()));
      return kj::READY_NOW;
    }
    return startFetchEvent(context);
  }

  kj::Promise<void> startNativeEvent(StartNativeEventContext context) override {
    auto params = context.getParams();
    auto props = copyNativeProps(params.getCoworkerdProps());
    auto metadata = params.getCfBlobJson();
    if (metadata.size() == 0) {
      context.getResults().setDispatcher(kj::heap<RpcSessionDispatcher>(*this, std::move(props)));
      co_return;
    }
    capnp::MallocMessageBuilder message;
    auto descriptor = message.initRoot<rpc::BindingDescriptor>();
    capnp::JsonCodec json; json.setRejectUnknownFields(true); json.decode(metadata, descriptor);
    BindingDispatch::Dispatched out;
    co_await openBinding(descriptor.asReader(), pathTiming("binding"), out, true, std::move(props));
    context.getResults().setDispatcher(kj::mv(out.dispatcher));
  }

  kj::Promise<void> startFetchEvent(StartEventContext context) {
    auto timing = pathTiming("binding");
    auto metadata = context.getParams().getCfBlobJson();
    capnp::MallocMessageBuilder message;
    auto descriptor = message.initRoot<rpc::BindingDescriptor>();
    capnp::JsonCodec json;
    json.setRejectUnknownFields(true);
    json.decode(metadata, descriptor);
    BindingDispatch::Dispatched out;
    co_await openBinding(descriptor.asReader(), std::move(timing), out, true);
    context.initResults(capnp::MessageSize{4, 1}).setDispatcher(kj::mv(out.dispatcher));
  }

  // The target of a method call, for the session the runtime opened: the envelope is the method's name, the event it
  // opens is the same one a `fetch` through the Binding would open, and the answer is the target's own entrypoint --
  // workerd's own capability, behind this call tree's lease. Every method call the tenant then makes on it goes
  // straight to the target through this node, its arguments never decoded here.
  void observeRpcFailure(const std::string& code) { server.observeRpcFailure(code); }

  kj::Promise<capnp::Capability::Client> openRpcTarget(kj::StringPtr envelope,
      kj::Own<kj::PromiseFulfiller<void>> done, NativeProps nativeProps = {}) {
    auto timing = pathTiming("rpc");
    capnp::MallocMessageBuilder message;
    auto descriptor = message.initRoot<rpc::BindingDescriptor>();
    capnp::JsonCodec json;
    json.setRejectUnknownFields(true);
    json.decode(envelope, descriptor);
    const auto startedAt = monotonicTimeMs();
    const double presented = descriptor.getExpiresAtMonotonicMs();
    const double deadline = presented > 0 ? presented : server.rootDeadline();
    BindingDispatch::Dispatched out;
    co_await openBinding(descriptor.asReader(), std::move(timing), out, false, std::move(nativeProps));
    co_return co_await finishRpcTarget(descriptor.asReader(), std::move(out), kj::mv(done), startedAt, deadline);
  }

  kj::Promise<capnp::Capability::Client> finishRpcTarget(rpc::BindingDescriptor::Reader descriptor,
      BindingDispatch::Dispatched out, kj::Own<kj::PromiseFulfiller<void>> done, double startedAt, double deadline) {
    const bool durableCall = descriptor.hasDurableObject();
    auto started = out.dispatcher.jsRpcSessionRequest(capnp::MessageSize{4, 0}).send();
    server.observeRpcSession(durableCall);
    server.observeRpcProxied();
    recordRpcBinding(descriptor, startedAt, deadline);
    // The lease: a capability the target returned is the caller's for as long as the call tree lives, and no longer.
    // The lease running out is a failure of this call tree's capabilities, counted once under its own code.
    auto revoked = server.whenLeaseExpires(deadline, server.requestLeaseFor(descriptor.getParentInvocationId().cStr()))
        .catch_([&server = server](kj::Exception&& error) -> kj::Promise<void> {
      server.observeRpcFailure(rpcFailureCode(error));
      return kj::Promise<void>(kj::mv(error));
    });
    co_return capnp::membrane(capnp::Capability::Client(started.getTopLevel()),
        kj::refcounted<LeaseMembrane>(kj::mv(revoked), [&server = server, durableCall]() {
          server.observeRpcCall(durableCall);
        }, started.getSession(), kj::mv(out.ready), kj::mv(done), [&server = server]() { server.observeRpcReleased(); },
        [&server = server](const std::string& code) { server.observeRpcFailure(code); }));
  }

  void recordRpcBinding(rpc::BindingDescriptor::Reader descriptor, double startedAt, double deadline) {
    const bool durableCall = descriptor.hasDurableObject();
    // One [rpc] line per method call of a Binding, in the shape of a [do] line: who called, what it is addressed to
    // and how long the target's own capability took to come back.
    std::cout << std::setprecision(17) << "[rpc] {\"nodeId\":\"" << jsonEscape(server.placementConfig().serverId)
              << "\",\"target\":\"" << jsonEscape(std::string(descriptor.getWorkerId().cStr()) + "@" +
                     descriptor.getVersionId().cStr())
              << "\",\"entrypoint\":\"" << jsonEscape(descriptor.getEntrypoint().cStr())
              << "\",\"kind\":\"" << (durableCall ? "durableObject" : "serviceBinding")
              << "\",\"namespaceId\":\"" << (durableCall ? std::string(descriptor.getDurableObject().getNamespaceId().cStr()).substr(0, 12) : std::string())
              << "\",\"objectId\":\"" << (durableCall ? std::string(descriptor.getDurableObject().getObjectId().cStr()).substr(0, 12) : std::string())
              << "\",\"treeId\":\"" << jsonEscape(descriptor.getTreeId().cStr())
              << "\",\"parentInvocationId\":\"" << jsonEscape(descriptor.getParentInvocationId().cStr())
              << "\",\"elapsedMs\":" << monotonicTimeMs() - startedAt
              << ",\"expiresAtMonotonicMs\":" << deadline
              << ",\"observedAtUnixMs\":" << wallTimeMsForTest() << "}" << std::endl;
  }


private:
  ServerCore& server;
  PeerForwarder& peerForwarder;
  capnp::HttpOverCapnpFactory& factory;
  const kj::HttpHeaderTable& headerTable;
  coworkerd::AssetLayer assets;
  BindingDispatch dispatcher;
  DurableDispatch& durable;
};

kj::Promise<void> RpcSessionDispatcher::jsRpcSession(JsRpcSessionContext context) {
  auto paf = kj::newPromiseAndFulfiller<void>();
  auto results = context.initResults(capnp::MessageSize{4, 2});
  results.setTopLevel(kj::heap<RpcBindTarget>(bootstrap, kj::mv(paf.fulfiller), std::move(nativeProps)));
  // Resolves to a null capability once the caller has dropped the target: workerd's own signal that the session is
  // over (src/workerd/api/worker-rpc.c++, JsRpcSessionCustomEvent).
  results.setSession(paf.promise.then([]() { return rpc::JsRpcSession::Client(nullptr); },
      [](kj::Exception&&) { return rpc::JsRpcSession::Client(nullptr); }));
  return kj::READY_NOW;
}

kj::Promise<void> RpcBindTarget::bind(uint64_t interfaceId, uint16_t methodId,
    capnp::CallContext<capnp::AnyPointer, capnp::AnyPointer> context) {
  KJ_REQUIRE(interfaceId == JS_RPC_TARGET_TYPE_ID && methodId == 0,
      "a Binding's JS RPC session carries one method call");
  KJ_REQUIRE(!used, "a Binding's JS RPC session carries one method call");
  used = true;
  auto params = context.getParams().getAs<rpc::JsRpcTarget::CallParams>();
  KJ_REQUIRE(params.which() == rpc::JsRpcTarget::CallParams::METHOD_NAME,
      "a Binding's JS RPC session names its envelope");
  try {
    auto target = co_await bootstrap.openRpcTarget(params.getMethodName(), kj::mv(done), std::move(nativeProps));
    auto request = target.typelessRequest(interfaceId, methodId, params.totalSize(), {});
    auto builder = request.initAs<rpc::JsRpcTarget::CallParams>();
    builder.setMethodName(JS_RPC_BIND_METHOD);
    copyCallParams(params, builder);
    context.releaseParams();
    co_return co_await context.tailCall(kj::mv(request));
  } catch (const kj::Exception& error) {
    // Only the platform detail identifies a platform refusal. Application messages are opaque.
    bootstrap.observeRpcFailure(rpcFailureCode(error));
    throw;
  }
}

class BindingRpcService final: public kj::HttpService, public coworkerd::BindingPreparationOwner {
public:
  BindingRpcService(
      ServerCore& server,
      PeerForwarder& peerForwarder,
      DurableDispatch& durable,
      capnp::HttpOverCapnpFactory& factory,
      const kj::HttpHeaderTable& headerTable)
      : headerTable(headerTable), bootstrap([&] {
          auto owned = kj::heap<BindingBootstrap>(server, peerForwarder, durable, factory, headerTable);
          preparation = owned.get();
          return rpc::ThreadedBootstrap::Client(kj::mv(owned));
        }()), rpcServer(kj::cp(bootstrap)) {}

  kj::Promise<SocketAdmission> prepareSocket(
      coworkerd::ManagedWebSocketDelivery frame, coworkerd::IngressAttemptOpener& opener) override {
    return preparation->prepareSocket(std::move(frame), opener);
  }
  void observeRpcFailure(const std::string& code) override { preparation->observeRpcFailure(code); }
  kj::Promise<rpc::EventDispatcher::Client> prepareBinding(
      std::shared_ptr<const coworkerd::SelectedIngressRequest> selected,
      std::shared_ptr<coworkerd::IngressAttemptOpener> opener, FallbackProps props) override {
    return preparation->prepareBinding(std::move(selected), std::move(opener), std::move(props));
  }

  kj::Promise<void> request(
      kj::HttpMethod,
      kj::StringPtr,
      const kj::HttpHeaders&,
      kj::AsyncInputStream&,
      Response& response) override {
    return response.sendError(404, "Cap'n Proto CONNECT required", headerTable);
  }

  kj::Promise<void> connect(
      kj::StringPtr host,
      const kj::HttpHeaders&,
      kj::AsyncIoStream& connection,
      ConnectResponse& response,
      kj::HttpConnectSettings) override {
    KJ_REQUIRE(host == "coworkerd-server", "invalid Cap'n Proto CONNECT host");
    response.accept(200, "OK", kj::HttpHeaders(headerTable));
    return rpcServer.accept(connection);
  }

private:
  const kj::HttpHeaderTable& headerTable;
  BindingBootstrap* preparation = nullptr;
  rpc::ThreadedBootstrap::Client bootstrap;
  coworkerd::CoarseTwoPartyServer rpcServer;
};

class SourceService final: public kj::HttpService, public kj::HttpServerCallbacks {
public:
  SourceService(ServerCore& server, kj::LowLevelAsyncIoProvider& provider, kj::Timer& timer, const kj::HttpHeaderTable& headerTable)
      : server(server), provider(provider), timer(timer), headerTable(headerTable) {}

  // Cold reloads can coincide with HTTP idle expiry. KJ owns the Connection header;
  // use its callback to close source connections after each complete response.
  bool shouldClose() override { return true; }

  kj::Promise<void> request(
      kj::HttpMethod method,
      kj::StringPtr url,
      const kj::HttpHeaders&,
      kj::AsyncInputStream& body,
      Response& response) override {
    return serve(method, url, body, response).catch_([this, &response](kj::Exception&& error) {
      std::cerr << "[server] source request failed: "
                << cleanReason(error.getDescription().cStr()) << std::endl;
      return response.sendError(404, "Coworkerd source not found", headerTable);
    });
  }

  std::string logJson() const {
    return "{\"posts\":" + std::to_string(logPosts) + ",\"lines\":" + std::to_string(logLines) + ",\"cutLines\":" +
        std::to_string(logCutLines) + ",\"refusedPosts\":" + std::to_string(logRefusedPosts) + ",\"eventsOverBudget\":" +
        std::to_string(server.logEventsOverBudgetCount()) + "}";
  }

private:
  // The threaded kernel sends console lines with their Worker and invocation identity.
  static constexpr size_t MAX_LOG_POST_BYTES = 16 * 1024 * 1024, MAX_LOG_APPEND_BYTES = 2 * 1024 * 1024;
  static constexpr const char* LOG_EVENT_EXCEEDED = "Log size limit exceeded: more than 256 KB of lines in one event (a request, "
      "a request to a Durable Object, or a message of a WebSocket connection); the event's later lines are not kept";
  kj::Promise<void> log(kj::StringPtr url, kj::AsyncInputStream& body, Response& response) {
    const auto processId = queryParameter(url, "processId", true, "/v1/log");
    auto text = co_await body.readAllText(MAX_LOG_POST_BYTES);
    capnp::MallocMessageBuilder message;
    auto json = message.initRoot<capnp::JsonValue>();
    capnp::JsonCodec().decodeRaw(kj::arrayPtr(text.cStr(), text.size()), json);
    const auto workerId = coworkerd::json::text(json, "workerId"), versionId = coworkerd::json::text(json, "versionId");
    const auto invocationField = coworkerd::json::field(json, "invocationId");
    const std::string invocationId = invocationField.isString() ? invocationField.getString().cStr() : "";
    if (!coworkerd::workerFullName(workerId) || !safeName(versionId) || versionId.size() > 255 ||
        !(invocationId.empty() || (safeName(invocationId) && invocationId.size() <= 255))) {
      ++logRefusedPosts;
      KJ_FAIL_REQUIRE("a log post names an invalid Worker, version or invocation");
    }
    auto entries = coworkerd::json::field(json, "lines");
    KJ_REQUIRE(entries.isArray(), "a log post holds {workerId, versionId, invocationId, lines}");
    if (!invocationId.empty()) server.observeSocketLogEvents(invocationId);
    std::string lines;
    uint64_t kept = 0, cut = 0;
    ServerCore::LogBudget own;
    // messageBytes: the full size of a message its server already cut (the drainer marks the line truncated).
    auto append = [&](const std::string& name, std::string_view text, uint64_t messageBytes = 0) {
      auto line = coworkerd::tenantLineText(workerId, versionId, name, jsonEscape(std::string(text)),
          messageBytes > text.size() ? messageBytes : 0);
      if (lines.size() + line.size() > MAX_LOG_APPEND_BYTES) { ++cut; return; }
      lines += line;
      ++kept;
    };
    for (auto entry : entries.getArray()) {
      auto level = coworkerd::json::field(entry, "level"), text = coworkerd::json::field(entry, "message");
      if (!level.isString() || !text.isString()) { ++cut; continue; }
      const std::string name(level.getString().cStr());
      if (name != "debug" && name != "info" && name != "log" && name != "warn" && name != "error") { ++cut; continue; }
      const std::string_view value(text.getString().begin(), text.getString().size());
      bool warn = false;
      if (!server.chargeLogLine(invocationId, value.size(), own, warn)) {
        ++cut;
        if (warn) append("warn", LOG_EVENT_EXCEEDED);
        continue;
      }
      const auto sent = coworkerd::json::field(entry, "messageBytes");
      append(name, value, sent.isNumber() && sent.getNumber() > 0 ? uint64_t(sent.getNumber()) : 0);
    }
    ++logPosts;
    logLines += kept;
    logCutLines += cut;
    std::string answer = "{\"ok\":true,\"accepted\":0}";
    if (kept) answer = co_await timer.timeoutAfter(2 * kj::SECONDS, coworkerd::WorkerdOutput::appendTenantLines(provider, processId, lines));
    kj::HttpHeaders headers(headerTable);
    headers.setPtr(kj::HttpHeaderId::CONTENT_TYPE, "application/json");
    auto stream = response.send(200, "OK", headers, answer.size());
    co_await stream->write(kj::arrayPtr(answer.data(), answer.size()).asBytes());
  }

  kj::Promise<void> serve(
      kj::HttpMethod method,
      kj::StringPtr url,
      kj::AsyncInputStream& body,
      Response& response) {
    if (method == kj::HttpMethod::POST && coworkerd::requestPath(url) == "/v1/log") co_return co_await log(url, body, response);
    if (method == kj::HttpMethod::POST && coworkerd::requestPath(url) == "/v1/dispatch-state") {
      std::optional<std::string> refused;
      try {
        auto text = co_await body.readAllText(4096);
        capnp::MallocMessageBuilder message;
        auto json = message.initRoot<capnp::JsonValue>();
        capnp::JsonCodec().decodeRaw(kj::arrayPtr(text.cStr(), text.size()), json);
        refused = server.confirmCapacityRejection(coworkerd::json::text(json, "invocationId"),
            coworkerd::json::text(json, "receipt"), coworkerd::json::text(json, "state"), coworkerd::json::text(json, "reason"),
            coworkerd::json::field(json, "stage").isString() ? coworkerd::json::text(json, "stage") : "",
            coworkerd::json::field(json, "codeStage").isString() ? coworkerd::json::text(json, "codeStage") : "");
      } catch (const kj::Exception&) {}
      const std::string text = refused ? "{\"accepted\":true,\"refusal\":" + *refused + "}" : "{\"accepted\":false}";
      kj::HttpHeaders headers(headerTable); headers.setPtr(kj::HttpHeaderId::CONTENT_TYPE, "application/json");
      auto output = response.send(refused ? 200 : 409, refused ? "OK" : "Conflict", headers, text.size());
      co_await output->write(kj::arrayPtr(text.data(), text.size()).asBytes());
      co_return;
    }
    KJ_REQUIRE(method == kj::HttpMethod::GET, "source endpoint requires GET");
    auto workerId = queryParameter(url, "workerId");
    auto versionId = queryParameter(url, "versionId");
    auto contentHash = queryParameter(url, "contentHash");
    auto text = co_await server.sourceJson(workerId, versionId, contentHash,
        queryParameter(url, "invocationId", false), queryParameter(url, "processId", false),
        queryParameter(url, "processGeneration", false), queryParameter(url, "definitionHash", false));
    kj::HttpHeaders headers(headerTable);
    headers.setPtr(kj::HttpHeaderId::CONTENT_TYPE, "application/json");
    auto stream = response.send(200, "OK", headers, text.size());
    co_await stream->write(kj::arrayPtr(
        reinterpret_cast<const kj::byte*>(text.data()), text.size()));
  }

  ServerCore& server;
  kj::LowLevelAsyncIoProvider& provider;
  kj::Timer& timer;
  const kj::HttpHeaderTable& headerTable;
  uint64_t logPosts = 0, logLines = 0, logCutLines = 0, logRefusedPosts = 0;
};

// Forwards an ingress request to the Worker that serves it, and its response to the client. The ingress
// handling ends when the response is complete -- its last byte written to the client when its
// length is known (no byte for HEAD, 204, 304 or an empty body) -- not when the backend's RPC returns:
// the client may already reuse the connection for its next request. A backend result that arrives
// after that is only recorded (one line, `lateBackendFailures`) and leaves the connection alone. A
// response of unknown length ends with the backend's return: over Cap'n Proto its end cannot be told
// from a backend that died (a dropped body stream is ended implicitly). A backend that fails before
// the response is complete fails this request (the client sees it cut off). The backend's
// call is never cancelled by an early end, so the call accounting -- in-flight calls, the contexts a
// drain waits for -- still follows the backend.
// An upgrade request at the ingress (GatewayService) owns one node place while the handshake is pending or the relay
// is open. The tenant is recorded for diagnostics.
struct IngressWebSocket {
  WebSocketRegistry& registry;
  std::string tenant, workerId, versionId, treeId, executingNodeId;
  bool forwarded = false;
  double receivedAtMonotonicMs = monotonicTimeMs();
  const bool reserved;
  IngressWebSocket(WebSocketRegistry& registry, std::string tenant)
      : registry(registry), tenant(std::move(tenant)), reserved(registry.reserve(this->tenant)) {}
  ~IngressWebSocket() { if (reserved) registry.release(tenant); }
};

class HttpForwarder final: private kj::TaskSet::ErrorHandler {
public:
  HttpForwarder(ServerCore& server, PeerForwarder& peerForwarder, capnp::HttpOverCapnpFactory& factory)
      : server(server), peerForwarder(peerForwarder), factory(factory), tasks(*this) {}

  // `webSocket`: the request is an upgrade the ingress let through; a 101 from the Worker makes it a connection, relayed
  // here until it ends.
  kj::Promise<void> forward(
      OpenEvent opened,
      kj::HttpMethod method,
      kj::String url,
      kj::HttpHeaders headers,
      kj::AsyncInputStream& requestBody,
      kj::HttpService::Response& response, std::shared_ptr<coworkerd::RequestLease> requestLease,
      SharedPathTiming timing, std::string target, std::unique_ptr<IngressWebSocket> webSocket) {
    const auto requestLength = requestBody.tryGetLength();
    const bool bodylessRead = (method == kj::HttpMethod::GET || method == kj::HttpMethod::HEAD) &&
        requestLength.orDefault(1) == 0;
    kj::Own<kj::HttpService> workerService;
    const bool forwardedUpgrade = webSocket && webSocket->forwarded;
    if (forwardedUpgrade) {
      workerService = peerForwarder.openForwardedUpgrade(opened.dispatcher);
      if (workerService.get() != nullptr) pathMark(timing, "peer-websocket-direct");
    } else if (webSocket || bodylessRead) {
      auto upgradeAt = webSocket ? std::optional(webSocket->receivedAtMonotonicMs) : std::nullopt;
      workerService = server.openLocalRootHttp(opened.dispatcher, upgradeAt);
    }
    const bool direct = workerService.get() != nullptr;
    const bool localUpgrade = webSocket && !forwardedUpgrade && direct;
    capnp::RemotePromise<rpc::EventDispatcher::GetHttpServiceResults> getHttp = nullptr;
    if (!direct) {
      getHttp = opened.dispatcher.getHttpServiceRequest().send();
      workerService = factory.capnpToKj(getHttp.getHttp());
    }
    if (webSocket) opened.dispatcher = nullptr;
    if (!webSocket) {
      server.recordHttpForward(direct);
      co_await coworkerd::relayExecutionHttp(tasks,
          kj::mv(workerService).attach(kj::mv(getHttp)), std::move(opened), requestLease,
          server.clock(), method, kj::mv(url), kj::mv(headers), requestBody, response, coworkerd::HttpRelayHooks{
        .headers = [timing](uint) { pathMark(timing, "response-headers"); },
        .complete = [] { return wallTimeMsForTest(); },
        .lateFailure = [this, target = std::move(target)](const kj::Exception& error, uint64_t completedAt) {
          server.lateBackendFailure(target, error, completedAt);
        },
      });
      pathMark(timing, "response-end");
      if (timing) timing->emit();
      co_return;
    }
    auto exchange = kj::heap<Exchange>(server, response, method, timing, std::move(target),
        std::move(requestLease), std::move(webSocket), localUpgrade);
    auto& ref = *exchange;
    auto body = kj::newOneWayPipe(requestLength);
    auto ownHeaders = kj::heap(kj::mv(headers));
    auto backend = workerService->request(method, url, *ownHeaders, *body.in, ref);
    ref.track(kj::mv(backend).attach(kj::mv(body.in), kj::mv(workerService), kj::mv(getHttp), kj::mv(url),
        kj::mv(ownHeaders), kj::mv(opened.ready)));
    auto upload = requestBody.pumpTo(*body.out)
        .then([out = kj::mv(body.out)](uint64_t) mutable {
      // Destroying the request body writes HTTP EOF. Do this as soon as upload completes instead
      // of retaining it until the response pump also finishes, which would deadlock duplex echo.
      out = nullptr;
    });
    co_await kj::joinPromisesFailFast(kj::arr(kj::mv(upload), ref.whenDone()));
    pathMark(timing, "response-end");
    if (timing) timing->emit();
    // A connection's relay ended: its socket to the client goes before the request here returns, as KJ requires.
    ref.endWebSocket();
    // The response is complete; the backend's return may still be on its way.
    if (!ref.backendSettled()) tasks.add(ref.releaseBackend().attach(kj::mv(exchange)));
  }

private:
  // The response the backend sends, relayed to the client as it arrives.
  class Exchange final: public LocalWebSocketResponse {
  public:
    Exchange(ServerCore& server, kj::HttpService::Response& client, kj::HttpMethod method, SharedPathTiming timing,
        std::string target, std::shared_ptr<coworkerd::RequestLease> requestLease,
        std::unique_ptr<IngressWebSocket> webSocket, bool localUpgrade)
        : server(server), client(client), method(method), timing(std::move(timing)), target(std::move(target)),
          requestLease(std::move(requestLease)), localUpgrade(localUpgrade), webSocket(std::move(webSocket)) {
      auto paf = kj::newPromiseAndFulfiller<void>();
      done = kj::mv(paf.promise);
      doneFulfiller = kj::mv(paf.fulfiller);
    }
    ~Exchange() noexcept(false) {
      KJ_IF_SOME(cancel, cancelLocalHandoff) { cancel(); }
    }
    void track(kj::Promise<void> request) {
      backend = request.then([this]() { settled(kj::none); }, [this](kj::Exception&& error) { settled(kj::mv(error)); })
          .eagerlyEvaluate(nullptr);
    }
    // Resolves once the response is complete or the backend returned; rejects when the backend failed first.
    kj::Promise<void> whenDone() { return kj::mv(done); }
    bool backendSettled() const { return isSettled; }
    kj::Promise<void> releaseBackend() { return kj::mv(backend); }

    kj::Own<kj::AsyncOutputStream> send(uint status, kj::StringPtr statusText, const kj::HttpHeaders& headers,
        kj::Maybe<uint64_t> expectedBodySize = kj::none) override {
      KJ_REQUIRE(!started, "the backend sent a second response");
      pathMark(timing, "response-headers");
      started = true;
      // A regular HTTP response declines the upgrade. Its body can outlive the handshake.
      webSocket.reset();
      expected = expectedBodySize;
      clientBody = client.send(status, statusText, headers, expectedBodySize);
      bool empty = method == kj::HttpMethod::HEAD;
      KJ_IF_SOME(size, expected) { empty = empty || size == 0; }
      if (empty) {
        complete();
        return kj::heap<kj::NullStream>();
      }
      return kj::heap<Relay>(*this);
    }
    // The Worker answered the upgrade with 101: KJ answers the client's handshake (Sec-WebSocket-Accept) with the Worker's
    // headers, and the connection's relay on this node runs between the client and a pipe whose other end goes back
    // toward the node that executes it (this one or another).
    kj::Own<kj::WebSocket> acceptWebSocket(const kj::HttpHeaders& headers) override {
      KJ_REQUIRE(webSocket != nullptr && !started, "a WebSocket was not requested");
      pathMark(timing, "response-headers");
      started = true;
      auto socket = client.acceptWebSocket(headers);
      server.webSockets().accountReceive(*socket);
      requestLease->beginDrain();
      // The local execution relay owns the client socket through the close.
      if (localUpgrade) return socket;
      WebSocketRelay::Identity identity;
      identity.nodeId = server.placementConfig().serverId;
      identity.workerId = webSocket->workerId; identity.versionId = webSocket->versionId; identity.treeId = webSocket->treeId;
      identity.forwarded = webSocket->forwarded;
      identity.peerNodeId = webSocket->forwarded ? webSocket->executingNodeId : std::string();
      identity.protocol = headerValue(headers, "sec-websocket-protocol");
      identity.handshakeMs = monotonicTimeMs() - webSocket->receivedAtMonotonicMs;
      auto pipe = kj::newWebSocketPipe();
      relay = kj::heap<WebSocketRelay>(server.webSockets(), server.clock(), WebSocketRegistry::Role::INGRESS, std::move(identity),
          kj::mv(socket), kj::mv(pipe.ends[1]), WebSocketRelay::Hooks{
            .propagateAbruptClose = true, .clientReceiveBudgeted = true});
      relayTask = relay->run().then([this]() { complete(); }, [this](kj::Exception&&) { complete(); }).eagerlyEvaluate(nullptr);
      return kj::mv(pipe.ends[0]);
    }
    // Give back the ingress place with the relay. The backend may still be finishing.
    void endWebSocket() {
      relayTask = kj::none;
      relay = nullptr;
      webSocket.reset();
    }
    void endLocalWebSocket() override {
      KJ_ASSERT(localUpgrade);
      webSocket.reset();
      complete();
    }
    void keepLocalManagedSocket(kj::Promise<void> closed, kj::Function<void()> cancel) override {
      KJ_ASSERT(localUpgrade && webSocket && cancelLocalHandoff == kj::none);
      cancelLocalHandoff = kj::mv(cancel);
      relayTask = kj::mv(closed).then([this]() {
        endLocalWebSocket();
      }).eagerlyEvaluate(nullptr);
      if (const auto* test = std::getenv("COWORKERD_DO_TEST_LIFECYCLE_DIR")) {
        auto gate = fs::path(test) / "cancel-committed-local-exchange";
        std::error_code error;
        if (fs::exists(gate, error)) {
          std::cout << "[websocket-test] committed exchange awaiting cancellation" << std::endl;
          cancelLocalHandoffForTest = server.clock().timeoutAfter(45 * kj::SECONDS,
              waitForSocketTestGate(server.clock(), std::move(gate))).then([this]() {
            if (doneFulfiller->isWaiting()) {
              doneFulfiller->reject(KJ_EXCEPTION(DISCONNECTED, "test canceled the committed exchange"));
            }
          }).eagerlyEvaluate(nullptr);
        }
      }
    }

  private:
    class Relay final: public kj::AsyncOutputStream {
    public:
      explicit Relay(Exchange& exchange): exchange(exchange) {}
      kj::Promise<void> write(kj::ArrayPtr<const kj::byte> buffer) override { return exchange.write(buffer.size(), buffer); }
      kj::Promise<void> write(kj::ArrayPtr<const kj::ArrayPtr<const kj::byte>> pieces) override {
        uint64_t size = 0;
        for (auto& piece : pieces) size += piece.size();
        return exchange.write(size, pieces);
      }
      kj::Promise<void> whenWriteDisconnected() override {
        return exchange.clientBody.get() != nullptr ? exchange.clientBody->whenWriteDisconnected() : kj::Promise<void>(kj::NEVER_DONE);
      }
    private:
      Exchange& exchange;
    };

    template <typename Data>
    kj::Promise<void> write(uint64_t size, Data data) {
      if (size == 0) return kj::READY_NOW;
      KJ_REQUIRE(clientBody.get() != nullptr && !completed, "response body written after its end");
      written += size;
      return clientBody->write(data).then([this]() {
        KJ_IF_SOME(length, expected) { if (written >= length) complete(); }
      });
    }
    void complete() {
      if (completed) return;
      completed = true;
      completedAtUnixMs = wallTimeMsForTest();
      clientBody = nullptr;  // the response is whole; the client may reuse its connection
      requestLease->beginDrain();
      if (doneFulfiller->isWaiting()) doneFulfiller->fulfill();
    }
    void settled(kj::Maybe<kj::Exception> failure) {
      isSettled = true;
      // A connection ends with its relay, which sees the backend's failure on its own side.
      if (relay.get() != nullptr || cancelLocalHandoff != kj::none) return;
      KJ_IF_SOME(error, failure) {
        if (completed) {
          server.lateBackendFailure(target, error, completedAtUnixMs);
          return;
        }
        if (clientBody.get() != nullptr) {
          clientBody->abortWrite(error.clone());
          clientBody = nullptr;
        }
        if (doneFulfiller->isWaiting()) doneFulfiller->reject(kj::mv(error));
        return;
      }
      if (!completed && !started) {
        if (doneFulfiller->isWaiting()) doneFulfiller->reject(KJ_EXCEPTION(FAILED, "the backend returned without a response"));
        return;
      }
      // The backend finished an unknown-length body. Closing the writer sends EOF.
      // A body shorter than its declared length makes the client connection close.
      complete();
    }

    ServerCore& server;
    kj::HttpService::Response& client;
    kj::HttpMethod method;
    SharedPathTiming timing;
    std::string target;
    std::shared_ptr<coworkerd::RequestLease> requestLease;
    kj::Promise<void> done = nullptr;
    kj::Own<kj::PromiseFulfiller<void>> doneFulfiller;
    kj::Own<kj::AsyncOutputStream> clientBody;
    kj::Maybe<uint64_t> expected;
    uint64_t written = 0, completedAtUnixMs = 0;
    bool started = false, completed = false, isSettled = false;
    const bool localUpgrade;
    std::unique_ptr<IngressWebSocket> webSocket;
    kj::Maybe<kj::Function<void()>> cancelLocalHandoff;
    kj::Maybe<kj::Promise<void>> cancelLocalHandoffForTest;
    kj::Own<WebSocketRelay> relay;
    kj::Maybe<kj::Promise<void>> relayTask;  // destroyed before the relay
    // Last: destroyed first, with the backend's relay into this exchange.
    kj::Promise<void> backend = nullptr;
  };

  void taskFailed(kj::Exception&& error) override {
    std::cerr << "[server] forwarder task failed: " << cleanReason(error.getDescription().cStr()) << std::endl;
  }

  ServerCore& server;
  PeerForwarder& peerForwarder;
  capnp::HttpOverCapnpFactory& factory;
  kj::TaskSet tasks;
};

// ---------------------------------------------------------------------------
// Trial load: POST /__coworkerd/trial-load, served on the HTTP listener
// and on the peer listener (a member's advertised address). Both listeners
// use one authenticated service on CONTROL. A file deployment's JSON names a
// published version, {"workerId","versionId","definitionHash"}, with optional
// "contentHash" (lets the definition be fetched from the object store),
// "revision" (the file deployment revision this Server's view must reach
// first), "timeoutMs" (whole trial, default 5000) and "routed"
// (the Worker has routes, so its default export must serve fetch), and "limits"
// (the prospective CPU/memory budget; absent fields select node defaults). The answer
// is 200 with a verdict, 400 for a malformed request.
//
// A bucket deployment uses application/x-ndjson. Line one carries workerId,
// contentHash, revision (the base) and timeoutMs in at most 8192 bytes
// including LF. The rest is the exact proposed manifest at base + 1 with
// the base computation id, up to one manifest read budget. Excess is 413.
// The node derives routes, limits and version pins from this private view.
// The two slots cover concurrent writers from body read through dispatch.
// Further attempts get 503 without buffering a third view.
//
// Verdict categories: MISSING_MODULE, SYNTAX_ERROR, TOP_LEVEL_THROW,
// TOP_LEVEL_AWAIT (a top-level await that never settles: workerd refuses it
// at once), ENTRYPOINT_MISSING, COMPATIBILITY_FLAG (a node:* module the
// version's flags do not provide), UNSUPPORTED_NODE_MODULE (Node compatibility is on but
// the module is unavailable with these settings), INVALID_MODULE (Wasm or data that cannot be
// compiled or decoded), LIMIT_EXCEEDED (CPU or memory, while loading),
// TIMEOUT (while loading), LOAD_FAILED (anything else, e.g. the process died
// without a culprit), and UNAVAILABLE (this Server could not try: no
// definition, secrets or code in time, no process, another definition).
// Messages are cleaned: no absolute path, no value of the version's secrets
// or variables, no JSON input, at most 400 bytes.

struct TrialRequest {
  std::string workerId, versionId, definitionHash, contentHash;
  uint64_t revision = 0;
  uint32_t timeoutMs = 5000;
  bool routed = false;
  // File-backed trials carry explicit limits. Catalog trials derive them
  // from the private edit and its selected binding closure.
  std::optional<coworkerd::WorkerLimits> limits;
  std::optional<coworkerd::state::Manifest> edit;
};

class TrialService final {
public:
  static constexpr const char* PATH = "/__coworkerd/trial-load";
  TrialService(ServerCore& server, kj::Timer& timer, capnp::HttpOverCapnpFactory& factory, const kj::HttpHeaderTable& headers)
      : server(server), timer(timer), factory(factory), headers(headers) {}

  static constexpr uint64_t BODY_LIMIT = 8192;
  kj::Promise<void> serve(kj::HttpMethod method, const kj::HttpHeaders& requestHeaders,
      kj::AsyncInputStream& body, kj::HttpService::Response& response) {
    if (method != kj::HttpMethod::POST) {
      co_return co_await send(response, 405, "Method Not Allowed", "{\"error\":\"trial-load requires POST\"}");
    }
    if (auto* catalog = server.catalogIngress()) {
      using namespace coworkerd::catalog;
      auto type = requestHeaders.get(kj::HttpHeaderId::CONTENT_TYPE);
      if (type == kj::none || KJ_ASSERT_NONNULL(type) != coworkerd::state::ActivationTrial::MEDIA_TYPE)
        co_return co_await invalidTrial(response);
      if (pending >= MAX_TRIALS) {
        co_return co_await send(response, 503, "Service Unavailable", "{\"error\":\"trial capacity reached\"}");
      }
      std::optional<std::string> answer;
      {
        ++pending;
        KJ_DEFER(--pending);
        TrialInput input = TrialInputError::INVALID;
        try {
          input = co_await timer.timeoutAfter(60 * kj::SECONDS, readTrial(body, catalog->manifestReadBudget()));
        } catch (const kj::Exception&) {}
        if (auto error = std::get_if<TrialInputError>(&input)) {
          if (*error == TrialInputError::TOO_LARGE)
            co_return co_await send(response, 413, "Payload Too Large", "{\"error\":\"trial record too large\"}");
          co_return co_await invalidTrial(response);
        }
        auto& trial = std::get<coworkerd::state::ActivationTrial>(input);
        auto& pin = trial.target;
        TrialRequest request{std::move(pin.workerId), std::move(pin.versionId), std::move(pin.definitionHash),
            std::move(pin.contentHash), trial.edit.revision, trial.timeoutMs, trial.routed, {}, std::move(trial.edit)};
        answer = co_await run(std::move(request));
      }
      if (!answer) co_return co_await invalidTrial(response);
      co_return co_await send(response, 200, "OK", std::move(*answer));
    }
    // At most BODY_LIMIT bytes (read with one more: KJ's limit fails once it is reached).
    kj::Maybe<kj::String> read;
    try { read = co_await body.readAllText(BODY_LIMIT + 1); } catch (const kj::Exception&) {}
    if (read == kj::none || KJ_ASSERT_NONNULL(read).size() > BODY_LIMIT) {
      co_return co_await send(response, 413, "Payload Too Large",
          "{\"error\":\"invalid trial request\",\"reason\":\"a trial request is at most 8192 bytes\"}");
    }
    auto text = kj::mv(KJ_ASSERT_NONNULL(read));
    TrialRequest request;
    std::string invalid;
    try { request = parse(text); }
    catch (const kj::Exception& error) { invalid = error.getDescription().cStr(); }
    if (!invalid.empty()) {
      co_return co_await send(response, 400, "Bad Request",
          "{\"error\":\"invalid trial request\",\"reason\":\"" + jsonEscape(invalid) + "\"}");
    }
    auto answer = co_await run(std::move(request));
    co_return co_await send(response, 200, "OK", std::move(answer.value()));
  }

private:
  ServerCore& server;
  kj::Timer& timer;
  capnp::HttpOverCapnpFactory& factory;
  const kj::HttpHeaderTable& headers;
  static constexpr unsigned MAX_TRIALS = 2;
  unsigned pending = 0;

  kj::Promise<void> invalidTrial(kj::HttpService::Response& response) {
    return send(response, 400, "Bad Request", "{\"error\":\"invalid trial request\"}");
  }

  static TrialRequest parse(kj::StringPtr text) {
    capnp::MallocMessageBuilder message;
    auto json = message.initRoot<capnp::JsonValue>();
    capnp::JsonCodec().decodeRaw(text.asArray(), json);
    KJ_REQUIRE(json.isObject(), "the body must be a JSON object");
    TrialRequest request;
    for (auto entry : json.getObject()) {
      const std::string name = entry.getName().cStr();
      auto value = entry.getValue();
      auto string = [&]() { KJ_REQUIRE(value.isString(), "expected a string", name.c_str()); return std::string(value.getString().cStr()); };
      if (name == "workerId") request.workerId = string();
      else if (name == "versionId") request.versionId = string();
      else if (name == "definitionHash") request.definitionHash = string();
      else if (name == "contentHash") request.contentHash = string();
      else if (name == "revision") {
        auto digits = value.isString() ? string() : std::string();
        if (value.isNumber()) digits = std::to_string(static_cast<uint64_t>(value.getNumber()));
        KJ_REQUIRE(!digits.empty() && digits.size() <= 19 &&
            std::all_of(digits.begin(), digits.end(), [](unsigned char c) { return c >= '0' && c <= '9'; }), "invalid revision");
        request.revision = std::stoull(digits);
      } else if (name == "timeoutMs") {
        KJ_REQUIRE(value.isNumber() && value.getNumber() >= 1 && value.getNumber() <= 60000, "timeoutMs must be 1..60000");
        request.timeoutMs = static_cast<uint32_t>(value.getNumber());
      } else if (name == "routed") {
        KJ_REQUIRE(value.isBoolean(), "routed must be a boolean");
        request.routed = value.getBoolean();
      } else if (name == "limits") {
        request.limits = coworkerd::readWorkerLimits(value);
      } else KJ_FAIL_REQUIRE("unknown field", name.c_str());
    }
    KJ_REQUIRE(coworkerd::workerFullName(request.workerId) && safeName(request.versionId), "invalid workerId or versionId");
    KJ_REQUIRE(validSha256(request.definitionHash), "invalid definitionHash");
    KJ_REQUIRE(request.contentHash.empty() || validSha256(request.contentHash), "invalid contentHash");
    return request;
  }

  static int64_t micros(double ms) { return static_cast<int64_t>(std::max(0.0, ms) * 1000); }
  static constexpr double VIEW_WAIT_MS = 1000;

  kj::Promise<std::string> probe(const VersionDefinition& version,
      const std::shared_ptr<coworkerd::ProcessCall>& process, const std::string& invocationId,
      double deadline, const coworkerd::WorkerLimits* limits, std::shared_ptr<const WorkerSource> source) {
    std::optional<WorkerLoads::Probe> load;
    auto opened = [&] {
      try {
        return server.openTrial(version, process, invocationId, deadline, limits, source, load);
      } catch (const ProcessUnavailable& error) {
        // Nothing was sent (the secret dictionary could not take the values): this node's condition, not the code's.
        auto failure = KJ_EXCEPTION(DISCONNECTED, "not sent", error.reason.c_str());
        failure.setDetail(TRIAL_NOT_SENT_DETAIL, kj::heapArray<kj::byte>(0));
        kj::throwFatalException(kj::mv(failure));
      }
    }();
    auto ready = kj::mv(opened.ready);
    auto getHttp = opened.dispatcher.getHttpServiceRequest().send();
    auto service = factory.capnpToKj(getHttp.getHttp());
    auto client = kj::newHttpClient(*service);
    kj::HttpHeaders requestHeaders(headers);
    auto call = client->request(kj::HttpMethod::GET, "http://coworkerd-trial/", requestHeaders, uint64_t(0));
    auto exit = process->onExit().then([]() -> kj::HttpClient::Response { KJ_UNREACHABLE; });
    auto response = co_await timer.timeoutAfter(micros(deadline - monotonicTimeMs()) * kj::MICROSECONDS,
        kj::mv(call.response).exclusiveJoin(kj::mv(exit)));
    auto body = co_await timer.timeoutAfter(micros(deadline - monotonicTimeMs()) * kj::MICROSECONDS,
        response.body->readAllText(65536));
    KJ_REQUIRE(response.statusCode == 200, "the runtime answered the trial with an HTTP error", response.statusCode);
    co_return std::string(body.cStr());
  }


  kj::Promise<std::optional<std::string>> run(TrialRequest request) {
    const auto started = monotonicTimeMs();
    const auto startedAtUnixMs = wallTimeMsForTest();
    const double deadline = started + request.timeoutMs;
    const auto& config = server.placementConfig();
    TrialVerdict verdict;
    std::string invocationId, processId, entrypoint = "null", culprit;
    uint64_t generation = 0;
    bool dispatched = false, coldLoad = false, quarantined = false;
    double waitMs = 0, codeMs = 0, probeMs = 0, loadMs = -1;
    std::vector<std::string> secrets, variables;

    std::shared_ptr<const VersionDefinition> version;
    std::shared_ptr<const WorkerSource> source;
    std::unique_ptr<coworkerd::catalog::PendingPlacement> placement;
    std::string waiting;
    auto* catalog = server.catalogIngress();
    if (request.edit.has_value() != (catalog != nullptr) || (catalog && request.limits)) {
      waiting = "the matching deployment";
    } else if (catalog) {
      waiting = "a verified tenant proposal";
      VersionPin pin{request.workerId, request.versionId, request.contentHash, request.definitionHash};
      auto computation = request.edit->computation;
      try {
        auto prepared = co_await timer.timeoutAfter(micros(deadline - monotonicTimeMs()) * kj::MICROSECONDS,
            catalog->trial(pin, std::move(*request.edit)));
        if (auto error = std::get_if<coworkerd::catalog::Refusal>(&prepared); error && error->status == 400)
          co_return std::nullopt;
        auto result = std::get_if<coworkerd::catalog::ReceivedWorker>(&prepared);
        if (result && result->placement && result->source && result->source->bound().pin == pin &&
            result->source->tenant()->manifest.revision == request.revision &&
            result->source->tenant()->manifest.computation == computation && monotonicTimeMs() < deadline) {
          placement = std::move(result->placement);
          source = std::move(result->source);
          version = std::shared_ptr<const VersionDefinition>(source, &source->version());
          waiting.clear();
        }
      } catch (const kj::Exception&) {
        // Storage diagnostics and the proposed manifest stay private.
      } catch (const std::exception&) {}
    } else {
      // The definition by its hash: this Server's index, else (with the
      // content hash) the object store, where it is published before its
      // key; else wait for this Server's view to apply the key. A version
      // with secrets also waits for the view to reach the revision the tool
      // read (the values it validated reach the runtime with the definition);
      // a version without needs nothing else from the view. A revision this
      // Server has not applied yet makes it read the desired state at once
      // rather than at its next poll -- also when the definition is not found:
      // a view behind the tool's may still name the label with another
      // definition (a tenant deleted and created again since this Server's last
      // poll), which refuses the fetch until the view forgets it, so the fetch
      // is tried again after that read. Normally all of this takes
      // milliseconds; a Server cut off from the object store gives up after
      // VIEW_WAIT_MS, so that the tool soon tries another.
      const double viewDeadline = std::min(deadline, started + VIEW_WAIT_MS);
      bool fetched = false, refreshed = false;
      while (true) {
        version = server.definitionByHash(request.definitionHash);
        if (!version && !request.contentHash.empty() && !fetched) {
          fetched = true;
          std::string reason;
          version = co_await server.resolveVersion({request.workerId, request.versionId, request.contentHash,
              request.definitionHash}, viewDeadline, reason);
        }
        waiting = !version ? "the definition" :
            !version->secrets.empty() && server.deploymentRevision() < request.revision
                ? "deployment revision " + std::to_string(request.revision) + " (the version's secrets)" :
            !server.missingSecrets(*version).empty() ? "the values of the version's secrets" : "";
        if (waiting.empty() || monotonicTimeMs() >= viewDeadline) break;
        if (!refreshed && (version || server.deploymentRevision() < request.revision)) {
          refreshed = true;
          if (!version) fetched = false;
          co_await server.refreshDesiredState().exclusiveJoin(timer.afterDelay(
              static_cast<int64_t>(std::max(0.0, viewDeadline - monotonicTimeMs()) * 1000) * kj::MICROSECONDS));
          continue;
        }
        co_await timer.afterDelay(5 * kj::MILLISECONDS);
      }
    }
    waitMs = monotonicTimeMs() - started;
    // Not getting as far as loading is this Server's condition, not a
    // verdict on the code: UNAVAILABLE, and the tool tries another member.
    if (!waiting.empty()) {
      verdict = {"UNAVAILABLE", "", catalog ? "cannot verify the tenant proposal before loading" :
          "timed out before loading: this Server does not have " + waiting};
    } else if (version->workerId != request.workerId || version->versionId != request.versionId) {
      verdict = {"UNAVAILABLE", "", "the definition hash names another Worker version"};
    } else if (!version->hasCode()) {
      verdict.message = "nothing to load: the version serves static assets only";
    } else {
      std::tie(secrets, variables) = server.trialRedactions(*version, source.get());
      const auto codeStarted = monotonicTimeMs();
      std::string unavailable;
      if (!source) unavailable = co_await server.ensureCode(*version, deadline);
      codeMs = monotonicTimeMs() - codeStarted;
      // A trial carries the version's secrets as a call does: they must fit in this node's secret dictionary.
      const auto secretsRefused = unavailable.empty() ? server.admitSecrets(*version, false, source.get()) : std::nullopt;
      std::shared_ptr<coworkerd::ProcessCall> process;
      if (unavailable.empty() && !secretsRefused && (!placement || catalog->trialCurrent(*placement))) {
        process = server.trialProcess(version->workerId, source.get());
        if (!process && placement) {
          auto startedWait = monotonicTimeMs();
          if (co_await server.waitForTrial(*source, *placement, deadline) &&
              monotonicTimeMs() < deadline && catalog->trialCurrent(*placement)) {
            process = server.trialProcess(version->workerId, source.get());
          }
          waitMs += monotonicTimeMs() - startedWait;
        }
      }
      if (!unavailable.empty()) {
        verdict = {"UNAVAILABLE", "", monotonicTimeMs() >= deadline ? "timed out before loading: fetching the code" : unavailable};
      } else if (secretsRefused) {
        verdict = {"UNAVAILABLE", "", *secretsRefused};
      } else if (!process) {
        verdict = {"UNAVAILABLE", "", server.trialsQuarantined() ? "no ready quarantine process" : "no ready workerd process"};
      } else {
        invocationId = server.nextTrialInvocationId();
        processId = process->processId;
        generation = process->generation;
        dispatched = true;
        const auto probeStarted = monotonicTimeMs();
        auto applied = source ? source->bound().limits :
            request.limits.value_or(server.effectiveLimits(request.workerId));
        if (!applied.cpuMs) applied.cpuMs = server.cpuLimitMs();
        if (!applied.memoryMiB) applied.memoryMiB = server.memoryLimitMiB();
        applied.cpuMs = std::min(applied.cpuMs, 300000u);
        std::string report, failure, notSent;
        bool timedOut = false;
        try {
          report = co_await probe(*version, process, invocationId, deadline,
              request.limits ? &*request.limits : nullptr, source);
        } catch (const kj::Exception& error) {
          if (error.getDetail(TRIAL_NOT_SENT_DETAIL) != kj::none) notSent = "this node's secret dictionary cannot take the version's secret values now";
          else failure = error.getDescription().cStr();
          timedOut = monotonicTimeMs() >= deadline;
        }
        bool exited = false;
        if (!failure.empty() && !timedOut) {
          // The connection to workerd failed: let the pool observe the exit
          // (it reads the culprit then), bounded.
          std::string ended;
          try { co_await timer.timeoutAfter(1000 * kj::MILLISECONDS, process->onExit()); }
          catch (const kj::Exception& error) { ended = error.getDescription().cStr(); }
          exited = ended.find("exited") != std::string::npos;
          if (exited) culprit = server.culpritOf(invocationId);
        }
        // The probe ends here, whatever happened: its process call is released,
        // and on a timeout the request into workerd is cancelled.
        const bool cpuExceeded = process->cpuLimitExceeded(), memoryExceeded = process->memoryLimitExceeded();
        process->finish();
        probeMs = monotonicTimeMs() - probeStarted;
        if (!notSent.empty()) {
          dispatched = false;
          verdict = {"UNAVAILABLE", "", notSent};
        } else if (timedOut) {
          verdict = {"TIMEOUT", "", "timed out while loading (" + std::to_string(request.timeoutMs) + " ms); the probe was cancelled"};
        } else if (culprit == "fatal") {
          quarantined = server.quarantined(version->workerId);
          verdict = {"LOAD_FAILED", "fatal", "the workerd process ended with a V8 fatal error attributed to this trial"};
        } else if (!culprit.empty()) {
          quarantined = server.quarantined(version->workerId);
          verdict = {"LIMIT_EXCEEDED", culprit, culprit == "memory"
              ? "memory limit exceeded while loading: the workerd process died of a fatal out-of-memory and this version was its culprit"
              : "CPU limit exceeded while loading: the workerd process was killed and this version was its culprit"};
        } else if (!failure.empty()) {
          verdict = {"LOAD_FAILED", "", exited ? "the workerd process exited during the trial (no culprit recorded)"
              : "the trial could not reach the runtime: " + failure};
        } else {
          capnp::MallocMessageBuilder message;
          auto json = message.initRoot<capnp::JsonValue>();
          capnp::JsonCodec().decodeRaw(kj::arrayPtr(report.data(), report.size()), json);
          using coworkerd::json::field;
          auto flag = [&](const char* name) { auto value = field(json, name); return value.isBoolean() && value.getBoolean(); };
          auto string = [&](const char* name) { auto value = field(json, name); return value.isString() ? std::string(value.getString().cStr()) : std::string(); };
          coldLoad = flag("coldLoad");
          if (auto value = field(json, "loadMs"); value.isNumber()) loadMs = value.getNumber();
          if (!verdict.category.empty()) {
            // The durable half could not be admitted; retain the retryable verdict.
          } else if (flag("ok")) {
            const auto kind = string("defaultKind");
            std::vector<std::string> named;
            if (auto list = field(json, "namedEntrypoints"); list.isArray())
              for (auto item : list.getArray()) if (item.isString()) named.push_back(item.getString().cStr());
            std::ostringstream out;
            out << "{\"hasDefault\":" << (flag("hasDefault") ? "true" : "false") << ",\"defaultKind\":"
                << (kind.empty() ? "null" : "\"" + jsonEscape(kind) + "\"") << ",\"namedEntrypoints\":[";
            for (size_t i = 0; i < named.size(); ++i) out << (i ? "," : "") << "\"" << jsonEscape(named[i]) << "\"";
            out << "]}";
            entrypoint = out.str();
            std::string names;
            for (const auto& name : named) names += (names.empty() ? "" : ", ") + name;
            const bool usableDefault = kind == "class" || kind == "object" ||
                (flag("nativeHttpValidated") && flag("hasDefault") && flag("entrypointUsable"));
            if (usableDefault) verdict.message = "the default export serves fetch (" + kind + ")";
            else if (flag("hasDefault")) verdict = {"ENTRYPOINT_MISSING", "", "the default export has no fetch handler"};
            else if (request.routed) verdict = {"ENTRYPOINT_MISSING", "", "there is no default export, and the Worker has routes"};
            else if (!named.empty()) verdict.message = "no default export; named entrypoints serve fetch: " + names;
            else verdict = {"ENTRYPOINT_MISSING", "", "there is no default export and no other entrypoint that serves fetch"};
            // Every Durable Object class the version declares is an exported class that extends DurableObject or has fetch.
            if (auto classes = field(json, "durableObjectClasses"); verdict.category.empty() && classes.isArray()) {
              for (auto entry : classes.getArray()) {
                auto usable = field(entry, "usable"), name = field(entry, "name"), why = field(entry, "reason");
                if (usable.isBoolean() && usable.getBoolean()) continue;
                verdict = {"ENTRYPOINT_MISSING", "", "the Durable Object class " + std::string(name.isString() ? name.getString().cStr() : "?") +
                    " " + (why.isString() ? why.getString().cStr() : "cannot be used")};
                break;
              }
            }
            // A rejected class must not warm the check for the next call.
            if (usableDefault && verdict.category.empty()) {
              server.confirmLoaded(*process, server.loadRevision(*version, source.get()), "");
            }
          } else if (flag("capacityRejected")) {
            dispatched = false;
            verdict = {"UNAVAILABLE", "", "native process admission budget is full; nothing executed"};
          } else {
            verdict = classifyTrialFailure(string("stage"), string("name"), string("message"), cpuExceeded, memoryExceeded,
                    applied.cpuMs, applied.memoryMiB, coworkerd::nodeCompatibilityEnabled(version->compatibilityDate, version->compatibilityFlags));
          }
        }
      }
    }
    verdict.message = trialClean(verdict.message, secrets, variables);
    const auto elapsedMs = monotonicTimeMs() - started;
    const bool ok = verdict.category.empty();
    auto quoted = [](const std::string& value) { return value.empty() ? std::string("null") : "\"" + jsonEscape(value) + "\""; };
    std::ostringstream out;
    out << std::setprecision(6) << "{\"nodeId\":\"" << jsonEscape(config.serverId) << "\",\"workerId\":\"" << request.workerId
        << "\",\"versionId\":\"" << request.versionId << "\",\"definitionHash\":\"" << request.definitionHash
        << "\",\"ok\":" << (ok ? "true" : "false") << ",\"category\":" << quoted(verdict.category)
        << ",\"limit\":" << quoted(verdict.limit) << ",\"message\":" << quoted(verdict.message)
        << ",\"culprit\":" << (culprit.empty() ? "null" : "\"confirmed\"") << ",\"quarantined\":" << (quarantined ? "true" : "false")
        << ",\"dispatched\":" << (dispatched ? "true" : "false") << ",\"invocationId\":" << quoted(invocationId)
        << ",\"processId\":" << quoted(processId) << ",\"processGeneration\":" << (dispatched ? std::to_string(generation) : "null")
        << ",\"coldLoad\":" << (dispatched && verdict.category != "TIMEOUT" ? (coldLoad ? "true" : "false") : "null")
        << ",\"entrypoint\":" << entrypoint << ",\"routed\":" << (request.routed ? "true" : "false")
        << ",\"timeoutMs\":" << request.timeoutMs << ",\"elapsedMs\":" << elapsedMs << ",\"waitMs\":" << waitMs
        << ",\"codeMs\":" << codeMs << ",\"probeMs\":" << probeMs << ",\"loadMs\":" << (loadMs < 0 ? std::string("null") : std::to_string(loadMs))
        << ",\"requestedRevision\":\"" << request.revision << "\",\"viewRevision\":"
        << (catalog && !source ? "null" : quoted(std::to_string(catalog ? request.revision : server.deploymentRevision())))
        << ",\"startedAtUnixMs\":" << startedAtUnixMs << ",\"observedAtUnixMs\":" << wallTimeMsForTest() << '}';
    auto answer = out.str();
    server.recordTrial(verdict.category, dispatched, coldLoad, answer);
    // The log line names the category and the message's length, never the message.
    std::cout << "[trial-load] {\"nodeId\":\"" << jsonEscape(config.serverId) << "\",\"target\":\"" << request.workerId << "@"
              << request.versionId << "\",\"definitionHash\":\"" << request.definitionHash << "\",\"ok\":" << (ok ? "true" : "false")
              << ",\"category\":" << quoted(verdict.category) << ",\"limit\":" << quoted(verdict.limit)
              << ",\"messageBytes\":" << verdict.message.size() << ",\"dispatched\":" << (dispatched ? "true" : "false")
              << ",\"invocationId\":" << quoted(invocationId) << ",\"processId\":" << quoted(processId)
              << ",\"coldLoad\":" << (coldLoad ? "true" : "false") << ",\"elapsedMs\":" << elapsedMs
              << ",\"observedAtUnixMs\":" << wallTimeMsForTest() << '}' << std::endl;
    co_return answer;
  }

  kj::Promise<void> send(kj::HttpService::Response& response, uint status, kj::StringPtr statusText, std::string text) {
    kj::HttpHeaders responseHeaders(headers);
    responseHeaders.setPtr(kj::HttpHeaderId::CONTENT_TYPE, "application/json");
    auto body = response.send(status, statusText, responseHeaders, text.size());
    co_await body->write(kj::arrayPtr(reinterpret_cast<const kj::byte*>(text.data()), text.size()));
  }
};

// Owned only by CONTROL. Native lease transitions come from the accepting
// owner's reserved reports, never from a delayed capability destruction time.
struct PreparedIngressLifetime {
  explicit PreparedIngressLifetime(ServerCore& server): server(server), timing(pathTiming("ingress")) {
    server.ingressBegin();
  }
  ~PreparedIngressLifetime() {
    releaseLegacyLease();
    end();
  }
  void releaseLegacyLease() {
    if (!lease || nativeLeaseReports) return;
    const auto at = releasedAtNanos ? releasedAtNanos->load(std::memory_order_acquire) : -1;
    lease->abandonAt(at >= 0 ? kj::origin<kj::TimePoint>() + at * kj::NANOSECONDS : server.clock().now());
  }
  void end() {
    if (ended) return;
    ended = true;
    server.endThreadedColdRoute(coldRoute);
    server.ingressEnd();
  }
  std::optional<coworkerd::catalog::RuntimeRequest> request;
  std::shared_ptr<const WorkerSource> source;
  std::string coldRoute;
  ServerCore& server;
  SharedPathTiming timing;
  std::shared_ptr<coworkerd::RequestLease> lease;
  std::unique_ptr<IngressWebSocket> socket;
  std::shared_ptr<coworkerd::IngressAttemptMailbox> attempts;
  std::shared_ptr<std::atomic<int64_t>> releasedAtNanos;
  bool nativeLeaseReports = false, ended = false;
};

// A committed peer link has a registry entry, but neither frame pump lives
// on CONTROL. The two terminal replies bound the lifetime of the entry.
class RegisteredPeerSplice final: public WebSocketRegistry::Relay {
public:
  RegisteredPeerSplice(ServerCore& server, Relay& previous, WebSocketRelay::Identity identity,
      WebSocketRegistry::Role nextRole, double started, std::shared_ptr<coworkerd::WebSocketPeerSplice> splice,
      kj::Own<coworkerd::ManagedSocketOutput> output, rpc::ManagedSocketOutput::Client home,
      coworkerd::WebSocketHandoffWatermark position, kj::Own<void> reservation)
      : server(server), identity(std::move(identity)), started(started), splice(std::move(splice)),
        output(kj::mv(output)), home(kj::mv(home)), reservation(kj::mv(reservation)),
        client(this->output->activate(this->splice)) {
    tenant = previous.tenant;
    role = nextRole;
    ended.toWorker = position.toWorker;
    ended.toClient = position.toClient;
    server.webSockets().splicePeerRelay(previous, *this);
  }
  ~RegisteredPeerSplice() noexcept(false) {
    splice->stop();
    if (auto first = splice->firstClose(); first && ended.direction.empty()) {
      ended.direction = first->source == coworkerd::WebSocketPeerSplice::End::CLIENT ? "client" : "worker";
      ended.code = first->code;
      reason = std::move(first->reason);
    }
    ended.toWorker += splice->toHomeCount();
    ended.toClient += splice->toClientCount();
    server.webSockets().closed(*this, ended);
    WebSocketRelay::logConnection(role, identity, tenant, {}, 0, &ended, reason, monotonicTimeMs() - started);
  }
  const coworkerd::DurableLog::ObjectIdentity* durableIdentity() const override { return nullptr; }
  std::string_view peerNode() const override { return identity.peerNodeId; }
  void goAway(const std::string& why) override {
    if (closing != kj::none) return;
    ended.cause = why;
    auto message = why == "drain" ? "the node is draining" : "the node no longer owns this object";
    if (!splice->firstClose()) {
      ended.direction = "node";
      ended.code = 1001;
      reason = message;
    }
    auto close = output->write(kj::WebSocket::Close{1001, kj::str(message)});
    closing = server.clock().timeoutAfter(2 * kj::SECONDS, kj::mv(close))
        .catch_([](kj::Exception&&) {}).then([link = splice] { link->stop(); }).eagerlyEvaluate(nullptr);
  }
  kj::Promise<void> run() {
    return kj::joinPromisesFailFast(kj::arr(
        client.pumpRequest().send().ignoreResult(), home.pumpRequest().send().ignoreResult()))
        .catch_([this](kj::Exception&&) {
      if (ended.cause.empty()) ended.cause = "peer-lost";
    });
  }
private:
  ServerCore& server;
  WebSocketRelay::Identity identity;
  double started;
  std::shared_ptr<coworkerd::WebSocketPeerSplice> splice;
  kj::Own<coworkerd::ManagedSocketOutput> output;
  rpc::ManagedSocketOutput::Client home;
  kj::Own<void> reservation;
  rpc::ManagedSocketOutput::Client client;
  WebSocketRegistry::Ended ended;
  std::string reason;
  kj::Maybe<kj::Promise<void>> closing;
};

// This CONTROL registration owns policy and the node-wide place. Neither
// end of the upgraded connection is present here.
class AcceptingSocketRegistration final: public WebSocketRegistry::Relay {
public:
  AcceptingSocketRegistration(ServerCore& server, std::shared_ptr<AdmissionSlot> slot,
      std::shared_ptr<PreparedIngressLifetime> life, std::shared_ptr<coworkerd::WebSocketPolicyReports> reports,
      double preparedAt = monotonicTimeMs())
      : server(server), slot(std::move(slot)), life(std::move(life)), reports(std::move(reports)),
        invocation(this->slot ? this->slot->process->invocationId : this->life->socket->treeId),
        leaseGeneration(this->slot ? this->slot->leaseGeneration : InvocationLeaseGeneration{}), preparedAt(preparedAt) {
    identity.nodeId = server.placementConfig().serverId;
    if (this->slot) {
      const auto& process = *this->slot->process;
      role = WebSocketRegistry::Role::EXECUTION;
      alsoIngress = this->life != nullptr;
      tenant = coworkerd::tenantOf(process.workerId);
      processId = process.processId;
      generation = process.generation;
      identity.workerId = process.workerId;
      identity.versionId = process.versionId;
      identity.treeId = process.treeId;
      identity.invocationId = invocation;
      identity.peerNodeId = alsoIngress ? identity.nodeId : this->slot->ingressNodeId;
      identity.forwarded = !identity.peerNodeId.empty() && identity.peerNodeId != identity.nodeId;
    } else {
      const auto& ingress = *this->life->socket;
      tenant = ingress.tenant;
      identity.workerId = ingress.workerId;
      identity.versionId = ingress.versionId;
      identity.treeId = ingress.treeId;
      identity.forwarded = true;
      identity.peerNodeId = ingress.executingNodeId;
    }
  }
  ~AcceptingSocketRegistration() {
    handoff = kj::none;
    if (!registered) return;
    if (auto terminal = reports->takeTerminal()) {
      close(*terminal);
    } else {
      const auto observedAt = life && life->releasedAtNanos ? life->releasedAtNanos->load(std::memory_order_acquire) : -1;
      close({observedAt < 0 ? server.clock().now() : kj::origin<kj::TimePoint>() + observedAt * kj::NANOSECONDS, true});
    }
  }
  coworkerd::OpenedAcceptingWebSocket open(kj::StringPtr protocol,
      rpc::IngressExecutionControl::AcceptingWebSocket::Client nextOwner, std::string_view handoffNonce,
      std::shared_ptr<coworkerd::ManagedSocketWriteSlot> peerOutput = {}) {
    KJ_REQUIRE(!registered && (life ? life->socket != nullptr : slot != nullptr) && !server.draining() &&
        !requestLeaseEnded(life ? life->lease : slot->requestLease),
        "accepting WebSocket preparation is no longer live");
    owner = kj::mv(nextOwner);
    startedAt = monotonicTimeMs();
    identity.protocol = protocol.cStr();
    identity.handshakeMs = startedAt - (life ? life->socket->receivedAtMonotonicMs : preparedAt);
    if (!slot) {
      server.webSockets().opened(*this);
      registered = true;
      life->lease->beginDrain();
      WebSocketRelay::logConnection(role, identity, tenant, processId, generation);
      return {invocation, false, false};
    }
    if (alsoIngress) identity.ingressHandshakeMs = identity.handshakeMs;
    slot->decide(true);
    slot->process->setWebSocketUpgraded(true);
    server.holdLease(invocation, leaseGeneration);
    KJ_REQUIRE(server.holdsSocketLease(invocation, leaseGeneration), "accepting WebSocket lost its invocation lease");
    slot->pendingUpgrade = nullptr;
    server.registerSocketReports(invocation, *reports, leaseGeneration);
    server.webSockets().opened(*this);
    registered = true;
    slot->report(101, "");
    slot->finish();
    if (alsoIngress) WebSocketRelay::logConnection(WebSocketRegistry::Role::INGRESS, identity, tenant, processId, generation);
    WebSocketRelay::logConnection(role, identity, tenant, processId, generation);
    phaseTiming("websocket-accepting-open", life ? life->socket->receivedAtMonotonicMs : preparedAt, slot->process);
    auto& registry = server.webSockets();
    if (!slot->root || slot->durable || (life ? !life->attempts : !peerOutput) ||
        !registry.canPrepareOrdinaryHandoff(handoffNonce, invocation, leaseGeneration)) return {invocation, false};
    auto proof = registry.proveOrdinaryHandoff(handoffNonce, invocation, leaseGeneration);
    registry.checkReplayedHandoffForTest(handoffNonce, invocation, leaseGeneration);
    if (proof.peer) {
      auto output = life ? life->attempts->socketOutput() : std::move(peerOutput);
      const bool waitForPeerPump = proof.peer->loopOffer != nullptr;
      auto transfer = waitForPeerPump
          ? moveToLoopPeer(std::move(proof.peer), std::move(output))
          : moveToPeer(std::move(proof.peer), std::move(output));
      handoff = kj::mv(transfer).eagerlyEvaluate([](kj::Exception&& e) {
        KJ_LOG(WARNING, "WebSocket peer handoff failed", e);
      });
      return {invocation, true, true, waitForPeerPump};
    }
    if (proof.ready) proof.awaitingHome = kj::Promise<std::string>(std::string(proof.ready->managedId()));
    KJ_IF_SOME(wait, proof.awaitingHome) {
      auto output = life ? life->attempts->socketOutput() : std::move(peerOutput);
      handoff = kj::mv(wait).then([this, expires = proof.expiresAt, output = std::move(output)](std::string id) {
        return moveToHome(std::move(id), expires, output);
      }).eagerlyEvaluate([](kj::Exception&&) {});
      return {invocation, true};
    }
    return {invocation, false};
  }
  void consume(coworkerd::WebSocketPolicyReports::Progress progress) {
    if (slot && !settlementObserved) {
      using End = coworkerd::WebSocketPolicyReports::WorkerEnd;
      auto result = reports->workerEnd();
      if (result == End::TIMED_OUT) {
        phaseTiming("websocket-workerd-grace-expired", startedAt, slot->process);
        settlementObserved = true;
      } else if (result == End::COMPLETED || ((committed || loopCommitted || peerCommitted.get()) && result == End::DISCONNECTED)) {
        phaseTiming(result == End::COMPLETED ? "websocket-workerd-complete" :
            "websocket-workerd-handoff-disconnected", startedAt, slot->process);
        settlementObserved = true;
      }
    }
    if (!registered) return;
    if (slot) server.receiveSocketMessage(invocation, leaseGeneration, progress.latest, true);
    if (progress.closed) {
      if (auto terminal = reports->takeTerminal()) close(*terminal);
    }
  }
  void goAway(const std::string& cause) override {
    if (!registered || closeCommand != kj::none) return;
    auto request = owner.goAwayRequest();
    request.setCause(cause.c_str());
    closeCommand = request.send().ignoreResult().eagerlyEvaluate([](kj::Exception&&) {});
  }
  const coworkerd::DurableLog::ObjectIdentity* durableIdentity() const override { return nullptr; }
  std::string_view peerNode() const override { return identity.peerNodeId; }

private:
  bool mayTransfer() const {
    return registered && closeCommand == kj::none && !server.draining() &&
        server.holdsSocketLease(invocation, leaseGeneration);
  }
  // A rejected commit can leave an idle socket at the same boundary, for
  // example when the offer timer fired. Resume both pumps before waiting.
  // Do not require another frame, or let a persistent refusal spin CONTROL.
  kj::Promise<void> retryRefusedCommit() {
    return server.clock().afterDelay(20 * kj::MILLISECONDS);
  }
  // The first deadline marks a busy handoff. Once deferred, only progress
  // or termination can wake it. Subscribe locally before resuming a pump;
  // the accepting loop checks for a changed boundary on subscription.
  kj::Promise<void> beforeDeadline(kj::Promise<void> changed, double expires, bool deferred) {
    if (deferred) return kj::mv(changed);
    const auto remaining = std::max(0.0, expires - monotonicTimeMs());
    return changed.exclusiveJoin(server.clock().afterDelay(int64_t(remaining * 1000000) * kj::NANOSECONDS));
  }
  kj::Promise<bool> waitForChange(kj::Promise<void> local,
      std::optional<coworkerd::WebSocketHandoffWatermark> position, double expires, bool deferred) {
    auto change = owner.awaitChangeRequest();
    if (position) {
      change.setHasPosition(true);
      change.setToWorker(position->toWorker);
      change.setToClient(position->toClient);
    }
    auto changed = change.send().then([](auto reply) { return reply.getActive(); });
    return changed.exclusiveJoin(beforeDeadline(kj::mv(local), expires, deferred).then([] { return true; }));
  }
  using LoopSocket = rpc::IngressExecutionControl::AcceptingWebSocket;
  using Position = std::optional<coworkerd::WebSocketHandoffWatermark>;
  static kj::Promise<Position> pauseLeg(LoopSocket::Client& socket, uint64_t token) {
    auto request = socket.prepareHandoffRequest();
    request.setOffer(token);
    return request.send().then([](auto reply) -> Position {
      if (!reply.getReady()) return {};
      return coworkerd::WebSocketHandoffWatermark{reply.getToWorker(), reply.getToClient()};
    });
  }
  static kj::Promise<void> resumeLeg(LoopSocket::Client& socket, uint64_t token) {
    auto request = socket.cancelHandoffRequest();
    request.setOffer(token);
    return request.send().ignoreResult();
  }
  static kj::Promise<bool> changedLeg(LoopSocket::Client& socket, Position position) {
    auto request = socket.awaitChangeRequest();
    if (position) {
      request.setHasPosition(true);
      request.setToWorker(position->toWorker);
      request.setToClient(position->toClient);
    }
    return request.send().then([](auto reply) { return reply.getActive(); });
  }
  static auto commitLeg(LoopSocket::Client& socket, uint64_t token, coworkerd::WebSocketHandoffWatermark position) {
    auto request = socket.commitHandoffRequest();
    request.setOffer(token);
    request.setToWorker(position.toWorker);
    request.setToClient(position.toClient);
    return request.send();
  }

  kj::Promise<void> moveToLoopPeer(std::shared_ptr<PeerSocketHandoffAttempt> attempt,
      std::shared_ptr<coworkerd::ManagedSocketWriteSlot> outputSlot) {
    auto& registry = server.webSockets();
    const char* reason = "peer-client-ended";
    KJ_DEFER(if (!loopCommitted) registry.recordHandoffDisposition(reason));
    auto current = [&] {
      auto member = server.member(attempt->node);
      return mayTransfer() && member && member->epoch == std::to_string(attempt->nodeEpoch) &&
          member->state == "active" && attempt->sessionIsCurrent();
    };
    while (!attempt->homeReady || attempt->loopBinding == kj::none) {
      if (!current() || monotonicTimeMs() >= attempt->expiresAt) {
        reason = "peer-home-unready";
        co_return;
      }
      co_await beforeDeadline(attempt->readiness.wait(), attempt->expiresAt, false);
    }
    auto& binding = KJ_ASSERT_NONNULL(attempt->loopBinding);
    bool released = false, deferred = false;
    for (uint64_t token = 1; token; ++token) {
      if (!current()) { reason = "peer-session-ended"; co_return; }
      if (!deferred && monotonicTimeMs() >= attempt->expiresAt) {
        registry.recordHandoffDisposition("peer-deferred-busy");
        deferred = true;
      }
      // If one RPC fails, an already prepared leg resumes on its own
      // two-second offer timer even if cancellation misses the reply.
      registry.recordHandoffPrepare();
      auto paused = co_await kj::joinPromisesFailFast(kj::arr(pauseLeg(owner, token), pauseLeg(binding, token)));
      const bool matched = coworkerd::matchingWebSocketHandoff(paused[0], paused[1]);
      if (released && matched && current()) {
        const auto position = *paused[0];
        auto client = co_await commitLeg(owner, token, position);
        if (client.getCommitted()) {
          auto output = kj::heap<coworkerd::ManagedSocketOutput>(std::move(outputSlot), client.getOwner());
          // Once the client has committed it cannot fall back to the old
          // Worker. A disappearing home must close that client exactly once.
          KJ_DEFER(if (output.get()) registry.keepManagedTransport(
              coworkerd::closeUnadoptedSocket(server.clock(), kj::mv(output), server.draining())));
          reason = "peer-binding-ended";
          if (!current()) co_return;
          auto home = co_await commitLeg(binding, token, position);
          if (!home.getCommitted() || !current()) co_return;
          auto direct = identity;
          direct.peerNodeId = attempt->node;
          direct.forwarded = true;
          direct.ingressHandshakeMs.reset();
          kj::Own<void> reservation;
          if (life) reservation = kj::heap<std::unique_ptr<IngressWebSocket>>(std::move(life->socket));
          auto relay = kj::heap<RegisteredPeerSplice>(server, *this, std::move(direct),
              life ? WebSocketRegistry::Role::INGRESS : WebSocketRegistry::Role::EXECUTION, startedAt,
              attempt->loopOffer->splice, kj::mv(output), home.getOwner(), position, kj::mv(reservation));
          attempt->committed = true;
          loopCommitted = true;
          auto running = relay->run();
          registry.keepManagedTransport(kj::mv(running).attach(kj::mv(relay)));
          slot->process->retireWebSocketBridge();
          phaseTiming("websocket-accepting-handoff", startedAt, slot->process);
          registry.recordHandoffDisposition(life ? "home-peer-committed" : "two-peers-committed");
          registry.recordHandoffDisposition("loop-peer-spliced");
          co_return;
        }
      }
      co_await kj::joinPromisesFailFast(kj::arr(resumeLeg(owner, token), resumeLeg(binding, token)));
      if (!current()) co_return;
      if (matched) {
        if (released) {
          co_await retryRefusedCommit();
          continue;
        }
        auto request = attempt->home.releaseHttpRequest();
        auto response = co_await server.clock().timeoutAfter(SOCKET_HANDOFF_OFFER_LIFETIME, request.send());
        if (!response.getAccepted()) co_return;
        released = true;
        continue;
      }
      // Subscribe with the positions observed before resuming. A write
      // completed in between satisfies the wait immediately.
      auto change = changedLeg(owner, paused[0]).exclusiveJoin(changedLeg(binding, paused[1]));
      if (!deferred) {
        auto deadline = beforeDeadline(kj::NEVER_DONE, attempt->expiresAt, false).then([] { return true; });
        change = change.exclusiveJoin(kj::mv(deadline));
      }
      if (!(co_await kj::mv(change))) co_return;
    }
  }

  kj::Promise<void> moveToPeer(std::shared_ptr<PeerSocketHandoffAttempt> attempt,
      std::shared_ptr<coworkerd::ManagedSocketWriteSlot> outputSlot) {
    auto& registry = server.webSockets();
    const char* reason = "peer-client-ended";
    KJ_DEFER(if (!peerCommitted.get()) registry.recordHandoffDisposition(reason));
    auto current = [&] {
      auto member = server.member(attempt->node);
      return mayTransfer() && member && member->epoch == std::to_string(attempt->nodeEpoch) &&
          member->state == "active" && attempt->sessionIsCurrent();
    };
    bool released = false, deferred = false;
    for (uint64_t token = 1; token != 0; ++token) {
      if (!current()) { reason = "peer-session-ended"; co_return; }
      if (!attempt->homeReady || !attempt->binding) {
        if (monotonicTimeMs() >= attempt->expiresAt) { reason = "peer-home-unready"; co_return; }
        co_await beforeDeadline(attempt->readiness.wait(), attempt->expiresAt, deferred);
        continue;
      }
      if (!attempt->binding->handoffLegsOpen()) { reason = "peer-binding-ended"; co_return; }
      if (!deferred && monotonicTimeMs() >= attempt->expiresAt) {
        registry.recordHandoffDisposition("peer-deferred-busy");
        deferred = true;
      }
      registry.recordHandoffPrepare();
      auto prepare = owner.prepareHandoffRequest();
      prepare.setOffer(token);
      auto paused = co_await prepare.send();
      if (!paused.getReady()) {
        if (!current() || !attempt->binding || !attempt->binding->handoffLegsOpen()) co_return;
        if (!(co_await waitForChange(attempt->binding->onHandoffProgress(), {},
            attempt->expiresAt, deferred))) co_return;
        continue;
      }
      const coworkerd::WebSocketHandoffWatermark position{paused.getToWorker(), paused.getToClient()};
      auto matches = [&] { return current() && attempt->binding && attempt->binding->peerBoundary(position); };
      const bool triedCommit = released && matches();
      if (triedCommit) {
        auto resume = attempt->binding->pausePeerBinding();
        KJ_DEFER(if (resume->isWaiting()) resume->fulfill());
        auto commit = owner.commitHandoffRequest();
        commit.setOffer(token);
        commit.setToWorker(position.toWorker);
        commit.setToClient(position.toClient);
        auto reply = co_await commit.send();
        if (reply.getCommitted()) {
          if (!matches()) {
            reason = "peer-binding-ended";
            auto closing = kj::heap<coworkerd::ManagedSocketOutput>(std::move(outputSlot), reply.getOwner());
            registry.keepManagedTransport(coworkerd::closeUnadoptedSocket(server.clock(),
                kj::mv(closing), server.draining()));
            co_return;
          }
          auto binding = attempt->binding->releaseOriginalLegs();
          binding.pendingClientRead.reset();
          auto direct = identity;
          direct.peerNodeId = attempt->node;
          direct.forwarded = true;
          direct.ingressHandshakeMs.reset();
          auto relay = kj::heap<WebSocketRelay>(registry, server.clock(),
              life ? WebSocketRegistry::Role::INGRESS : WebSocketRegistry::Role::EXECUTION,
              std::move(direct), kj::heap<coworkerd::DetachableWebSocket>(kj::Own<kj::WebSocket>()),
              kj::mv(binding.worker), WebSocketRelay::Hooks{.propagateAbruptClose = true});
          auto input = outputSlot->preparePeerInput();
          auto output = kj::heap<coworkerd::ManagedSocketOutput>(std::move(outputSlot), reply.getOwner());
          kj::Own<void> reservation;
          if (life) reservation = kj::heap<std::unique_ptr<IngressWebSocket>>(std::move(life->socket));
          relay->adoptPeerIngress(*this, position, std::move(binding.pendingWorkerRead), std::move(input),
              kj::mv(output), kj::mv(reservation));
          attempt->committed = true;
          auto running = relay->run();
          registry.keepManagedTransport(kj::mv(running).attach(kj::mv(relay), kj::mv(attempt->session)));
          auto release = kj::newPromiseAndFulfiller<void>();
          peerCommitted = kj::mv(release.fulfiller);
          auto retired = server.clock().timeoutAfter(2 * kj::SECONDS, kj::mv(release.promise))
              .catch_([](kj::Exception&&) {})
              .then([&clock = server.clock(), old = kj::mv(binding.client)]() mutable {
            return retireWebSocketLeg(clock, kj::mv(old));
          }).then([attempt] {
            if (attempt->retired.fulfiller->isWaiting()) attempt->retired.fulfiller->fulfill();
          });
          registry.keepManagedTransport(kj::mv(retired));
          slot->process->retireWebSocketBridge();
          phaseTiming("websocket-accepting-handoff", startedAt, slot->process);
          registry.recordHandoffDisposition(life ? "home-peer-committed" : "two-peers-committed");
          co_return;
        }
      }
      // The home release is a separate bounded round trip. Leave the old
      // bridge flowing during it and compare both positions again afterwards.
      const bool releaseHome = !released && matches();
      auto changed = attempt->binding && !triedCommit
          ? attempt->binding->onHandoffProgress() : kj::Promise<void>(kj::NEVER_DONE);
      auto cancel = owner.cancelHandoffRequest();
      cancel.setOffer(token);
      co_await cancel.send();
      if (!current() || !attempt->binding || !attempt->binding->handoffLegsOpen()) co_return;
      if (triedCommit) {
        co_await retryRefusedCommit();
        continue;
      }
      if (!releaseHome) {
        if (!(co_await waitForChange(kj::mv(changed), position, attempt->expiresAt, deferred))) co_return;
        continue;
      }
      {
        auto request = attempt->home.releaseHttpRequest();
        reason = "peer-release-unavailable";
        auto response = co_await server.clock().timeoutAfter(SOCKET_HANDOFF_OFFER_LIFETIME, request.send());
        if (!response.getAccepted()) { reason = "peer-home-refused"; co_return; }
        reason = "peer-client-ended";
        released = true;
      }
    }
  }

  kj::Promise<void> moveToHome(std::string id, double expires,
      std::shared_ptr<coworkerd::ManagedSocketWriteSlot> outputSlot) {
    if (id.empty()) co_return;
    auto& registry = server.webSockets();
    bool deferred = false;
    KJ_DEFER(if (!committed) registry.recordHandoffDisposition(
        deferred ? "local-deferred-client-ended" : "local-attempt-cancelled"));
    for (uint64_t token = 1; token != 0; ++token) {
      if (!mayTransfer()) co_return;
      auto* found = registry.managedSocket(id);
      if (!found || found->tenant != tenant) co_return;
      auto& home = kj::downcast<WebSocketRelay>(*found);
      if (!home.canAcceptLocalHandoff(true)) co_return;
      if (monotonicTimeMs() >= expires && !deferred) {
        registry.recordHandoffDisposition("local-deferred-busy");
        deferred = true;
      }
      if (home.parked()) {
        co_await beforeDeadline(home.onHandoffProgress(), expires, deferred);
        continue;
      }
      registry.recordHandoffPrepare();
      auto prepare = owner.prepareHandoffRequest();
      prepare.setOffer(token);
      auto paused = co_await prepare.send();
      // The managed relay can disappear while prepare is in flight.
      auto* current = registry.managedSocket(id);
      if (!mayTransfer() || !current || current->tenant != tenant ||
          !kj::downcast<WebSocketRelay>(*current).canAcceptLocalHandoff(true)) {
        if (paused.getReady()) {
          auto cancel = owner.cancelHandoffRequest();
          cancel.setOffer(token);
          co_await cancel.send();
        }
        co_return;
      }
      auto& target = kj::downcast<WebSocketRelay>(*current);
      if (!paused.getReady()) {
        if (!(co_await waitForChange(target.onHandoffProgress(), {}, expires, deferred))) co_return;
        continue;
      }
      const coworkerd::WebSocketHandoffWatermark position{paused.getToWorker(), paused.getToClient()};
      kj::Maybe<kj::Promise<void>> changed;
      if (auto input = target.pauseForIngress(position)) {
        KJ_DEFER(input->switching.reset());
        auto commit = owner.commitHandoffRequest();
        commit.setOffer(token);
        commit.setToWorker(paused.getToWorker());
        commit.setToClient(paused.getToClient());
        auto reply = co_await commit.send();
        if (reply.getCommitted()) {
          auto output = kj::heap<coworkerd::ManagedSocketOutput>(std::move(outputSlot), reply.getOwner());
          if (!mayTransfer() || !input->relay || registry.managedSocket(id) != input->relay ||
              !input->relay->canAcceptLocalHandoff(true)) {
            // Commit is irreversible. The old transport no longer handles
            // goAway(). Keep the replacement alive for the close write.
            registry.keepManagedTransport(coworkerd::closeUnadoptedSocket(server.clock(),
                kj::mv(output), server.draining()));
            co_return;
          }
          kj::Own<void> reservation;
          if (life) reservation = kj::heap<std::unique_ptr<IngressWebSocket>>(std::move(life->socket));
          input->relay->commitIngress(*this, identity.handshakeMs, kj::mv(output), kj::mv(reservation));
          committed = input;
          phaseTiming("websocket-accepting-handoff", startedAt, slot->process);
          slot->process->retireWebSocketBridge();
          registry.recordHandoffDisposition(life ? "local-committed" : "forwarded-committed");
          registry.recordHandoffDisposition(life ? "local-committed-after-101" : "forwarded-committed-after-101");
          co_return;
        }
      } else {
        changed = target.onHandoffProgress();
      }
      auto cancel = owner.cancelHandoffRequest();
      cancel.setOffer(token);
      co_await cancel.send();
      KJ_IF_SOME(progress, changed) {
        if (!(co_await waitForChange(kj::mv(progress), position, expires, deferred))) co_return;
      } else {
        co_await retryRefusedCommit();
      }
    }
  }
  void close(const coworkerd::WebSocketPolicyReports::Terminal& terminal) {
    registered = false;
    WebSocketRegistry::Ended ended{terminal.code, terminal.direction.data(), terminal.cause.data(),
        terminal.toWorker, terminal.toClient};
    if (ended.direction.empty()) ended.direction = "node";
    if (ended.cause.empty() && terminal.abandoned) ended.cause = slot ? "ingress-lost" : "client-lost";
    const auto duration = monotonicTimeMs() - startedAt;
    if (!slot) {
      server.webSockets().closed(*this, ended);
      WebSocketRelay::logConnection(role, identity, tenant, processId, generation, &ended, terminal.reason.data(), duration);
      life->socket.reset();
      pathMark(life->timing, "response-end");
      if (life->timing) life->timing->emit();
      return;
    }
    if (!settlementObserved && ended.cause == "grace") {
      phaseTiming("websocket-workerd-grace-expired", startedAt, slot->process);
      settlementObserved = true;
    }
    // Destruction can take the terminal before consume() runs.
    server.applyPublishedSocketEnd(invocation);
    server.unregisterSocketReports(invocation);
    if (loopCommitted || peerCommitted.get()) {
      if (peerCommitted.get() && peerCommitted->isWaiting()) peerCommitted->fulfill();
      server.releaseLease(invocation, leaseGeneration, terminal.observedAt, terminal.abandoned);
      return;
    }
    if (committed) {
      server.webSockets().closed(*this, ended, {}, true);
      auto& release = committed->local->bindingCanRetire;
      if (release->isWaiting()) release->fulfill();
      server.releaseLease(invocation, leaseGeneration, terminal.observedAt, terminal.abandoned);
      return;
    }
    auto ingress = ended;
    if (ended.cause == "ingress-lost") ingress.cause = "client-lost";
    else if (ended.cause == "rotation" || ended.cause == "limit" || ended.cause == "worker-lost") {
      if (ingress.direction == "node") ingress.direction = "worker";
      ingress.cause.clear();
    }
    server.webSockets().closed(*this, ended, ingress);
    WebSocketRelay::logConnection(role, identity, tenant, processId, generation, &ended, terminal.reason.data(), duration);
    if (alsoIngress) {
      WebSocketRelay::logConnection(WebSocketRegistry::Role::INGRESS, identity, tenant, processId, generation,
          &ingress, terminal.reason.data(), duration);
    }
    server.releaseLease(invocation, leaseGeneration, terminal.observedAt, terminal.abandoned);
    if (life) life->socket.reset();
  }
  ServerCore& server;
  std::shared_ptr<AdmissionSlot> slot;
  std::shared_ptr<PreparedIngressLifetime> life;
  std::shared_ptr<coworkerd::WebSocketPolicyReports> reports;
  std::string invocation;
  InvocationLeaseGeneration leaseGeneration;
  WebSocketRelay::Identity identity;
  const double preparedAt;
  double startedAt = 0;
  rpc::IngressExecutionControl::AcceptingWebSocket::Client owner = nullptr;
  kj::Maybe<kj::Promise<void>> closeCommand;
  bool registered = false, settlementObserved = false;
  bool loopCommitted = false;
  kj::Own<kj::PromiseFulfiller<void>> peerCommitted;
  std::shared_ptr<WebSocketRelay::ManagedInput> committed;
  kj::Maybe<kj::Promise<void>> handoff;
};

class PreparedIngressResponseService final: public kj::HttpService {
public:
  PreparedIngressResponseService(kj::Own<kj::HttpService> inner,
      std::shared_ptr<PreparedIngressLifetime> life, bool catalogReply = false)
      : inner(kj::mv(inner)), life(std::move(life)), catalogReply(catalogReply) {}
  kj::Promise<void> request(kj::HttpMethod method, kj::StringPtr url, const kj::HttpHeaders& headers,
      kj::AsyncInputStream& body, Response& response) override {
    KJ_DEFER(life->end());
    auto send = inner->request(method, url, headers, body, response);
    // A catalog reply may be a large asset. Drain rejections themselves
    // must still be writable after the cutoff.
    if (catalogReply) send = send.exclusiveJoin(life->server.ingressCutoff());
    try {
      co_await kj::mv(send);
    } catch (const kj::Exception& error) {
      if (ServerCore::drainCut(error)) life->server.countCutIngress();
      throw;
    }
  }
private:
  kj::Own<kj::HttpService> inner;
  std::shared_ptr<PreparedIngressLifetime> life;
  bool catalogReply;
};

class LocalIngressExecutionPolicy final: public coworkerd::IngressExecutionPolicy {
public:
  LocalIngressExecutionPolicy(ServerCore& server, const kj::HttpHeaderTable& headers,
      std::shared_ptr<AdmissionSlot> slot, std::shared_ptr<PreparedIngressLifetime> life, std::string target,
      std::shared_ptr<coworkerd::WebSocketPolicyReports> socketReports = {},
      std::shared_ptr<coworkerd::ManagedSocketWriteSlot> peerOutput = {})
      : server(server), headers(headers), slot(std::move(slot)), life(std::move(life)), target(std::move(target)),
        socketReports(std::move(socketReports)), peerOutput(std::move(peerOutput)) {}
  kj::Promise<void> watchExit() override {
    auto exit = slot->process->onExit().exclusiveJoin(server.ingressCutoff());
    const auto& lease = life ? life->lease : slot->requestLease;
    if (lease) exit = kj::mv(exit).exclusiveJoin(lease->whenClosed().then([this]() -> kj::Promise<void> {
      if (socket) return kj::NEVER_DONE;
      return KJ_EXCEPTION(DISCONNECTED, "caller lease ended during execution");
    }));
    return exit;
  }
  coworkerd::OpenedAcceptingWebSocket openWebSocket(kj::StringPtr protocol,
      rpc::IngressExecutionControl::AcceptingWebSocket::Client owner, std::string_view handoffNonce) override {
    KJ_REQUIRE(socketReports != nullptr && (!life || life->socket != nullptr) && socket == nullptr,
        "ingress has no reserved WebSocket preparation");
    server.drainExecutionReports();
    auto registration = std::make_unique<AcceptingSocketRegistration>(server, slot, life, socketReports, preparedAt);
    auto opened = registration->open(protocol, kj::mv(owner), handoffNonce, std::move(peerOutput));
    socket = std::move(registration);
    return opened;
  }
  void declineWebSocket() override {
    slot->pendingUpgrade = nullptr;
    // Only the public ingress owns a place. Peer execution has no place.
    if (life) life->socket.reset();
  }
  void webSocketProgress(coworkerd::WebSocketPolicyReports::Progress progress) override {
    KJ_REQUIRE(socket != nullptr);
    socket->consume(progress);
  }
  std::string webSocketLimit() override {
    KJ_REQUIRE(socket != nullptr);
    slot->process->snapshotAfterFailure();
    return limitCode();
  }
  kj::Promise<coworkerd::IngressFailureResolution> failure(coworkerd::IngressExecutionFailure value) override {
    server.drainExecutionReports();
    auto error = coworkerd::tagRpcError(
        kj::Exception(value.type, __FILE__, __LINE__, kj::str(value.detail.c_str())), value.code.c_str());
    if (ServerCore::drainCut(error)) {
      server.countCutIngress();
      if (value.responseStatus != 0) co_return coworkerd::IngressFailureResolution{};
      co_return refusal(503, "RESULT_UNCERTAIN", "request cut at the Server's drain deadline");
    }
    // Match the existing admission wrapper's crash observation/quarantine
    // ordering before exposing its HTTP failure to the caller.
    try { co_await slot->process->rejectAfterCrash(error.clone()); }
    catch (const kj::Exception&) {}
    server.drainExecutionReports();
    if (value.opening) {
      auto result = server.ordinaryOpenFailure(*slot, error);
      server.observeLocalRefusal(result, "localIngress");
      co_return coworkerd::IngressFailureResolution{kj::heap<LeaseRejectionHttpService>(
          headers, result.status, statusText(result.status), refusalBody(result, slot->deadline))};
    }
    auto code = limitCode();
    if (value.responseStatus != 0) {
      slot->report(value.responseStatus, code);
      co_return coworkerd::IngressFailureResolution{};
    }
    auto result = executionFailureResponse(std::move(code), rpcFailureCode(error), value.detail,
        slot->threadedSql, slot->outboundPolicy);
    slot->report(result.status, result.code);
    co_return refusal(result.status, result.code, result.reason);
  }
  void responseDone(int64_t, uint64_t) override {
    // Native reports retain the exact response-end/release timestamps and
    // preserve their order even if CONTROL was delayed. Do not start a second
    // lease deadline from receipt time (or replace a prior cancellation).
    server.drainExecutionReports();
    if (life) {
      life->end();
      pathMark(life->timing, "response-end");
      if (life->timing) life->timing->emit();
    }
  }
  void lateFailure(coworkerd::IngressExecutionFailure value, uint64_t completedAt) override {
    server.drainExecutionReports();
    if (value.responseStatus != 0) slot->report(value.responseStatus, limitCode());
    auto error = coworkerd::tagRpcError(
        kj::Exception(value.type, __FILE__, __LINE__, kj::str(value.detail.c_str())), value.code.c_str());
    server.lateBackendFailure(target, error, completedAt);
  }
private:
  std::string limitCode() const {
    if (slot->process->processMemoryPressure()) return "PROCESS_MEMORY_PRESSURE";
    if (slot->process->memoryLimitExceeded()) return "MEMORY_LIMIT_EXCEEDED";
    if (slot->process->cpuLimitExceeded()) return "CPU_LIMIT_EXCEEDED";
    return {};
  }
  coworkerd::IngressFailureResolution refusal(uint status, const std::string& code, const std::string& reason) {
    return {kj::heap<LeaseRejectionHttpService>(headers, status, statusText(status), rejectionJson(code, reason, 0))};
  }
  ServerCore& server;
  const kj::HttpHeaderTable& headers;
  std::shared_ptr<AdmissionSlot> slot;
  std::shared_ptr<PreparedIngressLifetime> life;
  std::string target;
  std::shared_ptr<coworkerd::WebSocketPolicyReports> socketReports;
  std::shared_ptr<coworkerd::ManagedSocketWriteSlot> peerOutput;
  const double preparedAt = monotonicTimeMs();
  std::unique_ptr<AcceptingSocketRegistration> socket;
};

// One shared owner for both halves of ServerCore::proxyIngress(true/false) so
// dropping RemoteIngressExecutionPolicy before openPeer() returns can never
// leave proxyingIngress elevated.
struct ProxyIngressState {
  explicit ProxyIngressState(ServerCore& server): server(server) {}
  void activate() {
    if (destroyed || active) return;
    active = true;
    server.proxyIngress(true);
  }
  void deactivate() {
    destroyed = true;
    if (!active) return;
    active = false;
    server.proxyIngress(false);
  }
  ServerCore& server;
  bool active = false;
  bool destroyed = false;
};

class RemoteIngressExecutionPolicy final: public coworkerd::IngressExecutionPolicy {
public:
  RemoteIngressExecutionPolicy(ServerCore& server, const kj::HttpHeaderTable& headers,
      std::shared_ptr<PreparedIngressLifetime> life, std::string targetServerId,
      std::string targetKey, double deadline, std::shared_ptr<ProxyIngressState> proxyState,
      std::shared_ptr<coworkerd::WebSocketPolicyReports> socketReports)
      : server(server), headers(headers), life(std::move(life)),
        targetServerId(std::move(targetServerId)), targetKey(std::move(targetKey)),
        deadline(deadline), proxyState(std::move(proxyState)), socketReports(std::move(socketReports)) {}
  ~RemoteIngressExecutionPolicy() noexcept(false) override {
    if (proxyState) proxyState->deactivate();
  }
  kj::Promise<void> watchExit() override {
    auto exit = server.ingressCutoff();
    if (life->lease) exit = kj::mv(exit).exclusiveJoin(life->lease->whenClosed().then([this]() -> kj::Promise<void> {
      if (socket) return kj::NEVER_DONE;
      return KJ_EXCEPTION(DISCONNECTED, "caller lease ended during execution");
    }));
    return exit;
  }
  coworkerd::OpenedAcceptingWebSocket openWebSocket(kj::StringPtr protocol,
      rpc::IngressExecutionControl::AcceptingWebSocket::Client owner, std::string_view handoffNonce) override {
    KJ_REQUIRE(socketReports != nullptr && life->socket != nullptr && life->socket->forwarded && socket == nullptr,
        "peer ingress has no reserved WebSocket preparation");
    auto registration = std::make_unique<AcceptingSocketRegistration>(server, nullptr, life, socketReports);
    auto opened = registration->open(protocol, kj::mv(owner), handoffNonce);
    socket = std::move(registration);
    return opened;
  }
  void declineWebSocket() override { life->socket.reset(); }
  void webSocketProgress(coworkerd::WebSocketPolicyReports::Progress progress) override {
    KJ_REQUIRE(socket != nullptr);
    socket->consume(progress);
  }
  kj::Promise<coworkerd::IngressFailureResolution> failure(coworkerd::IngressExecutionFailure value) override {
    auto error = coworkerd::tagRpcError(
        kj::Exception(value.type, __FILE__, __LINE__, kj::str(value.detail.c_str())), value.code.c_str());
    if (ServerCore::drainCut(error)) {
      server.countCutIngress();
      if (value.responseStatus != 0) co_return coworkerd::IngressFailureResolution{};
      co_return refusal(503, "RESULT_UNCERTAIN", "request cut at the Server's drain deadline", 0);
    }
    if (value.responseStatus != 0) co_return coworkerd::IngressFailureResolution{};
    auto reason = "peer request result uncertain node=" + targetServerId + " detail=" + value.detail;
    std::cerr << "[server] RESULT_UNCERTAIN: " << cleanReason(reason) << std::endl;
    co_return refusal(503, "RESULT_UNCERTAIN", reason, deadline);
  }
  void responseDone(int64_t, uint64_t) override {
    life->socket.reset();
    life->end();
    pathMark(life->timing, "response-end");
    if (life->timing) life->timing->emit();
  }
  void lateFailure(coworkerd::IngressExecutionFailure value, uint64_t completedAt) override {
    auto error = coworkerd::tagRpcError(
        kj::Exception(value.type, __FILE__, __LINE__, kj::str(value.detail.c_str())), value.code.c_str());
    server.lateBackendFailure(targetKey, error, completedAt);
  }
private:
  coworkerd::IngressFailureResolution refusal(uint status, const std::string& code,
      const std::string& reason, double expires) {
    return {kj::heap<LeaseRejectionHttpService>(
        headers, status, statusText(status), rejectionJson(code, reason, expires))};
  }
  ServerCore& server;
  const kj::HttpHeaderTable& headers;
  std::shared_ptr<PreparedIngressLifetime> life;
  std::string targetServerId;
  std::string targetKey;
  double deadline;
  std::shared_ptr<ProxyIngressState> proxyState;
  std::shared_ptr<coworkerd::WebSocketPolicyReports> socketReports;
  std::unique_ptr<AcceptingSocketRegistration> socket;
};

class GatewayService final: public coworkerd::SelectedIngressOwner {
public:
  GatewayService(
      ServerCore& server,
      PeerForwarder& peerForwarder,
      HttpForwarder& forwarder,
      TrialService& trials,
      WorkerLogsEndpoint& logs,
      const kj::HttpHeaderTable& headerTable, coworkerd::catalog::GatewayIngress* tenantIngress)
      : server(server), peerForwarder(peerForwarder), forwarder(forwarder), trials(trials), logs(logs),
        headerTable(headerTable), assets(server.assetLayer(headerTable)), tenantIngress(tenantIngress) {
    if (tenantIngress) server.useCatalogSources(*tenantIngress);
  }

  kj::Promise<void> request(
      kj::HttpMethod method,
      kj::StringPtr url,
      const kj::HttpHeaders& headers,
      kj::AsyncInputStream& requestBody,
      Response& response) override {
    return requestSelected({}, method, url, headers, requestBody, response);
  }

  bool usesNativeIngressPreparation() const override { return true; }
  bool selectsIngressOnControl() const override { return tenantIngress != nullptr; }

  kj::Promise<std::optional<coworkerd::PreparedIngressResult>> prepareSelected(
      std::shared_ptr<const coworkerd::SelectedIngressRequest> selected) override {
    return prepareIngress(std::move(selected), nullptr);
  }
  kj::Promise<std::optional<coworkerd::PreparedIngressResult>> prepareSelectedWithTransport(
      std::shared_ptr<const coworkerd::SelectedIngressRequest> selected,
      coworkerd::IngressAttemptOpener& opener) override {
    return prepareIngress(std::move(selected), &opener);
  }
  kj::Promise<std::optional<coworkerd::PreparedIngressResult>> prepareIngress(
      std::shared_ptr<const coworkerd::SelectedIngressRequest> selected,
      coworkerd::IngressAttemptOpener* opener) {
    KJ_REQUIRE(selected != nullptr && selected->http.has_value());
    kj::HttpHeaders headers(headerTable);
    for (const auto& [name, value]: selected->http->headers) headers.addPtrPtr(name.c_str(), value.c_str());
    // Decide compatibility before any admission side effects. The catalog
    // only knows whether it needs a placement callback after selection.
    const bool needsSocketHandoff = headers.isWebSocket() && !selected->socketReports;
    if (tenantIngress) {
      if (needsSocketHandoff || selected->path.starts_with("/__coworkerd/") ||
          (!opener && server.placementConfig().ingressPlacement))
        co_return tenantIngress->prepare(*this, std::move(selected));
      tenantIngress->checkRequest(*this, selected);
    } else {
      const auto& selection = selected->selection;
      if (selection.kind != coworkerd::DeploymentState::Selection::Kind::SELECTED ||
          (selection.version->assets && !selected->assetRouteDeadline) || selected->path.starts_with("/__coworkerd/") ||
          (!opener && server.placementConfig().ingressPlacement &&
              !server.placementConfig().hasPlacement(selection.version->workerId)) ||
          needsSocketHandoff)
        co_return std::nullopt;
    }
    auto life = std::make_shared<PreparedIngressLifetime>(server);
    selected->http->wait.finish();
    life->releasedAtNanos = selected->releasedAtNanos;
    try {
      co_return co_await prepareLocalIngress(std::move(selected), life, opener, headers).exclusiveJoin(
          server.ingressCutoff().then([]() -> std::optional<coworkerd::PreparedIngressResult> {
        KJ_FAIL_REQUIRE("drain cutoff resolved without rejection");
      }));
    } catch (const kj::Exception& error) {
      if (ServerCore::drainCut(error)) {
        server.countCutIngress();
        co_return preparedResponse(503, rejectionJson("RESULT_UNCERTAIN", "request cut at the Server's drain deadline", 0), life);
      }
      std::cerr << "[server] ingress preparation failed: " << cleanReason(error.getDescription().cStr()) << std::endl;
      co_return preparedResponse(500, rejectionJson("RESULT_UNCERTAIN", "Coworkerd execution failed", 0), life);
    }
  }

  void observeForwardingRefusals(uint64_t count) override {
    InvocationRejection refusal{503, "OVERLOADED", ""};
    server.observeLocalRefusal(refusal, "localIngress", count);
  }

  void observePeerForwardingRefusals(uint64_t ingressCount, uint64_t bindingCount) override {
    if (ingressCount != 0) {
      server.observeRefusal(server.nodeResourceRefusal("node peer invocation memory", true),
          "peerIngress", ingressCount);
    }
    if (bindingCount != 0) {
      server.observeRefusal(server.nodeResourceRefusal("node peer invocation memory", false),
          "peerBinding", bindingCount);
    }
  }

  kj::Promise<void> requestSelected(std::shared_ptr<const coworkerd::SelectedIngressRequest> selected,
      kj::HttpMethod method, kj::StringPtr url, const kj::HttpHeaders& headers,
      kj::AsyncInputStream& requestBody, Response& response) override {
    auto tracked = kj::heap<TrackingHttpResponse>(response);
    auto request = kj::evalNow([&]() {
      return routeRequest(method, url, headers, requestBody, *tracked, std::move(selected));
    });
    // A request (not a management endpoint) still in flight at the drain deadline is cut.
    if (!std::string_view(url.cStr()).starts_with("/__coworkerd/")) request = request.exclusiveJoin(server.ingressCutoff());
    return request.catch_([this, ptr = tracked.get()](kj::Exception&& error) -> kj::Promise<void> {
      return requestFailure(*ptr, kj::mv(error));
    }).attach(std::move(tracked));
  }

private:
  kj::Promise<void> requestFailure(TrackingHttpResponse& response, kj::Exception error) {
    if (ServerCore::drainCut(error)) {
      server.countCutIngress();
      std::cerr << "[server] RESULT_UNCERTAIN: ingress request cut at the drain deadline" << std::endl;
      if (response.hasStarted()) return std::move(error);
      return sendText(response, 503, "Service Unavailable",
          rejectionJson("RESULT_UNCERTAIN", "request cut at the Server's drain deadline", 0), "application/json");
    }
    std::cerr << "[server] request failed: " << cleanReason(error.getDescription().cStr()) << std::endl;
    if (response.hasStarted()) return std::move(error);
    return response.sendError(500, "Coworkerd execution failed", headerTable);
  }

  struct LocalRootFailure { uint status; std::string body; };
  struct LocalRootExecution {
    ServerCore::RootPreparation preparation;
    std::shared_ptr<AdmissionSlot> slot;
    std::string targetKey;
  };
  using LocalRootPreparation = kj::OneOf<LocalRootFailure, LocalRootExecution>;

  LocalRootFailure localFailure(const InvocationRejection& failure, double deadline) {
    return {failure.status, refusalBody(failure, deadline)};
  }

  // Control-only local preparation, after live route/tenant, resource, asset,
  // upgrade and placement checks in routeRequest. No client body or response
  // enters this coroutine and it does not open the native execution transport.
  // Re-admission after each asynchronous preparation retains the same slot.
  kj::Promise<LocalRootPreparation> prepareLocalRoot(coworkerd::DeploymentState::Selection selected,
      double deadline, std::shared_ptr<coworkerd::RequestLease> requestLease, SharedPathTiming timing, bool mailbox = false,
      std::shared_ptr<const WorkerSource> source = {}) {
    auto admitted = co_await server.admit(selected.version->workerId, true, deadline);
    pathMark(timing, "admission-end");
    if (admitted.refused) co_return localFailure(*admitted.refused, deadline);
    auto slot = std::move(admitted.slot);
    slot->timing = timing;
    pathMark(timing, "code-start");
    auto unavailable = co_await server.prepareWorkerCode(*selected.version, deadline, *slot, source);
    pathMark(timing, "code-end");
    if (!unavailable.empty()) {
      server.rejectVersionUnavailable(unavailable);
      server.observeLocalRefusal(server.refusal("VERSION_UNAVAILABLE", unavailable, 409, true), "localIngress");
      co_return LocalRootFailure{409, rejectionJson("VERSION_UNAVAILABLE", unavailable, deadline)};
    }
    if (remainingLeaseMs(deadline) == 0) {
      auto failure = server.refusal("LEASE_EXPIRED", "lease expired before root execution", 410, true);
      server.observeLocalRefusal(failure, "localIngress");
      co_return localFailure(failure, deadline);
    }
    if (auto missing = server.secretRefusal(*selected.version, true, false, source.get())) {
      server.observeLocalRefusal(*missing, "localIngress");
      co_return LocalRootFailure{missing->status, rejectionJson(missing->code, missing->reason, deadline)};
    }
    auto current = co_await server.admit(selected.version->workerId, true,
        deadline, true, false, nullptr, slot);
    if (current.refused) co_return localFailure(*current.refused, deadline);
    auto check = co_await server.loadCheck(selected.version, "", deadline, true, {}, source);
    if (check.refusal) {
      server.observeLocalRefusal(*check.refusal, "localIngress");
      if (check.refusal->code == "LOAD_FAILED")
        server.loadFailed(*selected.version, *check.refusal, server.placementConfig().serverId, "ingress", false);
      co_return localFailure(*check.refusal, deadline);
    }
    current = co_await server.admit(selected.version->workerId, true,
        deadline, true, false, nullptr, slot);
    if (current.refused) co_return localFailure(*current.refused, deadline);
    try {
      auto targetKey = selected.version->key();
      auto execution = server.prepareRequest(std::move(selected.version), "ingress", std::move(selected.pins),
          deadline, slot, check, std::move(requestLease), mailbox);
      co_return LocalRootExecution{kj::mv(execution), std::move(slot), std::move(targetKey)};
    } catch (const ProcessUnavailable& error) {
      auto failure = server.processRefusal(error, true);
      server.observeLocalRefusal(failure, "localIngress");
      co_return localFailure(failure, deadline);
    }
  }

  coworkerd::PreparedIngressResult preparedResponse(uint status, std::string body,
      std::shared_ptr<PreparedIngressLifetime> life) {
    return coworkerd::PreparedIngressHttp{kj::heap<PreparedIngressResponseService>(
        kj::heap<LeaseRejectionHttpService>(headerTable, status, statusText(status), std::move(body)), std::move(life))};
  }

  class PreparedLocalHttp final: public kj::HttpService {
  public:
    PreparedLocalHttp(GatewayService& owner, LocalRootExecution local,
        std::shared_ptr<PreparedIngressLifetime> life, std::string host)
        : owner(owner), local(kj::mv(local)), life(std::move(life)), host(std::move(host)) {}
    ~PreparedLocalHttp() noexcept(false) {
      life->releaseLegacyLease();
    }
    kj::Promise<void> request(kj::HttpMethod method, kj::StringPtr url, const kj::HttpHeaders& headers,
        kj::AsyncInputStream& body, Response& response) override {
      auto tracked = kj::heap<TrackingHttpResponse>(response);
      auto exchange = run(method, url, headers, body, *tracked).exclusiveJoin(owner.server.ingressCutoff());
      return exchange.catch_([this, ptr = tracked.get()](kj::Exception&& error) {
        return owner.requestFailure(*ptr, kj::mv(error));
      }).attach(kj::mv(tracked), kj::defer([life = life] { life->end(); }));
    }
  private:
    kj::Promise<void> run(kj::HttpMethod method, kj::StringPtr url, const kj::HttpHeaders& headers,
        kj::AsyncInputStream& body, Response& response) {
      OpenEvent opened{nullptr, kj::READY_NOW};
      std::optional<InvocationRejection> processFailure;
      try { opened = owner.server.startExecutionPreparation(kj::mv(local.preparation)); }
      catch (const ProcessUnavailable& error) { processFailure = owner.server.processRefusal(error, true); }
      if (processFailure) {
        owner.server.observeLocalRefusal(*processFailure, "localIngress");
        co_return co_await owner.sendText(response, processFailure->status, statusText(processFailure->status),
            refusalBody(*processFailure, local.slot->deadline), "application/json");
      }

      auto release = std::move(opened.requestReleased); opened.requestReleased = {};
      KJ_DEFER(if (release) release((owner.server.clock().now() - kj::origin<kj::TimePoint>()) / kj::NANOSECONDS));
      kj::Maybe<kj::Exception> failed;
      try { co_await kj::mv(opened.ready); }
      catch (const kj::Exception& error) { failed = error.clone(); }
      KJ_IF_SOME(error, failed) {
        const auto failure = owner.server.ordinaryOpenFailure(*local.slot, error);
        owner.server.observeLocalRefusal(failure, "localIngress");
        co_return co_await owner.sendText(response, failure.status, statusText(failure.status),
            refusalBody(failure, local.slot->deadline), "application/json");
      }
      opened.ready = kj::READY_NOW;
      co_await owner.forwarder.forward(std::move(opened), method, kj::str("http://", host.c_str(), url),
          headers.clone(), body, response, life->lease, life->timing, local.targetKey, std::move(life->socket));
    }
  private:
    GatewayService& owner;
    LocalRootExecution local;
    std::shared_ptr<PreparedIngressLifetime> life;
    std::string host;
  };

  class PreparedPlacedHttp final: public kj::HttpService {
  public:
    PreparedPlacedHttp(GatewayService& owner, rpc::EventDispatcher::Client dispatcher,
        std::shared_ptr<PreparedIngressLifetime> life, std::string host, std::string target, bool proxy)
        : owner(owner), dispatcher(std::move(dispatcher)), life(std::move(life)), host(std::move(host)),
          target(std::move(target)), proxy(proxy) {
      if (proxy) owner.server.proxyIngress(true);
    }
    ~PreparedPlacedHttp() noexcept(false) {
      life->releaseLegacyLease();
      if (proxy) owner.server.proxyIngress(false);
    }
    kj::Promise<void> request(kj::HttpMethod method, kj::StringPtr url, const kj::HttpHeaders& headers,
        kj::AsyncInputStream& body, Response& response) override {
      KJ_REQUIRE(!used, "prepared placement already consumed"); used = true;
      auto tracked = kj::heap<TrackingHttpResponse>(response);
      auto exchange = owner.forwarder.forward({std::move(dispatcher), kj::READY_NOW}, method,
          kj::str("http://", host.c_str(), url), headers.clone(), body, *tracked, life->lease,
          life->timing, target, std::move(life->socket)).exclusiveJoin(owner.server.ingressCutoff());
      return exchange.catch_([this, ptr = tracked.get()](kj::Exception&& error) {
        return owner.requestFailure(*ptr, kj::mv(error));
      }).attach(kj::mv(tracked), kj::defer([life = life] { life->end(); }));
    }
  private:
    GatewayService& owner;
    rpc::EventDispatcher::Client dispatcher;
    std::shared_ptr<PreparedIngressLifetime> life;
    std::string host, target;
    bool proxy, used = false;
  };

  kj::Promise<std::optional<coworkerd::PreparedIngressResult>> prepareLocalIngress(
      std::shared_ptr<const coworkerd::SelectedIngressRequest> selected,
      std::shared_ptr<PreparedIngressLifetime> life, coworkerd::IngressAttemptOpener* opener,
      const kj::HttpHeaders& headers) {
    const auto deadline = selected->assetRouteDeadline.value_or(server.rootDeadline());
    const auto reject = [&](const InvocationRejection& failure) {
      server.observeLocalRefusal(failure, "localIngress");
      return preparedResponse(failure.status, refusalBody(failure, deadline), life);
    };
    if (server.draining()) {
      server.countDrainRefusal("localIngress");
      co_return reject(server.drainingRefusal(true));
    }
    auto selection = selected->selection;
    if (!tenantIngress) {
      server.noteSelectedRoute(selection);
      if (auto unavailable = server.selectedIngressRefusal(selection); !unavailable.first.empty())
        co_return reject(server.refusal(unavailable.first, unavailable.second, 503, true));
      if (auto unavailable = server.tenantUnavailable(coworkerd::tenantOf(selection.version->workerId)); !unavailable.empty())
        co_return reject(server.refusal("TENANT_UNAVAILABLE", unavailable, 503, true));
    }
    if (server.requestDescriptorsOverBudget())
      co_return reject(server.nodeResourceRefusal("node descriptors", true));
    std::unique_ptr<coworkerd::catalog::PendingPlacement> placement;
    if (tenantIngress) {
      auto resolved = co_await tenantIngress->resolve(
          selected->http->method, selected->http->url.c_str(), headers, deadline);
      using Reply = kj::Own<coworkerd::PreparedHttpReply>;
      if (resolved.is<Reply>()) {
        co_return coworkerd::PreparedIngressHttp{kj::heap<PreparedIngressResponseService>(
            kj::mv(resolved.get<Reply>()), life, true)};
      }
      // The request views outlive placement. Only the grant crosses loops.
      auto& admitted = resolved.get<coworkerd::catalog::AdmittedIngress>();
      life->source = admitted.takeSource();
      life->request.emplace(std::move(admitted.request));
      selection = std::move(admitted.selection);
      placement = std::move(admitted.placement);
    }
    life->coldRoute = server.beginThreadedColdRoute(*selection.version, life->source.get());
    if (!life->coldRoute.empty()) {
      pathMark(life->timing, "cold-yield-start");
      co_await coworkerd::yieldForIngress(server.clock());
      pathMark(life->timing, "cold-yield-end");
    }
    if (life->timing) life->timing->target = selection.version->key();
    pathMark(life->timing, "route");
    const bool upgrade = selected->socketReports != nullptr;
    const auto tenant = coworkerd::tenantOf(selection.version->workerId);
    if (auto refused = server.nodeDaemonMemoryRefusal(true, upgrade)) {
      if (upgrade) server.webSockets().noteRefusal(tenant);
      co_return reject(*refused);
    }
    if (upgrade) {
      auto& sockets = server.webSockets();
      life->attempts = selected->attempts;
      life->socket = std::make_unique<IngressWebSocket>(sockets, tenant);
      if (!life->socket->reserved) {
        auto refused = server.refusal("WEBSOCKET_NODE_CAPACITY", sockets.fullReason(), 503, true);
        refused.inFlight = sockets.inUse();
        refused.limit = sockets.limit();
        refused.notExecuted = refused.retryable = true;
        co_return reject(refused);
      }
      life->socket->workerId = selection.version->workerId;
      life->socket->versionId = selection.version->versionId;
    }
    life->lease = std::make_shared<coworkerd::RequestLease>(server.clock());
    if (server.placementConfig().ingressPlacement && !server.placementConfig().hasPlacement(selection.version->workerId)) {
      KJ_REQUIRE(opener != nullptr);
      auto allocation = server.allocateRoot(selection.pins, deadline);
      allocation.workerSource = life->source;
      allocation.webSocketUpgrade = upgrade;
      allocation.requestLease = life->lease; allocation.timing = life->timing;
      if (life->socket) life->socket->treeId = allocation.treeId;
      pathMark(life->timing, "allocate-root");
      bool proxy = false, nativeOpened = false, peerOpened = false;
      auto open = [&](ServerCore::RootPreparation preparation, std::shared_ptr<AdmissionSlot> slot)
          -> kj::Promise<OpenEvent> {
        auto grant = server.releaseIngressExecution(preparation);
        if (!grant) co_return server.startExecutionPreparation(kj::mv(preparation));
        if (upgrade) server.markSocketHandoffParent(*slot);
        auto policy = kj::heap<LocalIngressExecutionPolicy>(server, headerTable, slot, life, selection.version->key(),
            selected->socketReports);
        life->nativeLeaseReports = true;
        kj::Maybe<kj::Exception> failure;
        try { co_await opener->open({std::move(*grant), kj::mv(policy)}); }
        catch (const kj::Exception& error) { failure = error.clone(); }
        server.drainExecutionReports();
        KJ_IF_SOME(error, failure) {
          life->nativeLeaseReports = false;
          try { co_await slot->process->rejectAfterCrash(error.clone()); }
          catch (const kj::Exception&) {}
          server.drainExecutionReports();
          co_return co_await kj::Promise<OpenEvent>(error.clone());
        }
        nativeOpened = true;
        co_return OpenEvent{nullptr, kj::READY_NOW};
      };
      std::function<kj::Promise<InvocationAttempt>(std::string, RemoteInvocationData)> remoteOpen;
      if (opener->supportsPeerAttempts()) {
        remoteOpen = [&](std::string targetServerId, RemoteInvocationData invocation)
            -> kj::Promise<InvocationAttempt> {
          const auto& config = server.placementConfig();
          auto peer = server.member(targetServerId);
          if (peer == nullptr) {
            auto reason = ("target is " + coworkerd::reasons::NOT_IN_MEMBERSHIP + ": node=") + targetServerId;
            server.rejectPeerUnavailable(reason);
            co_return InvocationAttempt{nullptr, server.refusal("PEER_UNAVAILABLE", reason), true};
          }
          if (remainingLeaseMs(invocation.expiresAtMonotonicMs) == 0) {
            server.rejectExpiredLease("lease expired before forwarding");
            co_return InvocationAttempt{nullptr, server.refusal("LEASE_EXPIRED", "lease expired before forwarding", 410), true};
          }
          const auto identity = peer->address + "#" + peer->epoch;
          coworkerd::RemotePeerAttempt attempt{
              targetServerId,
              peer->address,
              peer->epoch,
              identity,
              config.peerTimeoutMs,
              invocation.workerId,
              invocation.versionId,
              invocation.contentHash,
              invocation.definitionHash,
              invocation.treeId,
              invocation.parentInvocationId,
              invocation.expiresAtMonotonicMs,
              invocation.depth,
              invocation.placementHops,
              invocation.alreadyPlaced,
              invocation.originServerId,
              invocation.callSequence,
              invocation.orderSequence,
              invocation.pins,
              invocation.ingressRoot,
              invocation.ingressServerId,
              invocation.entrypoint,
              invocation.preferIdle,
              invocation.webSocketUpgrade,
          };
          auto proxyState = std::make_shared<ProxyIngressState>(server);
          auto policy = kj::heap<RemoteIngressExecutionPolicy>(
              server, headerTable, life, targetServerId, selection.version->key(),
              invocation.expiresAtMonotonicMs, proxyState, selected->socketReports);
          auto outcome = co_await opener->openPeer(std::move(attempt), kj::mv(policy));
          if (outcome.remoteInvocationBytes != 0) {
            server.observeRemoteInvocationSize(outcome.remoteInvocationBytes, outcome.remoteInvocationPinCount);
          }
          using Outcome = coworkerd::RemotePeerAttemptResult::Outcome;
          switch (outcome.outcome) {
            case Outcome::ACCEPTED:
              proxyState->activate();
              life->nativeLeaseReports = true;
              if (life->socket) {
                life->socket->forwarded = true;
                life->socket->executingNodeId = targetServerId;
                pathMark(life->timing, "peer-websocket-direct");
              }
              peerOpened = true;
              co_return InvocationAttempt{nullptr, std::nullopt, false, false,
                  outcome.attemptStartedAtMs, outcome.sessionOpenedAtMs, identity};
            case Outcome::REJECTED: {
              auto refused = outcome.rejection.value_or(server.refusal("PEER_UNAVAILABLE", "peer rejected invocation"));
              const bool retry = rerouteAfter(refused);
              co_return InvocationAttempt{nullptr, std::move(refused), retry, false,
                  outcome.attemptStartedAtMs, outcome.sessionOpenedAtMs, identity};
            }
            case Outcome::LOCAL_OVERLOAD: {
              // Local attempt memory exhaustion must not blame or avoid the peer.
              auto reason = outcome.detail.empty() ? std::string("node ingress attempt memory") : outcome.detail;
              auto refused = server.refusal("OVERLOADED", reason, 503, true);
              refused.notExecuted = true;
              refused.retryable = true;
              co_return InvocationAttempt{nullptr, std::move(refused), false, false,
                  outcome.attemptStartedAtMs, outcome.sessionOpenedAtMs, identity};
            }
            case Outcome::STALE_MEMBER: {
              auto reason = outcome.detail.empty()
                  ? ("target is " + coworkerd::reasons::NOT_IN_MEMBERSHIP + " or its identity changed before dispatch: node=") + targetServerId
                  : outcome.detail;
              server.rejectPeerUnavailable(reason);
              co_return InvocationAttempt{nullptr, server.refusal("PEER_UNAVAILABLE", reason), true, false,
                  outcome.attemptStartedAtMs, outcome.sessionOpenedAtMs, identity};
            }
            case Outcome::CONNECT_FAILED: {
              auto reason = "peer unavailable node=" + targetServerId + " detail=" + outcome.detail;
              server.rejectPeerUnavailable(reason);
              peerForwarder.countPeerUnavailable(targetServerId);
              co_return InvocationAttempt{nullptr, server.refusal("PEER_UNAVAILABLE", reason), true, true,
                  outcome.attemptStartedAtMs, outcome.sessionOpenedAtMs, identity};
            }
            case Outcome::OBJECT_OPEN_LOST:
              KJ_FAIL_REQUIRE("object open result returned for ordinary ingress");
            case Outcome::UNCERTAIN: {
              auto reason = "peer open result uncertain node=" + targetServerId + " detail=" + outcome.detail;
              std::cerr << "[server] RESULT_UNCERTAIN: " << cleanReason(reason) << std::endl;
              co_return InvocationAttempt{nullptr, server.refusal("RESULT_UNCERTAIN", reason), false, false,
                  outcome.attemptStartedAtMs, outcome.sessionOpenedAtMs, identity};
            }
          }
          KJ_UNREACHABLE;
        };
      }
      std::string placedOn;
      auto dispatcher = co_await peerForwarder.place(selection.version, allocation, &proxy,
          upgrade ? &placedOn : nullptr, open, remoteOpen);
      placement.reset();
      if (nativeOpened || peerOpened) {
        KJ_REQUIRE(!nativeOpened || !proxy);
        server.recordHttpForward(true);
        co_return coworkerd::PreparedIngressResult(coworkerd::PreparedIngressOpened{});
      }
      if (life->socket) {
        life->socket->forwarded = proxy;
        life->socket->executingNodeId = std::move(placedOn);
      }
      co_return coworkerd::PreparedIngressResult(coworkerd::PreparedIngressHttp{
          kj::heap<PreparedPlacedHttp>(*this, std::move(dispatcher), life, selected->host,
              selection.version->key(), proxy)});
    }
    auto localResult = co_await prepareLocalRoot(std::move(selection), deadline, life->lease, life->timing, true, life->source);
    placement.reset();
    if (localResult.is<LocalRootFailure>()) {
      auto& failure = localResult.get<LocalRootFailure>();
      co_return preparedResponse(failure.status, std::move(failure.body), life);
    }
    auto& local = localResult.get<LocalRootExecution>();
    if (life->socket) life->socket->treeId = local.slot->process->treeId;
    try {
      auto grant = server.releaseIngressExecution(local.preparation);
      if (grant) {
        if (upgrade) server.markSocketHandoffParent(*local.slot);
        life->nativeLeaseReports = true;
        auto policy = kj::heap<LocalIngressExecutionPolicy>(server, headerTable, local.slot, life, local.targetKey,
            selected->socketReports);
        server.recordHttpForward(true);
        co_return coworkerd::PreparedIngressResult(coworkerd::PreparedIngressExecution{std::move(*grant), kj::mv(policy)});
      }
    } catch (const ProcessUnavailable& error) {
      co_return reject(server.processRefusal(error, true));
    }
    // A fixture/nontransferable preparation already owns its reservation. Run
    // exactly that preparation, rather than returning compatibility and doing
    // route/admission/load/preparation a second time.
    co_return coworkerd::PreparedIngressResult(coworkerd::PreparedIngressHttp{
        kj::heap<PreparedLocalHttp>(*this, kj::mv(local), std::move(life), selected->host)});
  }

  kj::Promise<void> routeRequest(
      kj::HttpMethod method,
      kj::StringPtr url,
      const kj::HttpHeaders& headers,
      kj::AsyncInputStream& requestBody,
      Response& response, std::shared_ptr<const coworkerd::SelectedIngressRequest> prepared) {
    // The management endpoints: with a token set, nothing under /__coworkerd/ but ready and
    // probe runs without it.
    if (auto refused = server.managementRefusal(url, headers); !refused.empty()) {
      server.managementRefused("ingress", method, url, refused);
      co_return co_await sendUnauthorized(response, headerTable);
    }
    if (method == kj::HttpMethod::POST && url == "/__coworkerd/test-control-pause" &&
        coworkerd::pauseControlForTest()) {
      co_return co_await sendText(response, 200, "OK", "resumed\n", "text/plain");
    }
    if (url == "/__coworkerd/probe") {
      // Liveness: the process serves, whatever its readiness or drain.
      co_return co_await sendText(response, 200, "OK", "alive\n", "text/plain");
    }
    if (url == "/__coworkerd/ready") {
      // Not ready once draining: a front load balancer takes the Server out.
      const bool ready = server.processesReady() && !server.draining();
      co_return co_await sendText(response, ready ? 200 : 503, ready ? "OK" : "Service Unavailable",
          server.draining() ? "draining\n" : "ready\n", "text/plain");
    }
    if (url == "/__coworkerd/restart") {
      if (method != kj::HttpMethod::POST)
        co_return co_await sendText(response, 405, "Method Not Allowed", "POST required", "text/plain");
      auto armed = server.armRestart();
      if (!armed) co_return co_await sendText(response, 409, "Conflict",
          "{\"code\":\"RESTART_UNAVAILABLE\"}", "application/json");
      co_return co_await sendText(response, 200, "OK", *armed, "application/json");
    }
    if (url == "/__coworkerd/drain" || url == "/__coworkerd/drain?wait=1") {
      // POST starts the exit, as the first SIGTERM does (idempotent); GET shows its progress;
      // GET ?wait=1 answers once the lease is revoked, just before the process exits.
      if (method == kj::HttpMethod::POST && url == "/__coworkerd/drain") {
        server.requestDrain("endpoint");
        co_return co_await sendText(response, 200, "OK", server.drainJson(), "application/json");
      }
      if (method != kj::HttpMethod::GET) {
        co_return co_await sendText(response, 405, "Method Not Allowed",
            "{\"code\":\"METHOD_NOT_ALLOWED\",\"reason\":\"POST /__coworkerd/drain starts the exit; GET shows it\"}", "application/json");
      }
      if (url == "/__coworkerd/drain") co_return co_await sendText(response, 200, "OK", server.drainJson(), "application/json");
      if (!server.draining()) {
        co_return co_await sendText(response, 409, "Conflict",
            "{\"code\":\"NOT_DRAINING\",\"reason\":\"the Server is not draining\"}", "application/json");
      }
      ++server.pendingDrainResponses;
      KJ_DEFER(--server.pendingDrainResponses);
      auto record = co_await server.waitForDrainEnd();
      co_return co_await sendText(response, 200, "OK", record, "application/json");
    }
    if (std::string(url.cStr()).starts_with("/__coworkerd/process-placement?workers=")) {
      auto query = std::string(url.cStr()).substr(std::string("/__coworkerd/process-placement?workers=").size());
      std::vector<std::string> workers; std::istringstream input(query); std::string worker;
      while (std::getline(input, worker, ',')) { KJ_REQUIRE(coworkerd::workerFullName(worker), "invalid debug workerId"); workers.push_back(worker); }
      co_return co_await sendText(response, 200, "OK", server.processPlacement(workers), "application/json");
    }
    if (std::string(url.cStr()).starts_with("/__coworkerd/placement?")) {
      auto query = std::string(url.cStr()).substr(std::string("/__coworkerd/placement?workers=").size());
      std::vector<std::string> workers; std::istringstream input(query); std::string worker;
      while (std::getline(input, worker, ',')) { KJ_REQUIRE(coworkerd::workerFullName(worker), "invalid debug workerId"); workers.push_back(worker); }
      co_return co_await sendText(response, 200, "OK", server.debugPlacement(workers), "application/json");
    }
    if (url == "/__coworkerd/deployment") {
      co_return co_await sendText(response, 200, "OK", server.deploymentJson(), "application/json");
    }
    if (url == TrialService::PATH) {
      co_return co_await trials.serve(method, headers, requestBody, response);
    }
    if (WorkerLogsEndpoint::matches(url)) {
      co_return co_await logs.serve(method, url, response);
    }
    constexpr std::string_view socketStatePrefix = "/__coworkerd/state?managedSocket=";
    const std::string_view stateUrl(url.cStr(), url.size());
    if (stateUrl.starts_with(socketStatePrefix)) {
      const auto id = stateUrl.substr(socketStatePrefix.size());
      if (method != kj::HttpMethod::GET) {
        co_return co_await sendText(response, 405, "Method Not Allowed",
            "{\"code\":\"METHOD_NOT_ALLOWED\",\"reason\":\"managed socket state requires GET\"}", "application/json");
      }
      if (id.empty()) {
        co_return co_await sendText(response, 400, "Bad Request",
            "{\"code\":\"INVALID_SOCKET_ID\",\"reason\":\"expected a managed socket ID\"}", "application/json");
      }
      if (auto detail = server.webSockets().managedSocketState(id)) {
        co_return co_await sendText(response, 200, "OK", *detail, "application/json");
      }
      co_return co_await sendText(response, 404, "Not Found",
          "{\"code\":\"WEBSOCKET_NOT_FOUND\",\"reason\":\"no managed socket with that ID\"}", "application/json");
    }
    if (url == "/__coworkerd/state") {
      co_return co_await sendText(
          response, 200, "OK",
          co_await server.stateJson(peerForwarder.stateJson(), peerForwarder.avoidanceJson(), peerForwarder.connectBudgetJson()), "application/json");
    }
    {
      // Process rotation. POST /__coworkerd/rotate?all=1 or ?process=p0&process=p1;
      // GET /__coworkerd/rotation[?requests=1,2].
      std::string target = url.cStr(), query;
      if (auto mark = target.find('?'); mark != std::string::npos) { query = target.substr(mark + 1); target.resize(mark); }
      if (target == "/__coworkerd/rotate" || target == "/__coworkerd/rotation") {
        std::vector<std::string> processes;
        std::vector<uint64_t> requests;
        bool all = false, valid = true;
        std::istringstream fields(query);
        for (std::string field; std::getline(fields, field, '&');) {
          if (field.empty()) continue;
          if (field == "all=1") all = true;
          else if (field.starts_with("process=") && safeName(field.substr(8))) processes.push_back(field.substr(8));
          else if (field.starts_with("requests=")) {
            std::istringstream ids(field.substr(9));
            for (std::string id; std::getline(ids, id, ',');) {
              valid = valid && !id.empty() && id.size() <= 18 && std::all_of(id.begin(), id.end(), [](char c) { return c >= '0' && c <= '9'; });
              if (valid) requests.push_back(std::stoull(id));
            }
          } else valid = false;
        }
        const bool rotate = target == "/__coworkerd/rotate";
        uint status = 200;
        std::string body;
        if (rotate && method != kj::HttpMethod::POST) {
          status = 405; body = "{\"code\":\"METHOD_NOT_ALLOWED\",\"reason\":\"rotate requires POST\"}";
        } else if (!valid || (rotate && (all == !processes.empty() || !requests.empty())) || (!rotate && (all || !processes.empty()))) {
          status = 400; body = "{\"code\":\"INVALID_ROTATION_REQUEST\",\"reason\":\"use ?all=1 or ?process=ID (repeatable) to rotate, ?requests=N,... to follow\"}";
        } else {
          try {
            body = rotate ? server.requestRotation(all ? std::vector<std::string>() : processes) : server.rotationJson(requests);
          } catch (const kj::Exception& error) {
            status = 400;
            body = "{\"code\":\"INVALID_ROTATION_REQUEST\",\"reason\":\"" + jsonEscape(error.getDescription().cStr()) + "\"}";
          }
        }
        co_return co_await sendText(response, status, statusText(status), body, "application/json");
      }
    }
    if (url == "/__coworkerd/reload") {
      if (method != kj::HttpMethod::POST) {
        co_return co_await sendText(response, 405, "Method Not Allowed",
            "{\"code\":\"METHOD_NOT_ALLOWED\",\"reason\":\"reload requires POST\"}", "application/json");
      }
      if (server.draining()) {
        co_return co_await sendText(response, 409, "Conflict",
            "{\"code\":\"SERVER_DRAINING\",\"reason\":\"a draining Server applies no deployment change\"}", "application/json");
      }
      if (server.placementConfig().desiredState.backend != "file") {
        co_return co_await sendText(response, 409, "Conflict",
            "{\"code\":\"RELOAD_UNAVAILABLE\",\"reason\":\"reload is only available for the file backend\"}", "application/json");
      }
      server.reload();
      co_return co_await sendText(
          response, 200, "OK",
          co_await server.stateJson(peerForwarder.stateJson(), peerForwarder.avoidanceJson(), peerForwarder.connectBudgetJson()), "application/json");
    }

    // Compatibility preparations retain the wait until this second RPC.
    // No suspension between releasing the wait and entering the active count.
    if (prepared && prepared->http) prepared->http->wait.finish();
    if (server.draining()) {
      // A new root while draining: refused before anything executes; the client (or the
      // front load balancer) sends it to another Server.
      auto refusal = server.drainingRefusal(true);
      server.observeLocalRefusal(refusal, "localIngress");
      server.countDrainRefusal("localIngress");
      co_return co_await sendText(response, 503, "Service Unavailable",
          rejectionJson(refusal.code, refusal.reason, 0), "application/json");
    }
    // Counted until the response is complete, wherever the root executes (the Server's drain).
    server.ingressBegin();
    KJ_DEFER(server.ingressEnd());
    auto timing = pathTiming("ingress");
    std::string host = prepared ? prepared->host : "localhost";
    if (!prepared) {
      KJ_IF_SOME(value, headers.get(kj::HttpHeaderId::HOST)) { host = value.cStr(); }
      host = coworkerd::ingressHost(std::move(host));
    }
    const auto path = prepared ? prepared->path : coworkerd::ingressPath(url.cStr());
    const auto deadline = prepared && prepared->assetRouteDeadline ? *prepared->assetRouteDeadline : server.rootDeadline();
    coworkerd::DeploymentState::Selection selected;
    if (!tenantIngress) {
      selected = prepared ? prepared->selection : server.route(host, path);
      if (prepared) {
        server.noteSelectedRoute(selected);
      }
      if (selected.kind != coworkerd::DeploymentState::Selection::Kind::SELECTED) {
        // Nothing executed: no route, a broken route, or a Worker whose
        // deployment state is invalid at this revision.
        using Kind = coworkerd::DeploymentState::Selection::Kind;
        const bool missing = selected.kind == Kind::NOT_FOUND;
        const std::string code = missing ? "ROUTE_NOT_FOUND" : selected.kind == Kind::ROUTE_INVALID ? "ROUTE_INVALID" : "WORKER_INVALID";
        const std::string reason = missing ? "no route matched " + host + path :
            (selected.kind == Kind::ROUTE_INVALID ? "route " : "Worker ") +
            (selected.kind == Kind::ROUTE_INVALID ? selected.routeKey : selected.workerId) + ": " + selected.reason;
        auto failure = server.refusal(code, reason, missing ? 404 : 503, true);
        server.observeLocalRefusal(failure, "localIngress");
        co_return co_await sendText(response, failure.status, statusText(failure.status),
            rejectionJson(code, reason, deadline), "application/json");
      }
      // A retained route pins a version, not permission to run a deleted Worker.
      if (prepared) {
        if (auto unavailable = server.selectedIngressRefusal(selected); !unavailable.first.empty()) {
          auto failure = server.refusal(unavailable.first, unavailable.second, 503, true);
          server.observeLocalRefusal(failure, "localIngress");
          co_return co_await sendText(response, 503, "Service Unavailable",
              rejectionJson(failure.code, failure.reason, deadline), "application/json");
        }
      }
      // A tenant being deleted, or one whose record is gone: nothing of it starts here any more.
      if (const auto unavailable = server.tenantUnavailable(coworkerd::tenantOf(selected.version->workerId)); !unavailable.empty()) {
        auto failure = server.refusal("TENANT_UNAVAILABLE", unavailable, 503, true);
        server.observeLocalRefusal(failure, "localIngress");
        co_return co_await sendText(response, 503, "Service Unavailable",
            rejectionJson(failure.code, failure.reason, deadline), "application/json");
      }
    }
    // A burst of cold headers must not run every preparation chain before an
    // established Worker's ready I/O. Admission remains per request.
    uint64_t requestBytes = 4096 + url.size() + path.size() + host.size();
    headers.forEach([&](kj::StringPtr name, kj::StringPtr value) {
      requestBytes += name.size() + value.size() + 64;
    });
    const bool descriptorPressure = server.requestDescriptorsOverBudget();
    auto requestMemory = (prepared || descriptorPressure) ? kj::Own<coworkerd::NativeExecutionByteCredit>()
                                                         : server.reserveRequestMemory(true, requestBytes);
    if (descriptorPressure || (!prepared && requestMemory.get() == nullptr)) {
      auto refused = server.nodeResourceRefusal(
          descriptorPressure ? "node descriptors" : "node ingress memory", true);
      server.observeLocalRefusal(refused, "localIngress");
      co_return co_await sendText(response, 503, "Service Unavailable", refusalBody(refused, deadline), "application/json");
    }
    std::optional<coworkerd::catalog::AdmittedIngress> admission;
    std::shared_ptr<const WorkerSource> source;
    if (tenantIngress) {
      // Retain both immutable views and their placement pins. The catalog
      // has already answered any asset request before returning a Worker.
      admission = co_await tenantIngress->accept(method, url, headers, response, deadline);
      if (!admission) co_return;
      source = admission->takeSource();
      selected = std::move(admission->selection);
    }
    auto coldRoute = server.beginThreadedColdRoute(*selected.version, source.get());
    KJ_DEFER(server.endThreadedColdRoute(coldRoute));
    if (!coldRoute.empty()) {
      pathMark(timing, "cold-yield-start");
      co_await coworkerd::yieldForIngress(server.clock());
      pathMark(timing, "cold-yield-end");
    }
    if (!tenantIngress && selected.version->assets && (!prepared || !prepared->assetRouteDeadline) &&
        co_await assets.serve(*selected.version, coworkerd::AssetLayer::Source::INGRESS, method, path, headers,
            response, deadline)) co_return;
    if (timing) timing->target = selected.version->key();
    pathMark(timing, "route");
    const bool upgrade = method == kj::HttpMethod::GET && headers.isWebSocket();
    if (auto refused = server.nodeDaemonMemoryRefusal(true, upgrade)) {
      if (upgrade) server.webSockets().noteRefusal(coworkerd::tenantOf(selected.version->workerId));
      server.observeLocalRefusal(*refused, "localIngress");
      co_return co_await sendText(response, 503, "Service Unavailable", refusalBody(*refused, deadline), "application/json");
    }
    // Only the node holding the client socket charges a place. Refuse a full node before dispatch.
    std::unique_ptr<IngressWebSocket> webSocket;
    if (upgrade) {
      auto& sockets = server.webSockets();
      webSocket = std::make_unique<IngressWebSocket>(sockets, coworkerd::tenantOf(selected.version->workerId));
      if (!webSocket->reserved) {
        auto refused = server.refusal("WEBSOCKET_NODE_CAPACITY", sockets.fullReason(), 503, true);
        refused.inFlight = sockets.inUse();
        refused.limit = sockets.limit();
        refused.notExecuted = refused.retryable = true;
        server.observeLocalRefusal(refused, "localIngress");
        co_return co_await sendText(response, 503, "Service Unavailable", refusalBody(refused, deadline), "application/json");
      }
      webSocket->workerId = selected.version->workerId;
      webSocket->versionId = selected.version->versionId;
    }
    auto requestLease = std::make_shared<coworkerd::RequestLease>(server.clock());
    std::function<void(int64_t)> reportRequestReleased;
    // After a complete response this release must leave its earlier drain
    // unchanged. Before response completion it interrupts pending execution.
    auto drainRequest = kj::defer([&requestLease, &reportRequestReleased, &timer = server.clock()] {
      const auto at = timer.now();
      if (reportRequestReleased) reportRequestReleased((at - kj::origin<kj::TimePoint>()) / kj::NANOSECONDS);
      else requestLease->abandonAt(at);
    });
    if (server.placementConfig().ingressPlacement && !server.placementConfig().hasPlacement(selected.version->workerId)) {
      auto allocation = server.allocateRoot(selected.pins, deadline);
      allocation.workerSource = source;
      allocation.webSocketUpgrade = upgrade;
      allocation.requestLease = requestLease;
      allocation.timing = timing;
      pathMark(timing, "allocate-root");
      if (webSocket) webSocket->treeId = allocation.treeId;
      bool proxy = false;
      std::string placedOn;
      auto dispatcher = co_await peerForwarder.place(selected.version, allocation, &proxy, &placedOn);
      if (admission) admission->placement.reset();
      if (webSocket) { webSocket->forwarded = proxy; webSocket->executingNodeId = placedOn; }
      if (proxy) server.proxyIngress(true);
      auto proxySlot = kj::defer([&] { if (proxy) server.proxyIngress(false); });
      co_return co_await forwarder.forward({std::move(dispatcher), kj::READY_NOW}, method,
          kj::str("http://", host.c_str(), url), headers.clone(), requestBody, response, requestLease,
          timing, selected.version->key(),
          std::move(webSocket));
    }
    auto preparedLocal = co_await prepareLocalRoot(std::move(selected), deadline, requestLease, timing, false, source);
    if (admission) admission->placement.reset();
    if (preparedLocal.is<LocalRootFailure>()) {
      auto& failure = preparedLocal.get<LocalRootFailure>();
      co_return co_await sendText(response, failure.status, statusText(failure.status),
          std::move(failure.body), "application/json");
    }
    auto& local = preparedLocal.get<LocalRootExecution>();
    std::optional<InvocationRejection> processFailure;
    try {
    auto opening = local.slot;
    auto targetKey = std::move(local.targetKey);
    auto opened = server.startExecutionPreparation(kj::mv(local.preparation));
    reportRequestReleased = std::move(opened.requestReleased);
    try {
      co_await kj::mv(opened.ready);
    } catch (const kj::Exception& error) {
      processFailure = server.ordinaryOpenFailure(*opening, error);
    }
    if (!processFailure) {
      if (webSocket && opening->process) webSocket->treeId = opening->process->treeId;
      opened.ready = kj::READY_NOW;
      co_return co_await forwarder.forward(
          std::move(opened), method, kj::str("http://", host.c_str(), url), headers.clone(),
          requestBody, response, requestLease, timing, std::move(targetKey), std::move(webSocket));
    }
    } catch (const ProcessUnavailable& error) {
      processFailure = server.processRefusal(error, true);
    }
    server.observeLocalRefusal(*processFailure, "localIngress");
    co_return co_await sendText(response, processFailure->status, statusText(processFailure->status),
        refusalBody(*processFailure, deadline), "application/json");
  }

  kj::Promise<void> sendText(
      Response& response,
      uint status,
      kj::StringPtr statusText,
      std::string text,
      kj::StringPtr contentType) {
    kj::HttpHeaders headers(headerTable);
    headers.setPtr(kj::HttpHeaderId::CONTENT_TYPE, contentType);
    auto body = response.send(status, statusText, headers, text.size());
    co_await body->write(kj::arrayPtr(
        reinterpret_cast<const kj::byte*>(text.data()), text.size()));
  }

  ServerCore& server;
  PeerForwarder& peerForwarder;
  HttpForwarder& forwarder;
  TrialService& trials;
  WorkerLogsEndpoint& logs;
  const kj::HttpHeaderTable& headerTable;
  coworkerd::AssetLayer assets;
  coworkerd::catalog::GatewayIngress* const tenantIngress;
};

template <typename T>
kj::ForkedPromise<T> forkedFulfiller(kj::Own<kj::PromiseFulfiller<T>>& fulfiller) {
  auto paf = kj::newPromiseAndFulfiller<T>();
  fulfiller = kj::mv(paf.fulfiller);
  return paf.promise.fork();
}

// The Server's exit: announce (readiness off, new roots and invocations from other
// Servers refused, member value draining), drain the in-flight call trees (a rotation's drain
// criterion; at the deadline what is left is lost with its process), close every process (a
// rotation's close, no new generation), revoke the lease, exit 0. The first SIGTERM or SIGINT, or
// POST /__coworkerd/drain, starts it; the next signal exits at once after killing every process
// (exit code 2). A drain period of 0 stops serving, revokes the lease and exits without draining.
// Every step is a [server-drain] line and part of the record the state endpoint shows.
class DrainController final: private kj::TaskSet::ErrorHandler {
public:
  // `drainConnections` closes the ingress's idle connections and resolves once none is open.
  DrainController(ServerCore& server, coworkerd::ProcessPool& runtime, coworkerd::Membership& membership,
      coworkerd::DurableShards& shards, coworkerd::DurableLogPort& durableLog, coworkerd::AlarmSchedule& alarmSchedule,
      kj::Timer& timer, uint32_t announceDelayMs, std::function<kj::Promise<void>()> drainConnections,
      std::function<void()> cutForwardedAssets)
      : server(server), runtime(runtime), membership(membership), shards(shards), durableLog(durableLog),
        alarmSchedule(alarmSchedule), timer(timer),
        timeoutMs(server.drainTimeoutMs()), announceDelayMs(announceDelayMs), drainConnections(std::move(drainConnections)),
        cutForwardedAssets(std::move(cutForwardedAssets)) {
    server.onDrainRequested([this](std::string trigger) { begin(std::move(trigger)); });
  }
  ~DrainController() noexcept(false) { server.onDrainRequested({}); }
  double protectedUntil() const { return emergencyBegun || invalidated ? 0 : restartDeadline; }
  kj::Promise<int> done() { return finished.addBranch(); }
  kj::Promise<void> started() { return start.addBranch(); }
  // Resolves when the ingress listener is to close (new connections are refused from then on).
  kj::Promise<void> ingressClosed() { return ingress.addBranch(); }

  // The first signal starts the exit (or joins one already started); the next one is the emergency.
  kj::Promise<void> signals(kj::Promise<int> first, coworkerd::ShutdownSignals& received, kj::UnixEventPort& port) {
    auto signal = co_await first;
    begin(signal ? signalName(signal) : "admission-lost");
    emergency(signalName(co_await received.next(port)));
    co_await kj::Promise<void>(kj::NEVER_DONE);
  }

  // (objectStore) Another process holds this node's id: the same drain, ending with exit code 3 (the supervisor
  // restarts it, as a new epoch).
  void identityTaken(std::string reason) {
    invalidated = true;
    if (!begun) exitCode = 3;
    server.drainStep("identity-taken", "\"reason\":\"" + jsonEscape(cleanReason(reason)) + "\"");
    begin("identity-taken");
  }

  void rootFormatChanged(std::string reason) {
    invalidated = true;
    if (!begun) exitCode = 3;
    server.drainStep("durable-root-changed", "\"reason\":\"" + jsonEscape(reason) + "\"");
    begin("durable-root-changed");
  }

  void begin(std::string trigger) {
    if (begun) return;
    begun = true;
    armed = server.consumeRestart(trigger) && shards.registeredOwners();
    if (armed) timeoutMs = std::min(timeoutMs, 30000u);
    if (timeoutMs == 0) {
      // The drain is off: stop serving, revoke the lease and exit.
      auto& r = server.drainRecord();
      r.trigger = trigger; r.phase = "immediate";
      server.drainStep("immediate", "\"trigger\":\"" + jsonEscape(trigger) + "\"");
      complete(exitCode);
      return;
    }
    startedAt = monotonicTimeMs();
    server.beginDrain(trigger, runtime.drainState(startedAt, timeoutMs).json);
    // A held shard can serve admitted calls, but an alarm would start
    // a new invocation. Fence scheduling and pending dispatches now.
    alarmSchedule.stop();
    runtime.beginShutdown();
    startFulfiller->fulfill();
    tasks.add(announce());
    // A protected pause must know the outcome of the drain before
    // deciding which terms can remain unended.
    if (!armed) shardRelease = releaseShards().fork();
    else tasks.add(timer.afterDelay((timeoutMs + 10000) * kj::MILLISECONDS).then([this] {
      emergency("restart-deadline");
    }));
    tasks.add(sequence());
  }

  void emergency(std::string trigger) {
    if (emergencyBegun || completed) return;
    emergencyBegun = true;
    auto& r = server.drainRecord();
    r.emergency = trigger;
    r.emergencyAtUnixMs = wallTimeMsForTest();
    r.inFlightAtEmergency = server.inFlightJson(runtime.drainState(startedAt, timeoutMs).json);
    // What is in flight is lost with its process (each kill record lists it).
    auto killed = runtime.killAll("server emergency exit");
    r.emergencyKilledCalls = killed.calls; r.emergencyKilledContexts = killed.contexts;
    r.emergencyKilledProcesses = killed.processes;
    server.drainStep("emergency", "\"trigger\":\"" + jsonEscape(trigger) + "\",\"inFlight\":" + r.inFlightAtEmergency +
        ",\"killedCalls\":" + std::to_string(killed.calls) + ",\"killedContexts\":" + std::to_string(killed.contexts) +
        ",\"killedProcesses\":" + std::to_string(killed.processes));
    tasks.add(emergencyExit());
  }

private:
  static std::string signalName(int signal) { return signal == SIGINT ? "SIGINT" : "SIGTERM"; }
  void complete(int code) {
    if (completed) return;
    completed = true;
    finish->fulfill(kj::cp(code));
  }
  void taskFailed(kj::Exception&& error) override {
    server.drainStep("failed", "\"error\":\"" + jsonEscape(cleanReason(error.getDescription().cStr())) + "\"");
    complete(1);
  }

  // The authority learns of the exit; retried while the drain lasts. The Server refuses new
  // work from the announcement on whether or not this has succeeded.
  kj::Promise<void> announce() {
    if (announceDelayMs) co_await timer.afterDelay(announceDelayMs * kj::MILLISECONDS);
    while (!completed && server.drainRecord().phase != "exited") {
      try {
        co_await membership.announceDraining();
        server.drainStep("announced", "\"announcedAtUnixMs\":" + std::to_string(membership.view().drainAnnouncedAtUnixMs));
        co_return;
      } catch (const kj::Exception& error) {
        server.drainStep("announce-failed", "\"error\":\"" + jsonEscape(cleanReason(error.getDescription().cStr())) + "\"");
        const auto& status = membership.view().drainAnnounce;
        if (status.starts_with("failed: no live lease") || status.starts_with("failed: membership stopped")) co_return;
      }
      co_await timer.afterDelay(250 * kj::MILLISECONDS);
    }
  }

  // Let in-flight object requests finish within the drain period, then
  // close the durable processes before handing over registered shards.
  kj::Promise<void> releaseShards() {
    const double deadline = startedAt + timeoutMs;
    try {
      const auto held = shards.heldCount();
      const auto inFlightAtStart = runtime.durableInFlight();
      while (runtime.durableInFlight() > 0 && monotonicTimeMs() < deadline) co_await timer.afterDelay(5 * kj::MILLISECONDS);
      const auto inFlightLeft = runtime.durableInFlight();
      const auto waitedMs = monotonicTimeMs() - startedAt;
      std::string closed;
      if (armed) closed = server.drainRecord().close;
      else {
        shards.closeLocalRoutes();
        closed = co_await runtime.closeDurable(deadline);
      }
      const auto closedMs = monotonicTimeMs() - startedAt;
      // Registered publication needs the original LOG epoch and membership
      // lease. The drain deadline bounds both settlement and release.
      auto registered = shards.registeredOwners();
      coworkerd::DurableShards::Released released;
      if (registered) {
        if (armed) {
          const auto& view = membership.view();
          while (view.drainAnnounce != "announced" && !view.identityTaken && !view.selfExpired &&
              monotonicTimeMs() < deadline) co_await timer.afterDelay(5 * kj::MILLISECONDS);
          if (view.drainAnnounce == "announced" && !view.heartbeatFailures && !inFlightLeft &&
              server.drainRecord().outcome != "timeout" && server.usageSettled() && !emergencyBegun && !invalidated &&
              monotonicTimeMs() < deadline) {
            released = co_await shards.releaseAll(deadline, true);
            prepared = released.prepared;
          }
        }
        if (!prepared) released = co_await shards.releaseAll(armed ? deadline + 10000 : deadline);
      }
      if (!registered) {
        co_await stopLog(deadline);
        released = co_await shards.releaseAll(std::max(deadline, monotonicTimeMs()) + 10000);
      }
      std::ostringstream record;
      record << std::setprecision(17) << "{\"shards\":" << held << ",\"inFlightAtStart\":" << inFlightAtStart << ",\"inFlightLeft\":"
             << inFlightLeft << ",\"waitedMs\":" << waitedMs << ",\"processesClosedMs\":" << closedMs << ",\"close\":" << closed
             << ",\"release\":" << released.json() << ",\"releasedMs\":" << monotonicTimeMs() - startedAt << "}";
      server.drainRecord().durableObjects = record.str();
      server.drainStep("shards-released", "\"durableObjects\":" + record.str());
    } catch (const kj::Exception& error) {
      server.drainStep("shards-release-failed", "\"error\":\"" + jsonEscape(cleanReason(error.getDescription().cStr())) + "\"");
    }
  }

  kj::Promise<void> stopLog(double deadline) {
    const bool stopped = co_await durableLog.stop((armed ? deadline : std::max(deadline, monotonicTimeMs())) + 10000);
    KJ_REQUIRE(stopped, "the Durable Object log has not stopped in time");
  }

  kj::Promise<void> sequence() {
    auto& r = server.drainRecord();
    const double deadline = startedAt + timeoutMs;
    double lastProgress = 0;
    // 2. Drain: ingress requests (wherever their root executes), executions admitted here (for
    //    this or another Server) and the waitUntil work of every process reach zero.
    while (true) {
      auto state = runtime.drainState(startedAt, timeoutMs);
      const auto now = monotonicTimeMs();
      if (now - lastProgress >= 100) { r.progress = state.json; lastProgress = now; }
      if (server.ingressInFlight() == 0 && server.executionInFlight() == 0 && state.idle) {
        r.outcome = state.contextsVisible ? "drained" : "waited";
        r.progress = state.json;
        break;
      }
      if (now >= deadline) {
        // What is left is lost with its process: RESULT_UNCERTAIN, counted apart.
        r.outcome = "timeout";
        r.inFlightAtDeadline = server.inFlightJson(state.json);
        cutForwardedAssets();
        auto killed = runtime.killBusy(startedAt, timeoutMs, "server drain timeout");
        r.killedCalls = killed.calls; r.killedContexts = killed.contexts; r.killedProcesses = killed.processes;
        server.drainStep("deadline", "\"inFlight\":" + r.inFlightAtDeadline + ",\"killedCalls\":" + std::to_string(killed.calls) +
            ",\"killedContexts\":" + std::to_string(killed.contexts) + ",\"killedProcesses\":" + std::to_string(killed.processes));
        // The calls lost with their processes answer RESULT_UNCERTAIN on their own; then the ingress
        // requests still waiting on another Server are cut. Both waits are bounded: the processes are
        // closed next anyway.
        auto until = monotonicTimeMs() + 2000;
        while (server.executionInFlight() > 0 && monotonicTimeMs() < until) co_await timer.afterDelay(5 * kj::MILLISECONDS);
        if (server.ingressInFlight() > 0) server.cutIngress();
        until = monotonicTimeMs() + 2000;
        while ((server.ingressInFlight() > 0 || server.executionInFlight() > 0) && monotonicTimeMs() < until)
          co_await timer.afterDelay(5 * kj::MILLISECONDS);
        r.progress = runtime.drainState(startedAt, timeoutMs).json;
        break;
      }
      co_await timer.afterDelay(5 * kj::MILLISECONDS);
    }
    r.drainedAtUnixMs = wallTimeMsForTest();
    r.phase = "closing";
    server.drainStep("drained", "\"outcome\":\"" + r.outcome + "\",\"killedCalls\":" + std::to_string(r.killedCalls) +
        ",\"cutIngress\":" + std::to_string(server.cutIngressCount()) + ",\"inFlight\":" + server.inFlightJson(r.progress));
    // 3. Close every slot's processes; nothing new is started.
    if (armed) {
      bool clean = false;
      shards.closeLocalRoutes();
      r.close = co_await runtime.closeAll(deadline, &clean);
      if (!clean) invalidated = true;
    } else {
      r.close = co_await runtime.closeAll();
    }
    r.processesClosedAtUnixMs = wallTimeMsForTest();
    r.phase = "leaving";
    server.drainStep("closed", "\"close\":" + r.close);
    // The shards' release markers are written before the node leaves the membership (releaseShards()).
    KJ_IF_SOME(release, shardRelease) co_await release.addBranch();
    // 4. The last minute of usage: every process is closed, so each execution's row has been read and
    //    counted; this is the last point at which this node may write to its own prefix, and the only one at
    //    which nothing it counted is lost.
    if (armed) {
      // A stalled usage writer must leave time for ordinary shard release.
      // flushNow keeps its own operation alive after this waiter times out.
      auto remaining = std::max(1., deadline - monotonicTimeMs());
      r.usage = co_await server.flushUsage().exclusiveJoin(
          timer.afterDelay(int64_t(remaining) * kj::MILLISECONDS).then([this] {
        invalidated = true;
        return std::string(R"({"settled":false})");
      }));
    } else {
      r.usage = co_await server.flushUsage();
    }
    server.drainStep("usage-flushed", "\"usage\":" + r.usage);
    if (armed) co_await releaseShards();
    // The registered log also serves finish and keeps the registration
    // for outgoing object calls. Retain it until local work has drained.
    if (shards.registeredOwners()) {
      try {
        co_await stopLog(deadline);
      } catch (const kj::Exception& error) {
        prepared = false;
        // A failed stop must not strand the lease or the drain waiters.
        server.drainStep("log-stop-failed", "\"error\":\"" + jsonEscape(cleanReason(error.getDescription().cStr())) + "\"");
      }
    }
    // Leave an actual draining heartbeat only after successful settlement.
    if (prepared && !emergencyBegun && !invalidated && monotonicTimeMs() < deadline + 10000) {
      try {
        const auto remaining = std::max(1., deadline + 10000 - monotonicTimeMs());
        if (co_await timer.timeoutAfter(int64_t(remaining) * kj::MILLISECONDS, membership.stopForRestart()))
          restartDeadline = deadline + 10000;
      } catch (const kj::Exception& error) {
        server.drainStep("restart-fallback", "\"error\":\"" + jsonEscape(cleanReason(error.getDescription().cStr())) + "\"");
      }
    }
    if (!restartDeadline) co_await membership.stop();
    r.phase = "closing-ingress";
    r.exitCode = exitCode;
    server.drainStep("revoked", "\"revokeStatus\":\"" + jsonEscape(membership.view().revokeStatus) + "\"");
    server.releaseDrainWaiters();
    // 6. The ingress closes while the event loop still runs, so that nothing a client sends is left
    //    unread at the exit: the listener first (a new connection is refused, which a client or front
    //    load balancer can retry elsewhere), then a short grace in which requests still arriving on open
    //    connections get the 503 (each response closes its connection), then the idle connections close.
    ingressFulfiller->fulfill();
    co_await timer.afterDelay(CONNECTION_GRACE_MS * kj::MILLISECONDS);
    co_await drainConnections().exclusiveJoin(timer.afterDelay(1000 * kj::MILLISECONDS));
    // The answers to GET /__coworkerd/drain?wait=1 leave before the process does.
    const auto until = monotonicTimeMs() + 500;
    while (server.pendingDrainResponses > 0 && monotonicTimeMs() < until) co_await timer.afterDelay(5 * kj::MILLISECONDS);
    r.phase = "exited";
    r.exitAtUnixMs = wallTimeMsForTest();
    server.drainStep("connections-closed");
    server.drainStep("exit", "\"record\":" + server.drainJson());
    complete(exitCode);
  }

  kj::Promise<void> emergencyExit() {
    // A short wait for the revocation at most; the member value already says draining.
    co_await membership.stop().exclusiveJoin(timer.afterDelay(250 * kj::MILLISECONDS));
    auto& r = server.drainRecord();
    r.phase = "exited";
    r.exitCode = 2;
    r.exitAtUnixMs = wallTimeMsForTest();
    server.drainStep("exit", "\"record\":" + server.drainJson());
    server.releaseDrainWaiters();
    complete(2);
  }

  ServerCore& server;
  coworkerd::ProcessPool& runtime;
  coworkerd::Membership& membership;
  coworkerd::DurableShards& shards;
  coworkerd::DurableLogPort& durableLog;
  coworkerd::AlarmSchedule& alarmSchedule;
  kj::Timer& timer;
  uint32_t timeoutMs;
  const uint32_t announceDelayMs;
  bool armed = false, prepared = false, invalidated = false;
  double restartDeadline = 0;
  std::function<kj::Promise<void>()> drainConnections;
  std::function<void()> cutForwardedAssets;
  static constexpr uint32_t CONNECTION_GRACE_MS = 100;
  double startedAt = 0;
  bool begun = false, emergencyBegun = false, completed = false;
  // 0, or 3 once another process holds this node's id.
  int exitCode = 0;
  kj::Own<kj::PromiseFulfiller<int>> finish;
  kj::ForkedPromise<int> finished = forkedFulfiller(finish);
  kj::Own<kj::PromiseFulfiller<void>> startFulfiller;
  kj::ForkedPromise<void> start = forkedFulfiller(startFulfiller);
  kj::Own<kj::PromiseFulfiller<void>> ingressFulfiller;
  kj::ForkedPromise<void> ingress = forkedFulfiller(ingressFulfiller);
  kj::Maybe<kj::ForkedPromise<void>> shardRelease;
  kj::TaskSet tasks{*this};
};

// The node's own membership expired (or another process took its id): it no longer owns any Durable Object shard. Every
// shard it held is given up at once (requests to them are refused from that moment on, DO_OWNER_EXPIRED), the objects'
// WebSocket connections are told to go away (1001), the requests in flight get up to a second, and the durable processes
// start again, empty -- every facet closed --, before another node can take a shard over (a TTL plus the grace after this
// node's last heartbeat by the store's clock). Stateless calls go on as before.
// `leaseDropped`: shards already given up synchronously when the lease ended at a confirmation or a heartbeat;
// their objects' facets are closed here the same way. Every lost lease closes them, also with no shard held at that
// moment: the next registration of this process waits until no durable process or WebSocket of the earlier one is left.
kj::Promise<void> watchShardOwnership(ServerCore& server, coworkerd::ProcessPool& runtime, coworkerd::DurableShards& shards,
    coworkerd::Membership& membership, kj::Timer& timer, uint32_t& leaseDropped) {
  bool expired = false;
  while (true) {
    co_await timer.afterDelay(50 * kj::MILLISECONDS);
    const auto& view = membership.view();
    const bool now = view.selfExpired || view.identityTaken;
    const auto started = monotonicTimeMs();
    uint32_t held = 0;
    bool lost = false;
    if (!now) {
      expired = false;
    } else if (!expired) {
      expired = lost = true;
      held = shards.dropAll(view.identityTaken ? "identity-taken" : "membership-expired");
    }
    held += std::exchange(leaseDropped, 0);
    if (held == 0 && !lost) continue;
    const auto told = server.webSockets().goAwayDurable("owner-expired");
    const auto inFlight = runtime.durableInFlight();
    const auto until = monotonicTimeMs() + 1000;
    while (runtime.durableInFlight() > 0 && monotonicTimeMs() < until) co_await timer.afterDelay(10 * kj::MILLISECONDS);
    const auto left = runtime.durableInFlight();
    const auto killed = runtime.resetDurable("the node's membership expired: it no longer owns the shards of its objects");
    std::cout << std::setprecision(17) << "[do-shard] {\"nodeId\":\"" << jsonEscape(server.placementConfig().serverId)
              << "\",\"event\":\"facets-closed\",\"shards\":" << held << ",\"webSockets\":" << told << ",\"inFlight\":" << inFlight
              << ",\"inFlightLeft\":" << left << ",\"processesReset\":" << killed << ",\"elapsedMs\":" << monotonicTimeMs() - started
              << ",\"observedAtUnixMs\":" << wallTimeMsForTest() << "}" << std::endl;
  }
}

kj::Promise<void> sampleNodeCpu(ServerCore& server, kj::Timer& timer) {
  while (true) {
    server.sampleNodeCpu();
    co_await timer.afterDelay(1 * kj::SECONDS);
  }
}

kj::Promise<void> runLeaseReaper(ServerCore& server, kj::Timer& timer) {
  while (true) {
    co_await timer.afterDelay(
        ServerCore::LEASE_REAPER_INTERVAL_MS * kj::MILLISECONDS);
    server.reapExpiredLeases();
  }
}

// A Unix socket at `path`: ENOENT when there is none, ECONNREFUSED when nothing listens on it (a
// process that is gone left it behind), 0 when a listener accepts or queues the connection (EAGAIN or
// EINPROGRESS: its backlog is full or the connection is under way), any other errno when it cannot be told.
int probeUnixSocket(const std::string& path) {
  sockaddr_un address{};
  address.sun_family = AF_UNIX;
  if (path.size() >= sizeof(address.sun_path)) return ENAMETOOLONG;
  memcpy(address.sun_path, path.c_str(), path.size() + 1);
  const int fd = ::socket(AF_UNIX, SOCK_STREAM, 0);
  if (fd < 0) return errno;
  fcntl(fd, F_SETFD, FD_CLOEXEC);
  fcntl(fd, F_SETFL, fcntl(fd, F_GETFL) | O_NONBLOCK);
  const int error = ::connect(fd, reinterpret_cast<sockaddr*>(&address), sizeof(address)) == 0 ? 0 : errno;
  ::close(fd);
  return error == EAGAIN || error == EWOULDBLOCK || error == EINPROGRESS ? 0 : error;
}

// The sockets a Server starting in `stack` removes as left behind (binding.sock, source.sock and the
// processes' <slot>-<generation>.sock in <stack>/run), and the first one a process still listens on, or
// that cannot be probed, with what connect() said. Then another Server runs in this stack.
std::optional<std::pair<std::string, int>> liveStackSocket(const fs::path& stack) {
  const auto runDirectory = stack / "run";
  std::vector<std::string> paths = {(runDirectory / "binding.sock").string(), (runDirectory / "source.sock").string(),
      (runDirectory / "egress.sock").string()};
  std::error_code unreadable;
  for (const auto& entry : fs::directory_iterator(runDirectory, unreadable)) {
    const auto name = entry.path().filename().string();
    if (name.ends_with(".sock") && (name.starts_with("p") || name.starts_with("q")) && name.find('-') != std::string::npos)
      paths.push_back(entry.path().string());
  }
  for (const auto& path : paths) {
    const int error = probeUnixSocket(path);
    if (error != ENOENT && error != ECONNREFUSED) return std::pair{path, error};
  }
  return std::nullopt;
}

// ---- How the Server starts ----
// `coworkerd --config FILE` reads everything from one file with defaults; the
// positional form (`<manifest> <coworkerd-threaded> <http> <binding-rpc> <source>
// [server-config]`) works as well. Both resolve to a Launch.
struct Launch {
  std::string form;              // "serve" or "positional"
  fs::path configFile;           // empty: the positional form without a configuration file
  fs::path stackDirectory, manifestPath;
  std::string listenAddress;
  std::string ignoredBindingAddress, ignoredSourceAddress;  // positional, unused
  bool experimentalNaiveLease = false;
  ServerConfig config;
};

constexpr const char* USAGE =
    "usage: coworkerd --config FILE\n"
    "       coworkerd check --config FILE  (the node's self-check: the configuration, the object store, the sandbox)\n"
    "       coworkerd check storage ENDPOINT BUCKET  (the object store's self-check)\n"
    "       coworkerd check host [MiB]  (fresh-memory first touches and virtio balloon features)\n"
    "       coworkerd --version\n"
    "       coworkerd <manifest> <coworkerd-threaded> <http-address> <binding-rpc-address> <source-address> [server-config]"
    "  (the regressions' form)\n";

Launch serveLaunch(const std::vector<std::string>& args, bool naive) {
  Launch launch;
  launch.form = "serve";
  launch.experimentalNaiveLease = naive;
  for (size_t i = 0; i < args.size(); ++i) {
    if (args[i] == "--config" && i + 1 < args.size()) launch.configFile = args[++i];
    else if (args[i].starts_with("--config=")) launch.configFile = args[i].substr(9);
    else KJ_FAIL_REQUIRE("unknown argument; usage: coworkerd --config FILE", args[i].c_str());
  }
  KJ_REQUIRE(!launch.configFile.empty(), "serve requires --config FILE");
  launch.configFile = fs::absolute(launch.configFile);
  auto& c = launch.config = ServerConfig::load(launch.configFile);
  coworkerd::checkNodeLeaseMargin(c.membership);
  KJ_REQUIRE(c.serverIdGiven, "the configuration needs a nodeId");
  launch.stackDirectory = fs::absolute(c.stackDirectory.empty() ? "/var/lib/coworkerd" : c.stackDirectory).lexically_normal();
  launch.manifestPath = launch.stackDirectory / "workers" / "manifest.json";
  launch.listenAddress = c.listenAddress.empty() ? "0.0.0.0:8930" : c.listenAddress;
  if (c.peerListenAddress.empty()) c.peerListenAddress = "0.0.0.0:8934";
  KJ_REQUIRE(c.desiredState.backend == "objectStore" && !c.desiredState.objectStore.endpoint.empty(),
      "serve reads the desired state from the object store: set storage.endpoint (the storage block)");
  KJ_REQUIRE(c.membership.backend == "objectStore",
      "serve keeps the members, the suspects and the usage on the object store: membership.backend objectStore (the default "
      "with the storage block)");
  if (c.membership.advertisedAddress.empty()) {
    // What the other Servers dial: this host's name and the peer listener's port.
    char name[256] = {};
    KJ_REQUIRE(gethostname(name, sizeof(name) - 1) == 0 && name[0], "cannot read the host name; set advertisedAddress");
    c.membership.advertisedAddress = std::string(name) + c.peerListenAddress.substr(c.peerListenAddress.rfind(':'));
  }
  if (c.cacheFollowsStack || (c.desiredState.cache.directory.empty() && !c.desiredState.objectStore.endpoint.empty()))
    c.desiredState.cache.directory = launch.stackDirectory / "cache";
  return launch;
}

Launch positionalLaunch(const std::vector<std::string>& args, bool naive) {
  KJ_REQUIRE(args.size() == 5 || args.size() == 6, USAGE);
  Launch launch;
  launch.form = "positional";
  launch.experimentalNaiveLease = naive;
  launch.manifestPath = args[0];
  launch.listenAddress = args[2];
  launch.ignoredBindingAddress = args[3];
  launch.ignoredSourceAddress = args[4];
  if (args.size() == 6) launch.configFile = args[5];
  launch.config = ServerConfig::load(launch.configFile);
  if (launch.config.processPool.threadedExecutable.empty()) {
    launch.config.processPool.threadedExecutable = args[1];
  }
  coworkerd::checkNodeLeaseMargin(launch.config.membership);
  KJ_REQUIRE(!launch.config.servePathsGiven(),
      "stackDirectory and listenAddress are for `serve`; the positional form takes them as arguments");
  // <stack>/workers/manifest.json -> <stack>.
  launch.stackDirectory = fs::absolute(launch.manifestPath).parent_path().parent_path();
  if (launch.config.cacheFollowsStack) launch.config.desiredState.cache.directory = launch.stackDirectory / "cache";
  return launch;
}

fs::path makeDurableTestStack(const fs::path& fixtureStack) {
#ifdef __linux__
  std::error_code error;
  const auto state = fs::symlink_status(fixtureStack / "do", error);
  KJ_REQUIRE(state.type() == fs::file_type::not_found &&
      (!error || error == std::errc::no_such_file_or_directory),
      "durableObjects.threadedTestStorage refuses an existing Durable Object storage directory");
  auto pattern = (fs::temp_directory_path() / "coworkerd-durable-test-XXXXXX").string();
  KJ_REQUIRE(::mkdtemp(pattern.data()) != nullptr, "cannot create disposable durable test stack", strerror(errno));
  return pattern;
#else
  KJ_FAIL_REQUIRE("durableObjects.threadedTestStorage requires Linux");
#endif
}

// The process pool's own environment overrides (process-pool.c++), applied here as well so that the
// configuration a Server reports is the one it runs; the pool applies the same values again.
// The V8 sandbox of the ordinary processes (node/v8-sandbox.h), planned before the memory shares:
// the threaded binary's sandbox, this machine's memory protection keys, address space and
// vm.max_map_count lower each process's resident limit (never the process count).
// A plan that refuses ends the start.
void planOrdinarySandbox(coworkerd::ProcessPoolConfig& pool) {
  if (const char* keys = std::getenv("COWORKERD_SANDBOX_PROTECTION_KEYS")) pool.protectionKeys = keys;
  KJ_REQUIRE(pool.protectionKeys == "auto" || pool.protectionKeys == "off" || pool.protectionKeys == "required",
      "sandbox.protectionKeys must be auto, off or required", pool.protectionKeys.c_str());
  if (pool.count + pool.quarantineProcesses + pool.durableProcesses == 0) return;
  auto plan = coworkerd::planV8Sandbox(pool.protectionKeys, coworkerd::probeSandboxBuild(pool.threadedExecutable),
      coworkerd::probeProtectionKeys(), coworkerd::probeMachine(), pool.threadedResidentLimit,
      pool.count + pool.durableProcesses);
  // Only for the fill-until-failure cell: a per-process limit above what the address space holds,
  // so that a process fills until V8's own group creation refuses (the second line).
  if (const char* test = std::getenv("COWORKERD_SANDBOX_RESIDENT_LIMIT_FOR_TEST"); test != nullptr && plan.refusal.empty()) {
    coworkerd::limitPerProcess(plan, static_cast<uint32_t>(environmentUnsigned("COWORKERD_SANDBOX_RESIDENT_LIMIT_FOR_TEST", 0, 1840)));
  }
  pool.sandboxPlanJson = plan.json();
  pool.sandboxWarning = plan.warning;
  KJ_REQUIRE(plan.refusal.empty(), plan.refusal.c_str());
  // The configured process count holds; only each process's resident limit is lowered.
  pool.threadedResidentLimit = plan.residentLimit;
  if (plan.perProcessLimit != 0) pool.sandboxResidentLimit = plan.perProcessLimit;
  // A Wasm memory reserves its maximum in the 4 GiB buffer half of the isolate's sandbox.
  if (plan.mode == "guard-regions") pool.sandboxWasmCapMiB = 1024;
}

uint64_t nodeHardDescriptorLimit(rlim_t inherited) {
  auto hard = inherited == RLIM_INFINITY ? UINT64_MAX : uint64_t(inherited);
#ifdef __APPLE__
  int maxFilesPerProcess;
  size_t size = sizeof(maxFilesPerProcess);
  KJ_SYSCALL(sysctlbyname("kern.maxfilesperproc", &maxFilesPerProcess, &size, nullptr, 0));
  KJ_REQUIRE(maxFilesPerProcess > 0, "invalid kern.maxfilesperproc", maxFilesPerProcess);
  hard = std::min(hard, static_cast<uint64_t>(maxFilesPerProcess));
#endif
  return hard;
}

void applyProcessPoolEnvironment(ServerConfig& config) {
  auto& pool = config.processPool;
  pool.threadedExecutable = fs::absolute(pool.threadedExecutable.empty()
      ? executableDirectory() / "coworkerd-threaded" : fs::path(pool.threadedExecutable)).lexically_normal().string();
  const auto memoryBudgetBytes = config.memoryBudgetBytes;
  pool.cpuLimitMs = static_cast<uint32_t>(environmentUnsigned("COWORKERD_CPU_LIMIT_MS", pool.cpuLimitMs, UINT32_MAX));
  pool.memoryLimitMiB = static_cast<uint32_t>(environmentUnsigned("COWORKERD_MEMORY_LIMIT_MIB", pool.memoryLimitMiB, UINT32_MAX));
  pool.quarantineProcesses = static_cast<uint32_t>(environmentUnsigned("COWORKERD_QUARANTINE_PROCESSES", pool.quarantineProcesses, 256));
  pool.durableProcesses = static_cast<uint32_t>(environmentUnsigned("COWORKERD_DURABLE_PROCESSES", pool.durableProcesses, 64));
  // Positional fixtures using file membership cannot own persistent shards.
  if (config.membership.backend == "file" && !pool.threadedDurableTestStorage) pool.durableProcesses = 0;
  KJ_REQUIRE(!pool.threadedDurableTestStorage || pool.durableProcesses > 0,
      "disposable durable storage requires a durable process");
#ifndef __linux__
  KJ_REQUIRE(pool.durableProcesses == 0, "durable processes require Linux");
#endif
  KJ_REQUIRE(pool.count + pool.quarantineProcesses == 0 || pool.cpuLimitMs <= 300000,
      "ordinary cpuLimitMs is at most 300000 milliseconds");
  pool.threadedResidentLimit = static_cast<uint32_t>(environmentUnsigned("COWORKERD_THREADED_RESIDENT_LIMIT", pool.threadedResidentLimit, 1840));
  pool.ordinaryCopyLingerMs = static_cast<uint32_t>(environmentUnsigned(
      "COWORKERD_ORDINARY_COPY_LINGER_MS", pool.ordinaryCopyLingerMs, UINT32_MAX));
  pool.threadedMemoryBytes = environmentUnsigned("COWORKERD_THREADED_MEMORY_BYTES", pool.threadedMemoryBytes, UINT64_MAX);
  planOrdinarySandbox(pool);
  const auto [nodeBytes, memorySource] = coworkerd::MemoryWatermark::nodeMemory(config.memoryBudgetBytes);
  const auto generations = uint64_t(pool.count) + pool.quarantineProcesses + pool.durableProcesses + 1;
  const auto memoryShare = (nodeBytes - nodeBytes / 5) / generations;
  if (pool.threadedMemoryBytes == 0) pool.threadedMemoryBytes = memoryShare;
  KJ_REQUIRE((pool.count + pool.quarantineProcesses + pool.durableProcesses == 0) ||
      (pool.threadedMemoryBytes > 0 && pool.threadedMemoryBytes <= memoryShare),
      "native process memory budget exceeds its node share", memorySource.c_str());
  const auto ordinaryProcesses = uint64_t(pool.count) + pool.quarantineProcesses;
  const auto nativeGenerations = ordinaryProcesses == 0 ? 0 : ordinaryProcesses + 1;
  if (nativeGenerations != 0 || pool.durableProcesses != 0) {
    const auto durableGenerations = pool.durableProcesses == 0 ? 0 : uint64_t(pool.durableProcesses) + 1;
    auto fixedThreads = 32 + nativeGenerations * 27 + durableGenerations * 32;
    uint64_t uidThreads = 0;
#ifdef __linux__
    // RLIMIT_NPROC counts every existing thread of the real UID, including
    // this node and unrelated processes, rather than just our child pool.
    for (const auto& entry: fs::directory_iterator("/proc")) {
      auto name = entry.path().filename().string();
      if (name.empty() || !std::all_of(name.begin(), name.end(), [](unsigned char c) { return std::isdigit(c); })) continue;
      std::ifstream status(entry.path() / "status");
      uint64_t uid = UINT64_MAX, threads = 0; std::string line;
      while (std::getline(status, line)) {
        if (line.starts_with("Uid:")) std::istringstream(line.substr(4)) >> uid;
        else if (line.starts_with("Threads:")) std::istringstream(line.substr(8)) >> threads;
      }
      if (uid == getuid()) uidThreads += threads;
    }
#endif
    rlimit processLimit;
    KJ_SYSCALL(getrlimit(RLIMIT_NPROC, &processLimit));
    const auto uidHeadroom = processLimit.rlim_max == RLIM_INFINITY ? UINT64_MAX :
        coworkerd::remainingBudget(uint64_t(processLimit.rlim_max), uidThreads);
    uint64_t cgroupHeadroom = UINT64_MAX;
#ifdef __linux__
    auto cgroup = fs::path("/sys/fs/cgroup");
    std::ifstream membership("/proc/self/cgroup"); std::string member;
    while (std::getline(membership, member)) if (member.starts_with("0::") && member.substr(3) != "/") {
      auto candidate = cgroup / member.substr(4);
      if (fs::exists(candidate / "pids.max")) cgroup = candidate;
    }
    for (auto directory = cgroup; !directory.empty() && directory.string().starts_with("/sys/fs/cgroup"); directory = directory.parent_path()) {
      std::ifstream maximumFile(directory / "pids.max"), currentFile(directory / "pids.current");
      std::string maximum; uint64_t current = 0;
      if (maximumFile >> maximum && maximum != "max" && currentFile >> current) {
        uint64_t bound = 0; auto parsed = std::from_chars(maximum.data(), maximum.data()+maximum.size(), bound);
        KJ_REQUIRE(parsed.ec == std::errc() && parsed.ptr == maximum.data()+maximum.size(),
            "invalid cgroup task limit", maximum.c_str());
        cgroupHeadroom = std::min(cgroupHeadroom, coworkerd::remainingBudget(bound, current));
      }
    }
#endif
    const auto taskHeadroom = std::min(uidHeadroom, cgroupHeadroom);
    if (durableGenerations != 0) {
      const auto homeTasks = coworkerd::remainingBudget(taskHeadroom, fixedThreads) /
          (nativeGenerations + durableGenerations);
      const auto plan = coworkerd::planDurableHomes(
          pool.threadedMemoryBytes, pool.durableMaxHomes, homeTasks);
      KJ_REQUIRE(plan.ceiling > 0, "insufficient host task capacity for one home per durable generation");
      pool.durableMaxHomes = plan.ceiling;
      fixedThreads += durableGenerations * plan.threadsPerGeneration;
    }
    const auto threadsRequired = fixedThreads;
    KJ_REQUIRE(threadsRequired <= uidHeadroom, "insufficient host thread hard limit",
        threadsRequired, uidThreads, processLimit.rlim_max);
    KJ_REQUIRE(threadsRequired <= cgroupHeadroom, "insufficient cgroup thread headroom",
        threadsRequired, cgroupHeadroom);
    const auto uidRequired = uidThreads + threadsRequired;
    if (processLimit.rlim_cur < uidRequired) {
      processLimit.rlim_cur = uidRequired;
      KJ_SYSCALL(setrlimit(RLIMIT_NPROC, &processLimit), "cannot set thread soft limit", uidRequired);
    }
  }
  if (nativeGenerations != 0) {
    constexpr uint64_t minimumMemory = 72ull << 20;
    KJ_REQUIRE(coworkerd::ordinaryProcessRssAdmissionLine(pool.threadedMemoryBytes) > minimumMemory,
        "native process memory budget leaves no room for a Worker", minimumMemory, pool.threadedMemoryBytes);
  }
  for (auto [name, field] : {std::pair{"COWORKERD_IDLE_EVICT_MS", &pool.idleEvictMs},
                             std::pair{"COWORKERD_ROTATION_DRAIN_TIMEOUT_MS", &pool.rotationDrainTimeoutMs},
                             std::pair{"COWORKERD_ROTATION_TERM_GRACE_MS", &pool.rotationTermGraceMs},
                             std::pair{"COWORKERD_ROTATION_BINARY_CHECK_MS", &pool.rotationBinaryCheckMs},
                             std::pair{"COWORKERD_ROTATION_RETRY_MS", &pool.rotationRetryMs}})
    *field = static_cast<uint32_t>(environmentUnsigned(name, *field, UINT32_MAX));
  if (const char* mode = std::getenv("COWORKERD_SANDBOX_MODE")) pool.sandboxMode = mode;
  if (const char* mode = std::getenv("COWORKERD_SANDBOX_SYSCALLS")) pool.syscallsMode = mode;
  if (const char* path = std::getenv("COWORKERD_SANDBOX_ALLOWLIST")) pool.allowlistPath = path;
  if (const char* mode = std::getenv("COWORKERD_SANDBOX_SYSCALLS_STEADY")) pool.steadySyscallsMode = mode;
  if (const char* path = std::getenv("COWORKERD_SANDBOX_STEADY_ALLOWLIST")) pool.steadyAllowlistPath = path;
  // The launcher beside this executable, as workerd is in a release.
  // A limit the configuration cannot name (common/config.c++ refuses 0 there): the environment may still turn one
  // off, and then the node has no culprit to name and no suspect to quarantine. Said once, at startup.
  if (pool.cpuLimitMs == 0 || pool.memoryLimitMiB == 0) {
    std::cout << "[server] {\"event\":\"limits\",\"cpuLimitMs\":" << pool.cpuLimitMs << ",\"memoryLimitMiB\":" << pool.memoryLimitMiB
              << ",\"warning\":\"a limit of 0 comes from the environment (COWORKERD_CPU_LIMIT_MS, COWORKERD_MEMORY_LIMIT_MIB): "
                 "no culprit is named for it and no tenant goes to the quarantine processes\"}" << std::endl;
  }
  if (pool.launcherPath.empty()) pool.launcherPath = (executableDirectory() / "coworkerd-launcher").string();
  // The system call allowlist of this build, beside the Server as the release package has it.
  if (pool.allowlistPath.empty()) pool.allowlistPath = (executableDirectory() / "coworkerd-syscalls-startup.txt").string();
  // The steady-state table of the same build, beside it as well.
  if (pool.steadyAllowlistPath.empty()) pool.steadyAllowlistPath = (executableDirectory() / "coworkerd-syscalls-steady.txt").string();
  pool.validate();
}

class PeerSessionFenceServer final: public rpc::PeerSessionFence::Server {
public:
  PeerSessionFenceServer(coworkerd::PeerAuth& peerAuth, std::string keyTag, kj::ForkedPromise<void> retired)
      : peerAuth(peerAuth), keyTag(std::move(keyTag)), retired(kj::mv(retired)) {}
  kj::Promise<void> waitRetired(WaitRetiredContext) override {
    co_await retired.addBranch();
    peerAuth.sessionRetired(keyTag);
  }
private:
  coworkerd::PeerAuth& peerAuth;
  std::string keyTag;
  kj::ForkedPromise<void> retired;
};

class PeerExecutionControlServer final: public rpc::PeerExecutionControl::Server {
public:
  PeerExecutionControlServer(ServerCore& server, const kj::HttpHeaderTable& headers,
      capnp::HttpOverCapnpFactory& factory, std::shared_ptr<AdmissionSlot> slot,
      std::string treeId, std::string parentInvocationId, std::string targetKey, bool ingressRoot,
      std::unique_ptr<coworkerd::NativeExecutionByteCredit> memory)
      : memory(std::move(memory)), server(server), headers(headers), factory(factory),
        slot(std::move(slot)), treeId(std::move(treeId)),
        parentInvocationId(std::move(parentInvocationId)), targetKey(std::move(targetKey)),
        ingressRoot(ingressRoot) {}

  ~PeerExecutionControlServer() noexcept(false) {
    server.drainExecutionReports();
  }

  kj::Promise<void> finishHttp(FinishHttpContext) override {
    server.drainExecutionReports();
    slot.reset();
    return kj::READY_NOW;
  }

  kj::Promise<void> cancelBeforeOpen(CancelBeforeOpenContext context) override {
    auto currentSlot = std::move(slot);
    if (currentSlot) {
      currentSlot->notExecuted = true;
      currentSlot->rejectionCode = "LEASE_EXPIRED";
      currentSlot->rejectionReason = "the direct caller is gone";
      currentSlot->decide(false);
    }
    server.drainExecutionReports();
    server.rejectExpiredLease("the direct caller is gone");
    auto refusal = server.refusal("LEASE_EXPIRED", "the direct caller is gone", 410, ingressRoot);
    server.observeRefusal(refusal, ingressRoot ? "peerIngress" : "peerBinding");
    std::cout << "[refusal] {\"treeId\":\"" << treeId << "\",\"parentInvocationId\":\""
              << parentInvocationId << "\",\"target\":\"" << targetKey
              << "\",\"source\":\"" << (ingressRoot ? "peerIngress" : "peerBinding")
              << "\",\"nodeId\":\"" << server.placementConfig().serverId << "\",\"observedAtUnixMs\":"
              << wallTimeMsForTest() << ",\"failure\":" << refusal.json() << "}" << std::endl;
    writeRejection(context.getResults().initRejection(), refusal);
    return kj::READY_NOW;
  }

  kj::Promise<void> watchExit(WatchExitContext) override {
    KJ_REQUIRE(!watchStarted && slot != nullptr, "peer execution exit watch already consumed");
    watchStarted = true;
    return slot->process->onExit();
  }

  kj::Promise<void> openFailure(OpenFailureContext context) override {
    auto currentSlot = slot;
    KJ_REQUIRE(currentSlot != nullptr, "peer execution slot already finished");
    server.drainExecutionReports();
    auto input = context.getParams();
    auto error = coworkerd::tagRpcError(
        kj::Exception(failureType(input.getType()), __FILE__, __LINE__, kj::str(boundedDetail(input.getDetail()).c_str())),
        boundedCode(input.getCode()).c_str());
    try { co_await currentSlot->process->rejectAfterCrash(error.clone()); }
    catch (const kj::Exception&) {}
    server.drainExecutionReports();
    auto refusal = server.ordinaryOpenFailure(*currentSlot, error);
    server.observeRefusal(refusal, ingressRoot ? "peerIngress" : "peerBinding");
    std::cout << "[refusal] {\"treeId\":\"" << treeId << "\",\"parentInvocationId\":\""
              << parentInvocationId << "\",\"target\":\"" << targetKey
              << "\",\"source\":\"" << (ingressRoot ? "peerIngress" : "peerBinding")
              << "\",\"nodeId\":\"" << server.placementConfig().serverId << "\",\"observedAtUnixMs\":"
              << wallTimeMsForTest() << ",\"failure\":" << refusal.json() << "}" << std::endl;
    writeRejection(context.getResults().initRejection(), refusal);
  }

  kj::Promise<void> runtimeFailure(RuntimeFailureContext context) override {
    auto currentSlot = slot;
    KJ_REQUIRE(currentSlot != nullptr, "peer execution slot already finished");
    server.drainExecutionReports();
    auto input = context.getParams();
    const auto status = input.getResponseStatus();
    KJ_REQUIRE(status == 0 || (status >= 100 && status <= 599), "invalid peer response status");
    auto detail = boundedDetail(input.getDetail());
    auto error = coworkerd::tagRpcError(
        kj::Exception(failureType(input.getType()), __FILE__, __LINE__, kj::str(detail.c_str())),
        boundedCode(input.getCode()).c_str());
    try { co_await currentSlot->process->rejectAfterCrash(error.clone()); }
    catch (const kj::Exception&) {}
    server.drainExecutionReports();
    auto code = limitCode(*currentSlot);
    if (status != 0) {
      currentSlot->report(status, code);
      co_return;
    }
    auto result = executionFailureResponse(std::move(code), rpcFailureCode(error), detail,
        currentSlot->threadedSql, currentSlot->outboundPolicy);
    currentSlot->report(result.status, result.code);
    context.getResults().setHttp(factory.kjToCapnp(kj::heap<LeaseRejectionHttpService>(
        headers, result.status, statusText(result.status), rejectionJson(result.code, result.reason, 0))));
  }

private:
  static kj::Exception::Type failureType(rpc::IngressExecutionControl::FailureType type) {
    switch (type) {
      case rpc::IngressExecutionControl::FailureType::FAILED: return kj::Exception::Type::FAILED;
      case rpc::IngressExecutionControl::FailureType::OVERLOADED: return kj::Exception::Type::OVERLOADED;
      case rpc::IngressExecutionControl::FailureType::DISCONNECTED: return kj::Exception::Type::DISCONNECTED;
      case rpc::IngressExecutionControl::FailureType::UNIMPLEMENTED: return kj::Exception::Type::UNIMPLEMENTED;
    }
    KJ_FAIL_REQUIRE("unknown peer execution failure type");
  }
  static std::string boundedCode(kj::StringPtr code) {
    KJ_REQUIRE(code.size() <= 128, "peer failure code exceeds metadata limit");
    return std::string(code.cStr(), code.size());
  }
  static std::string boundedDetail(kj::StringPtr text) {
    if (text.size() > coworkerd::INGRESS_FAILURE_BYTES) return "execution failure detail exceeded metadata limit";
    return std::string(text.cStr(), text.size());
  }
  static std::string limitCode(const AdmissionSlot& currentSlot) {
    if (currentSlot.process->processMemoryPressure()) return "PROCESS_MEMORY_PRESSURE";
    if (currentSlot.process->memoryLimitExceeded()) return "MEMORY_LIMIT_EXCEEDED";
    if (currentSlot.process->cpuLimitExceeded()) return "CPU_LIMIT_EXCEEDED";
    return {};
  }

  std::unique_ptr<coworkerd::NativeExecutionByteCredit> memory;
  ServerCore& server;
  const kj::HttpHeaderTable& headers;
  capnp::HttpOverCapnpFactory& factory;
  std::shared_ptr<AdmissionSlot> slot;
  std::string treeId, parentInvocationId, targetKey;
  bool ingressRoot = false;
  bool watchStarted = false;
};

class PeerControlServer final: public rpc::PeerControl::Server {
public:
  PeerControlServer(ServerCore& server, PeerForwarder& peerForwarder, DurableDispatch& durable,
      coworkerd::DurableLogPort& logPort, capnp::HttpOverCapnpFactory& factory,
      const kj::HttpHeaderTable& headerTable, coworkerd::PeerAuth& peerAuth,
      kj::HttpService& managementService, std::shared_ptr<coworkerd::PeerInvocationMailbox> mailbox,
      std::shared_ptr<coworkerd::SelectedIngressMailbox> peerObjectMailbox,
      std::shared_ptr<coworkerd::PeerCallerLeaseControl> peerCallerLeases,
      std::shared_ptr<coworkerd::NativeExecutionByteBudget> memory)
      : server(server), peerForwarder(peerForwarder), durable(durable), logPort(logPort),
        factory(factory), headerTable(headerTable), peerAuth(peerAuth),
        managementService(managementService), mailbox(std::move(mailbox)),
        peerObjectMailbox(std::move(peerObjectMailbox)), peerCallerLeases(std::move(peerCallerLeases)),
        memory(std::move(memory)) {}

  kj::Promise<void> signConnect(SignConnectContext context) override {
    auto params = context.getParams();
    kj::HttpHeaders headers(headerTable);
    auto challenge = peerAuth.signConnect(headers, params.getTargetServerId().cStr(), params.getCapabilities());
    auto results = context.getResults();
    results.setSigningGeneration(peerAuth.signingGeneration());
    auto outChallenge = results.initChallenge();
    outChallenge.setKeyTag(challenge.keyTag.c_str());
    outChallenge.setTarget(challenge.target.c_str());
    outChallenge.setNonce(challenge.nonce.c_str());
    std::vector<std::pair<std::string, std::string>> pairs;
    headers.forEach([&](kj::StringPtr name, kj::StringPtr value) {
      pairs.emplace_back(std::string(name.cStr(), name.size()), std::string(value.cStr(), value.size()));
    });
    auto list = results.initHeaders(pairs.size());
    for (size_t i = 0; i < pairs.size(); ++i) {
      list[i].setName(pairs[i].first.c_str());
      list[i].setValue(pairs[i].second.c_str());
    }
    return kj::READY_NOW;
  }

  kj::Promise<void> verifyConnectResponse(VerifyConnectResponseContext context) override {
    auto params = context.getParams();
    auto inChallenge = params.getChallenge();
    coworkerd::PeerAuth::ConnectChallenge challenge{
        inChallenge.getKeyTag().cStr(), inChallenge.getTarget().cStr(), inChallenge.getNonce().cStr()};
    kj::HttpHeaders headers(headerTable);
    for (auto header : params.getHeaders()) {
      headers.addPtrPtr(header.getName().cStr(), header.getValue().cStr());
    }
    const auto bits = peerAuth.verifyConnectCapabilities(
        headers, challenge, coworkerd::PeerAuth::ConnectDirection::RESPONSE);
    context.getResults().setCapabilities(bits);
    return kj::READY_NOW;
  }

  kj::Promise<void> authorizeConnect(AuthorizeConnectContext context) override {
    auto params = context.getParams();
    const auto host = params.getHost();
    KJ_REQUIRE(host == "coworkerd-peer", "invalid peer Cap'n Proto CONNECT host");
    kj::HttpHeaders headers(headerTable);
    for (auto header : params.getHeaders()) {
      headers.addPtrPtr(header.getName().cStr(), header.getValue().cStr());
    }
    auto verdict = peerAuth.verify(headers, "CONNECT", host);
    auto results = context.getResults();
    if (!verdict.refusal.empty()) {
      peerAuth.refused("peer", "CONNECT", verdict);
      results.setStatus(401);
      return kj::READY_NOW;
    }
    if (headerValue(headers, "x-coworkerd-peer-protocol") != "2") {
      results.setStatus(409);
      return kj::READY_NOW;
    }
    kj::HttpHeaders accepted(headerTable);
    accepted.addPtrPtr("X-Coworkerd-Tail-Owner", "1");
    accepted.addPtrPtr("X-Coworkerd-Peer-Protocol", "2");
    const auto local = peerForwarder.localPeerCapabilities();
    const auto remote = peerAuth.verifyConnectCapabilities(
        headers, verdict.connect, coworkerd::PeerAuth::ConnectDirection::REQUEST);
    peerAuth.addConnectCapabilities(accepted, verdict.connect, coworkerd::PeerAuth::ConnectDirection::RESPONSE, local);

    results.setStatus(200);
    results.setAuthenticated(!verdict.keyTag.empty());
    results.setCapabilities(local & remote);
    std::vector<std::pair<std::string, std::string>> pairs;
    accepted.forEach([&](kj::StringPtr name, kj::StringPtr value) {
      pairs.emplace_back(std::string(name.cStr(), name.size()), std::string(value.cStr(), value.size()));
    });
    auto list = results.initResponseHeaders(pairs.size());
    for (size_t i = 0; i < pairs.size(); ++i) {
      list[i].setName(pairs[i].first.c_str());
      list[i].setValue(pairs[i].second.c_str());
    }
    if (!verdict.keyTag.empty()) {
      // Register the retirement watcher synchronously BEFORE replying so key
      // retirement while the handshake answer is in transit still closes the session.
      auto retired = peerAuth.retired(verdict.keyTag).fork();
      results.setFence(kj::heap<PeerSessionFenceServer>(peerAuth, verdict.keyTag, kj::mv(retired)));
    }
    return kj::READY_NOW;
  }

  kj::Promise<void> managementHttp(ManagementHttpContext context) override {
    context.getResults().setHttp(factory.kjToCapnp(
        kj::Own<kj::HttpService>(&managementService, kj::NullDisposer::instance)));
    return kj::READY_NOW;
  }

  kj::Promise<void> legacyPeer(LegacyPeerContext context) override {
    auto params = context.getParams();
    auto liveness = std::make_shared<coworkerd::PeerReceiveLiveness>(peerForwarder.livenessClock());
    context.getResults().setPeer(kj::heap<PeerBootstrap>(
        server, peerForwarder, durable, logPort, factory, headerTable,
        std::move(liveness), params.getAuthenticated(), params.getCapabilities()));
    return kj::READY_NOW;
  }

  kj::Promise<void> preparePeerObject(PreparePeerObjectContext context) override {
    auto params = context.getParams();
    auto selected = peerObjectMailbox->take(params.getTicket());
    KJ_REQUIRE(selected != nullptr && selected->grantReturn->isWaiting() && params.hasTransport(),
        "peer object preparation cancelled before admission");
    auto transport = params.getTransport();
    const bool hasCallerLease = selected->callerLease != nullptr || params.getInvocation().hasCallerLease();
    auto opener = coworkerd::newControlIngressAttemptOpener(kj::cp(transport), selected, factory, memory,
        hasCallerLease);
    std::shared_ptr<coworkerd::RequestLease> callerLease;
    if (selected->callerLease) {
      KJ_REQUIRE(peerCallerLeases != nullptr, "peer caller lease control is required");
      callerLease = peerCallerLeases->attach(selected->callerLease);
    }
    bool nativeOpened = false;
    auto localOpen = [&](ServerCore::RootPreparation preparation, std::shared_ptr<AdmissionSlot> slot)
        -> kj::Promise<OpenEvent> {
      auto grant = server.releaseBindingExecution(preparation);
      if (!grant) {
        server.observePeerLegacyFallback();
        co_return server.startExecutionPreparation(kj::mv(preparation));
      }
      auto policy = kj::heap<LocalBindingExecutionPolicy>(server, headerTable, slot, slot->process->workerId, selected->attempts);
      kj::Maybe<kj::Exception> failure;
      try { co_await opener->open({std::move(*grant), kj::mv(policy)}); }
      catch (const kj::Exception& error) { failure = error.clone(); }
      server.drainExecutionReports();
      KJ_IF_SOME(error, failure) {
        try { co_await slot->process->rejectAfterCrash(error.clone()); }
        catch (const kj::Exception&) {}
        server.drainExecutionReports();
        if (slot->process->preExecutionRefusal != coworkerd::PreExecutionRefusal::NONE)
          co_return OpenEvent{nullptr, kj::READY_NOW, slot->process->preExecutionRefusal};
        co_return co_await kj::Promise<OpenEvent>(error.clone());
      }
      nativeOpened = true;
      server.observePeerLoopGrant();
      co_return OpenEvent{nullptr, kj::READY_NOW};
    };
    auto received = co_await receivePeerObject(server, durable, params.getInvocation(),
        params.getReceivedAtMonotonicMs(), params.getAuthenticated(), params.getCapabilities(),
        {params.getCallerClosing(), params.getCallerAbandoned(), params.getCallerDeadlineNanos()},
        localOpen, std::move(callerLease));
    context.releaseParams();
    if (received.refusal) {
      writeRefusal(context.initResults().initResult(), *received.refusal);
      co_return;
    }
    // Retain the normal deferred-open boundary. CONTROL admits once, and
    // waits for the dispatcher operation without carrying that operation.
    co_await transport.awaitObjectDispatchRequest().send();
    auto opened = co_await received.open();
    if (nativeOpened) context.initResults().initResult().setAccepted(nullptr);
    else context.initResults().initResult().setAccepted(kj::heap<DeferredObjectDispatcher>(kj::mv(opened)));
  }

  kj::Promise<void> preparePeerInvocation(PreparePeerInvocationContext context) override {
    using Outcome = rpc::PeerControl::PeerPreparationOutcome;
    auto req = mailbox->take(context.getParams().getTicket());
    KJ_REQUIRE(req != nullptr, "peer invocation request cancelled or already consumed");
    auto results = context.getResults();

    auto pins = std::make_shared<VersionPins>();
    KJ_REQUIRE(!req->pins.empty() && req->pins.size() <= coworkerd::MAX_DEPLOYMENT_CLOSURE,
        "invalid remote version pin count");
    for (const auto& value : req->pins) {
      KJ_REQUIRE(coworkerd::workerFullName(value.workerId) && safeName(value.versionId) &&
          validSha256(value.contentHash) && validSha256(value.definitionHash), "invalid remote version pin");
      KJ_REQUIRE(pins->emplace(value.workerId, value).second, "duplicate remote version pin");
    }
    RemoteInvocationData invocation{
        req->workerId,
        req->versionId,
        req->contentHash,
        req->treeId,
        req->parentInvocationId,
        req->expiresAtMonotonicMs,
        req->depth,
        req->placementHops,
        req->alreadyPlaced,
        req->originServerId,
        req->callSequence,
        req->orderSequence,
        pins,
        req->definitionHash,
        req->ingressRoot,
        req->ingressServerId,
        req->entrypoint,
        {},
        req->preferIdle,
        {},
        req->webSocketUpgrade,
    };
    if (req->callerLease) {
      KJ_REQUIRE(peerCallerLeases != nullptr, "peer caller lease control is required");
      invocation.requestLease = peerCallerLeases->attach(req->callerLease);
    } else if (context.getParams().hasCallerLease()) {
      invocation.requestLease = watchCallerLease(server.clock(), context.getParams().getCallerLease(), req->callerLeaseState);
    }

    auto reject = [&](InvocationRejection refusal) {
      server.observeRefusal(refusal, req->ingressRoot ? "peerIngress" : "peerBinding");
      std::cout << "[refusal] {\"treeId\":\"" << req->treeId << "\",\"parentInvocationId\":\""
                << req->parentInvocationId << "\",\"target\":\"" << req->workerId << "@" << req->versionId
                << "\",\"source\":\"" << (req->ingressRoot ? "peerIngress" : "peerBinding")
                << "\",\"nodeId\":\"" << server.placementConfig().serverId << "\",\"observedAtUnixMs\":"
                << wallTimeMsForTest() << ",\"failure\":" << refusal.json() << "}" << std::endl;
      results.setOutcome(Outcome::REJECTED);
      writeRejection(results.initRejection(), refusal);
    };

    auto admitted = co_await admitRemoteInvocation(
        server, invocation, req->destinationEpoch, req->remainingMs, /*handleRelayHere=*/false,
        [&]() { return !req->grantReturn.isWaiting() || requestLeaseEnded(invocation.requestLease); });
    if (admitted.outcome == RemoteInvocationAdmission::Outcome::REJECTED) {
      reject(*admitted.rejection);
      co_return;
    }
    if (admitted.outcome == RemoteInvocationAdmission::Outcome::NEEDS_RELAY) {
      server.observePeerLegacyFallback();
      results.setOutcome(Outcome::LEGACY);
      co_return;
    }

    auto slot = std::move(admitted.slot);
    auto credit = std::make_unique<coworkerd::NativeExecutionByteCredit>(
        memory, coworkerd::NativeExecutionBytes::INGRESS, coworkerd::INGRESS_CONTROL_BYTES);
    if (!credit->isAcquired()) {
      server.observeRefusal(server.nodeResourceRefusal("node peer preparation memory", req->ingressRoot),
          req->ingressRoot ? "peerIngress" : "peerBinding");
      results.setOutcome(Outcome::CAPACITY);
      co_return;
    }
    std::optional<rpc::IngressExecutionControl::Client> socketControl;
    if (req->webSocketUpgrade) {
      KJ_REQUIRE(req->socketReports != nullptr, "peer WebSocket preparation has no report reservation");
      socketControl = coworkerd::newIngressExecutionControl(kj::heap<LocalIngressExecutionPolicy>(
          server, headerTable, slot, nullptr, admitted.version->key(), req->socketReports, req->socketOutput),
          factory, memory);
      if (!socketControl) {
        results.setOutcome(Outcome::CAPACITY);
        co_return;
      }
    }
    try {
      auto targetKey = admitted.version->key();
      auto prepared = server.prepareForwarded(std::move(admitted.version), req->treeId, req->parentInvocationId,
          req->depth, req->expiresAtMonotonicMs, req->callSequence, req->orderSequence,
          pins, slot, req->ingressRoot, req->ingressServerId, admitted.check, invocation.requestLease, true);
      auto grant = server.releasePeerExecution(prepared);
      if (!grant) {
        // Non-transferable preparations stay on CONTROL via legacyPeer with the
        // caller's real CallerLease capability; dropping `prepared` discards its
        // untracked reservation cleanly before returning LEGACY.
        server.observePeerLegacyFallback();
        results.setOutcome(Outcome::LEGACY);
        co_return;
      }
      if (req->webSocketUpgrade) server.markSocketHandoffParent(*slot);
      auto control = rpc::PeerExecutionControl::Client(kj::heap<PeerExecutionControlServer>(
          server, headerTable, factory, slot,
          req->treeId, req->parentInvocationId, std::move(targetKey), req->ingressRoot, std::move(credit)));
      const auto published = req->grantReturn.publish(std::move(*grant));
      if (published == coworkerd::ExecutionGrantHandoff::Published::ACCEPTED) {
        server.observePeerLoopGrant();
        results.setOutcome(Outcome::NATIVE_GRANT);
        results.setControl(kj::mv(control));
        if (socketControl) results.setSocketControl(kj::mv(*socketControl));
        co_return;
      }
      if (published == coworkerd::ExecutionGrantHandoff::Published::CANCELLED) {
        slot->notExecuted = true;
        slot->rejectionCode = "LEASE_EXPIRED";
        slot->rejectionReason = "the direct caller is gone";
        slot->decide(false);
      } else if (published == coworkerd::ExecutionGrantHandoff::Published::NO_MEMORY) {
        slot->notExecuted = true;
        slot->rejectionCode = "OVERLOADED";
        slot->rejectionReason = "node peer preparation memory";
        slot->decide(false);
      }
      grant.reset();
      server.drainExecutionReports();
      switch (published) {
        case coworkerd::ExecutionGrantHandoff::Published::ACCEPTED:
          KJ_UNREACHABLE;
        case coworkerd::ExecutionGrantHandoff::Published::NO_MEMORY:
          server.observeRefusal(server.nodeResourceRefusal("node peer preparation memory", req->ingressRoot),
              req->ingressRoot ? "peerIngress" : "peerBinding");
          results.setOutcome(Outcome::CAPACITY);
          co_return;
        case coworkerd::ExecutionGrantHandoff::Published::CANCELLED:
          server.rejectExpiredLease("the direct caller is gone");
          reject(server.refusal("LEASE_EXPIRED", "the direct caller is gone", 410, req->ingressRoot));
          co_return;
        case coworkerd::ExecutionGrantHandoff::Published::ALREADY_SETTLED:
          KJ_FAIL_REQUIRE("peer execution grant was already published or consumed");
      }
    } catch (const ProcessUnavailable& error) {
      reject(server.processRefusal(error));
    } catch (const kj::Exception& error) {
      reject(server.ordinaryOpenFailure(*slot, error));
    }
  }

private:
  ServerCore& server;
  PeerForwarder& peerForwarder;
  DurableDispatch& durable;
  coworkerd::DurableLogPort& logPort;
  capnp::HttpOverCapnpFactory& factory;
  const kj::HttpHeaderTable& headerTable;
  coworkerd::PeerAuth& peerAuth;
  kj::HttpService& managementService;
  std::shared_ptr<coworkerd::PeerInvocationMailbox> mailbox;
  std::shared_ptr<coworkerd::SelectedIngressMailbox> peerObjectMailbox;
  std::shared_ptr<coworkerd::PeerCallerLeaseControl> peerCallerLeases;
  std::shared_ptr<coworkerd::NativeExecutionByteBudget> memory;
};

class ControlPeerConnectAdapter final: public kj::HttpService {
public:
  ControlPeerConnectAdapter(PeerRpcService& peerRpc, const kj::HttpHeaderTable& headerTable,
      std::unique_ptr<coworkerd::PeerInboundSessionBudget::Slot> slot)
      : peerRpc(peerRpc), headerTable(headerTable), slot(std::move(slot)) {}
  kj::Promise<void> request(kj::HttpMethod, kj::StringPtr, const kj::HttpHeaders&,
      kj::AsyncInputStream&, Response& response) override {
    return response.sendError(404, "Cap'n Proto CONNECT required", headerTable);
  }
  kj::Promise<void> connect(kj::StringPtr host, const kj::HttpHeaders& headers,
      kj::AsyncIoStream& connection, ConnectResponse& response, kj::HttpConnectSettings settings) override {
    return peerRpc.connectWithSlot(host, headers, connection, response, settings, std::move(slot));
  }
private:
  PeerRpcService& peerRpc;
  const kj::HttpHeaderTable& headerTable;
  std::unique_ptr<coworkerd::PeerInboundSessionBudget::Slot> slot;
};

kj::Promise<void> serveControlPeerHandoff(kj::LowLevelAsyncIoProvider& provider, kj::HttpServer& peerServer,
    PeerRpcService& peerRpc, const kj::HttpHeaderTable& headerTable, coworkerd::PeerHandoffSocket handoff) {
  auto headerTableHold = std::move(handoff.headerTable);
  auto stream = provider.wrapSocketFd(kj::mv(handoff.fd));
  auto credit = std::move(handoff.socketCredit);
  auto slot = std::move(handoff.inboundSlot);
  auto factory = [&](kj::HttpServer::SuspendableRequest&) -> kj::Maybe<kj::Own<kj::HttpService>> {
    return kj::heap<ControlPeerConnectAdapter>(peerRpc, headerTable, std::move(slot));
  };
  co_await peerServer.listenHttpCleanDrain(*stream, kj::mv(factory), kj::mv(handoff.suspended));
}

kj::Promise<void> drainControlPeerInbox(kj::LowLevelAsyncIoProvider& provider, kj::HttpServer& peerServer,
    PeerRpcService& peerRpc, const kj::HttpHeaderTable& headerTable,
    coworkerd::PeerSocketInbox& inbox, kj::TaskSet& tasks) {
  for (;;) {
    auto next = co_await inbox.pop();
    KJ_IF_SOME(handoff, next) {
      tasks.add(serveControlPeerHandoff(provider, peerServer, peerRpc, headerTable, std::move(handoff))
          .catch_([](kj::Exception&&) {}));
    } else {
      co_return;
    }
  }
}

// Budget the active and replacement generations, other ingress traffic, and the open WebSockets together.
void applyNodeDescriptorLimit(ServerConfig& config, unsigned forwardingLoops, uint64_t listenerDescriptors) {
  const auto& pool = config.processPool;
  const auto nativeGenerations = uint64_t(pool.count) + pool.quarantineProcesses + 1;
  const auto poolDescriptors = coworkerd::poolDescriptors(nativeGenerations, pool.durableProcesses);
  const auto listenerFixed = coworkerd::forwardingFixedDescriptors(forwardingLoops) + listenerDescriptors;
  rlimit limits;
  KJ_SYSCALL(getrlimit(RLIMIT_NOFILE, &limits));
  auto soft = limits.rlim_cur == RLIM_INFINITY ? UINT64_MAX : uint64_t(limits.rlim_cur);
  const auto hard = nodeHardDescriptorLimit(limits.rlim_max);
  soft = std::min(soft, hard);
  const uint64_t minimumOrdinaryDescriptors = pool.count + pool.quarantineProcesses;
  const auto plan = coworkerd::planIngressDescriptors(
      soft, hard, poolDescriptors + minimumOrdinaryDescriptors + listenerFixed, config.webSocketsPerNode);
  const auto fixedDescriptors = poolDescriptors + coworkerd::OTHER_INGRESS_DESCRIPTORS + listenerFixed;
  const auto minimum = fixedDescriptors + minimumOrdinaryDescriptors + coworkerd::DESCRIPTORS_PER_WEBSOCKET;
  KJ_REQUIRE(hard >= minimum, "insufficient host descriptor hard limit for a native session and ingress traffic",
      "required", minimum, "hard limit", hard);
  const auto desired = plan.softLimit;
  config.processPool.ordinaryNodeDescriptors = coworkerd::invocationSocketLimit(desired, fixedDescriptors);
  if (soft < desired) {
    limits.rlim_cur = static_cast<rlim_t>(desired);
    KJ_SYSCALL(setrlimit(RLIMIT_NOFILE, &limits), "cannot set node descriptor soft limit", desired);
  }
  config.webSocketAdmissionLimit = plan.webSockets;
  config.webSocketDescriptorLimit = plan.descriptorWebSockets;
  if (config.webSocketsPerNode > plan.webSockets) {
    std::cout << "[server] {\"event\":\"warning\",\"subject\":\"ingress-websocket-capacity\",\"requested\":" << config.webSocketsPerNode
              << ",\"effective\":" << plan.webSockets << ",\"hardDescriptorLimit\":" << hard
              << ",\"poolDescriptors\":" << poolDescriptors << '}' << std::endl;
  }
}

// The shortest text that reads back as the same double (0.05, not 0.050000000000000003).
std::string shortestNumber(double value) {
  char buffer[64];
  auto [end, error] = std::to_chars(buffer, buffer + sizeof(buffer), value);
  KJ_REQUIRE(error == std::errc(), "cannot format a number");
  return std::string(buffer, end);
}

// The configuration this Server runs with, after defaults and environment overrides, as one
// JSON object: printed at startup and shown by the state endpoint. Credentials and the token appear
// only as whether and where they are set.
std::string configurationJson(const Launch& launch, const ServerConfig& c, const LeaseConfig& lease) {
  auto q = [](const std::string& value) { return "\"" + jsonEscape(value) + "\""; };
  auto b = [](bool value) { return value ? "true" : "false"; };
  const auto& m = c.membership;
  const auto& d = c.desiredState;
  const auto retentionHours = m.backend == "objectStore"
      ? coworkerd::state::effectiveUsageRetentionHours(c.usage.retentionHours) : c.usage.retentionHours;
  const auto& o = d.objectStore;
  const auto& p = c.processPool;
  const std::string credentials = !c.storageCredentialsFile.empty() ? "file" : !o.accessKey.empty() ? "inline"
      : std::getenv("AWS_ACCESS_KEY_ID") ? "environment" : "none";
  std::ostringstream out;
  out << std::setprecision(17) << "{\"nodeId\":" << q(c.serverId) << ",\"stackDirectory\":" << q(launch.stackDirectory.string())
      << ",\"threadedExecutable\":" << q(p.threadedExecutable)
      << ",\"listenAddress\":" << q(launch.listenAddress) << ",\"peerListenAddress\":" << q(c.peerListenAddress)
      << ",\"advertisedAddress\":" << q(m.advertisedAddress)
      << ",\"membership\":{\"backend\":" << q(m.backend) << ",\"ttlSeconds\":" << m.ttlSeconds
      << ",\"requestTimeoutMs\":" << m.requestTimeoutMs << ",\"startupTimeoutMs\":" << m.startupTimeoutMs << ",\"retryMs\":" << m.retryMs
      << (m.backend == "objectStore" ? ",\"heartbeatIntervalMs\":" + std::to_string(m.heartbeatIntervalMs) + ",\"listIntervalMs\":" +
          std::to_string(m.listIntervalMs) + ",\"livenessGraceMs\":" + std::to_string(m.livenessGraceMs) + ",\"clockSkewToleranceMs\":" +
          std::to_string(m.clockSkewToleranceMs) + ",\"createSettleMs\":" + std::to_string(m.createSettleMs) : std::string())
      << "},\"desiredState\":{\"backend\":" << q(d.backend) << ",\"endpoint\":" << q(d.endpoint)
      << ",\"codeDirectory\":" << q(d.codeDirectory.string()) << ",\"requestTimeoutMs\":" << d.requestTimeoutMs
      << ",\"startupTimeoutMs\":" << d.startupTimeoutMs << ",\"retryMs\":" << d.retryMs
      << "},\"storage\":{\"backend\":" << q(o.backend) << ",\"directory\":" << q(o.directory.string()) << ",\"endpoint\":" << q(o.endpoint)
      << ",\"bucket\":" << q(o.bucket) << ",\"region\":" << q(o.region) << ",\"timeoutMs\":" << o.timeoutMs
      << ",\"credentials\":" << q(credentials) << ",\"credentialsFile\":" << q(c.storageCredentialsFile)
      << ",\"cacheDirectory\":" << q(d.cache.directory.string()) << ",\"cacheMaxBytes\":" << d.cache.maxBytes
      << ",\"prefetchConcurrency\":" << d.cache.prefetchConcurrency
      << "},\"hostCheck\":{\"intervalMs\":" << c.hostCheck.intervalMs << ",\"sampleMiB\":" << c.hostCheck.sampleMiB
      << "},\"processPool\":{\"count\":" << p.count << ",\"quarantineProcesses\":" << p.quarantineProcesses
      << ",\"inFlightLimit\":" << p.inFlightLimit
      << ",\"threadedMemoryBytes\":" << p.threadedMemoryBytes << ",\"probeIntervalMs\":" << p.probeIntervalMs
      << ",\"stuckTimeoutMs\":" << p.stuckTimeoutMs << ",\"restartBackoffMs\":" << p.restartBackoffMs << ",\"restartMaxMs\":" << p.restartMaxMs
      << ",\"watchdog\":" << b(p.watchdog) << ",\"idleEvictMs\":" << p.idleEvictMs
      << "},\"limits\":{\"cpuLimitMs\":" << p.cpuLimitMs << ",\"memoryLimitMiB\":" << p.memoryLimitMiB
      << "},\"rotation\":{\"drainTimeoutMs\":" << p.rotationDrainTimeoutMs << ",\"termGraceMs\":" << p.rotationTermGraceMs
      << ",\"binaryCheckMs\":" << p.rotationBinaryCheckMs
      << ",\"retryMs\":" << p.rotationRetryMs
      << "},\"sandbox\":{\"mode\":" << q(p.sandboxMode) << ",\"launcherPath\":" << q(p.launcherPath)
      << ",\"protectionKeys\":" << q(p.protectionKeys)
      << ",\"v8Sandbox\":" << (p.sandboxPlanJson.empty() ? std::string("null") : p.sandboxPlanJson)
      << ",\"syscalls\":{\"mode\":" << q(p.syscallsMode) << ",\"allowlistPath\":" << q(p.allowlistPath)
      << ",\"steady\":{\"mode\":" << q(p.steadySyscallsMode) << ",\"allowlistPath\":" << q(p.steadyAllowlistPath) << "}}"
      << "},\"placement\":{\"ingressPlacement\":" << b(c.ingressPlacement)
      << ",\"subcalls\":" << q(c.subcalls)
      << ",\"idleMs\":" << c.idleMs << ",\"homeProbability\":" << shortestNumber(c.homeProbability) << ",\"avoidMaxMs\":" << c.avoidMaxMs
      << ",\"rejectionAvoidMs\":" << c.rejectionAvoidMs << ",\"connectBackoffMs\":" << c.connectBackoffMs
      << ",\"initialPlacementHops\":" << unsigned(c.initialPlacementHops) << ",\"peerTimeoutMs\":" << c.peerTimeoutMs
      << ",\"staticPeers\":" << c.peers.size() << ",\"staticPlacements\":" << c.placements.size()
      << "},\"memoryBudget\":{\"budgetBytes\":" << c.memoryBudgetBytes
      << "},\"suspects\":{\"baseMs\":" << c.suspectBaseMs << ",\"maxMs\":" << c.suspectMaxMs
      << ",\"probation\":" << b(c.suspectProbation)
      << "},\"drainTimeoutMs\":" << c.drainTimeoutMs << ",\"loadCheck\":" << b(c.loadCheck)
      << ",\"ingress\":{\"webSocketsPerNode\":" << c.webSocketAdmissionLimit
      << ",\"tcpKeepalive\":{\"idleSeconds\":" << c.ingressKeepalive.idleSeconds
      << ",\"intervalSeconds\":" << c.ingressKeepalive.intervalSeconds << ",\"probes\":" << c.ingressKeepalive.probes << "}}"
      << ",\"durableObjects\":{\"processes\":" << c.processPool.durableProcesses
      << ",\"socketFrameBytesPerNode\":" << c.durableSocketFrameBytesPerNode << "}"
      << ",\"lease\":{\"mode\":" << q(lease.naive() ? "naive" : "correct") << ",\"ttlMs\":" << lease.ttlMs
      << ",\"defaultSubrequests\":" << lease.defaultSubrequests
      << "},\"logs\":{\"tenantBufferBytes\":" << c.logs.tenantBufferBytes << ",\"totalBufferBytes\":" << c.logs.totalBufferBytes
      << ",\"linesPerSecond\":" << c.logs.linesPerSecond << ",\"maxLineBytes\":" << c.logs.maxLineBytes
      << ",\"workerdLogMaxBytes\":" << c.logs.sinkMaxBytes << ",\"workerdLogFiles\":" << c.logs.sinkFiles
      << "},\"usage\":{\"flushIntervalMs\":" << c.usage.flushIntervalMs << ",\"retentionHours\":" << retentionHours
      << ",\"sampleIntervalMs\":" << c.usage.sampleIntervalMs
      << "},\"management\":{\"token\":" << q(c.managementToken.empty() ? "unset" : "set")
      << "},\"egress\":{\"mode\":" << q(c.egress.mode) << ",\"defaultPolicy\":" << q(c.egress.defaultPolicy) << ",\"publicPorts\":["
      << [&] { std::string out; for (auto port : c.egress.publicPorts) out += (out.empty() ? "" : ",") + std::to_string(port); return out; }()
      << "],\"timeoutMs\":" << c.egress.timeoutMs << ",\"concurrency\":" << c.egress.concurrency
      << ",\"requestsPerSecond\":" << c.egress.requestsPerSecond << ",\"dnsCacheMs\":" << c.egress.dnsCacheMs
      << ",\"caFile\":" << q(c.egress.caFile) << ",\"systemTrustStore\":" << b(c.egress.systemTrustStore)
      << ",\"clusterAddresses\":" << c.egress.clusterAddresses.size()
      << "},\"peerAuth\":{\"keyFile\":" << q(c.peerAuth.keyFile) << ",\"windowMs\":" << c.peerAuth.windowMs
      << "},\"forTest\":{\"clockOffsetMs\":" << c.clockOffsetMsForTest << ",\"disableAlreadyPlaced\":" << b(c.disableAlreadyPlacedForTest)
      << ",\"versionResolution\":" << q(d.versionResolutionForTest) << ",\"deploymentApplyDelayMs\":" << d.deploymentApplyDelayMsForTest
      << ",\"drainAnnounceDelayMs\":" << c.drainAnnounceDelayMsForTest << "}}";
  return out.str();
}

// SIGTERM and SIGINT (main() sets this before run()).
coworkerd::ShutdownSignals* shutdownSignals = nullptr;

const std::string& fillDefaultPeerListenAddress(ServerConfig& config) {
  if (config.peerListenAddress.empty()) config.peerListenAddress = "127.0.0.1:0";
  return config.peerListenAddress;
}

constexpr auto NODE_FORWARDING_LOOPS_OVERRIDE = "COWORKERD_FORWARDING_LOOPS_FOR_TEST";

unsigned nodeForwardingLoopCount() {
  const auto configured = environmentUnsigned(
      NODE_FORWARDING_LOOPS_OVERRIDE, UINT64_MAX, coworkerd::MAX_NODE_FORWARDING_LOOPS);
  KJ_REQUIRE(configured != 0, "at least one forwarding loop is required", NODE_FORWARDING_LOOPS_OVERRIDE);
  if (configured != UINT64_MAX) return configured;
  return std::min(coworkerd::availableProcessCpus(), coworkerd::MAX_NODE_FORWARDING_LOOPS);
}

// Forwarding loops delegate selection to CONTROL. No second route or
// binding cache lives outside TenantCatalog and NamespaceDispatch. They
// invalidate their own hits, misses and pending reads before delivery
// returns. Also close socket sessions for a revoked namespace.
class CatalogNotices final: public coworkerd::catalog::DeploymentInvalidation {
public:
  bool gap() noexcept override { return true; }
  bool hostname(const std::string&) noexcept override { return true; }
  bool binding(const std::string&) noexcept override { return true; }
  void release(const std::string& id) noexcept override {
    if (server) server->webSockets().goAwayNamespaces({id});
  }
  ServerCore* server = nullptr;
};

int run(Launch launch, coworkerd::RestartExit& restart) {
  KJ_REQUIRE(shutdownSignals != nullptr);
  auto io = kj::setupAsyncIo();
  const auto joinBackgroundValues = kj::defer([]() { coworkerd::backgroundValues.join(); });
  auto& waitScope = io.waitScope;
  auto& timer = io.provider->getTimer();
  coworkerd::eventLoopTrace::openTrace();

  capnp::ByteStreamFactory byteStreamFactory;
  kj::HttpHeaderTable::Builder headerTableBuilder;
  capnp::HttpOverCapnpFactory httpOverCapnpFactory(
      byteStreamFactory,
      headerTableBuilder,
      capnp::HttpOverCapnpFactory::LEVEL_2);
  auto headerTable = headerTableBuilder.build();

  const auto& manifestPath = launch.manifestPath;
  auto serverConfig = std::move(launch.config);
  // Poll sockets during bursts of RPC continuations, before their queue drains.
  coworkerd::configureNodeEventLoop(waitScope);
  serverConfig.drainTimeoutMs = static_cast<uint32_t>(
      environmentUnsigned("COWORKERD_DRAIN_TIMEOUT_MS", serverConfig.drainTimeoutMs, 86'400'000));
  serverConfig.drainAnnounceDelayMsForTest = static_cast<uint32_t>(
      environmentUnsigned("COWORKERD_DRAIN_ANNOUNCE_DELAY_MS_FOR_TEST", 0, 600'000));
  serverConfig.loadCheck = environmentUnsigned("COWORKERD_LOAD_CHECK", serverConfig.loadCheck ? 1 : 0, 1) == 1;
  // The management token: the environment's, when set, over the file's.
  std::string tokenSource = serverConfig.managementToken.empty() ? "" : "config";
  if (const char* token = std::getenv("COWORKERD_MANAGEMENT_TOKEN"); token != nullptr && *token) {
    ServerConfig::checkToken(token, "COWORKERD_MANAGEMENT_TOKEN");
    serverConfig.managementToken = token;
    tokenSource = "environment";
  }
  clockOffsetMsForTest = serverConfig.clockOffsetMsForTest;
  const auto forwardingCount = nodeForwardingLoopCount();
  auto listenPlan = std::make_unique<coworkerd::NodeListenPlan>(
      io, launch.listenAddress, fillDefaultPeerListenAddress(serverConfig));
  applyProcessPoolEnvironment(serverConfig);
  applyNodeDescriptorLimit(serverConfig, forwardingCount, listenPlan->extraDescriptors(forwardingCount));
  listenPlan->reserveConfiguredPorts();
  // Outbound requests and the peer key, as the file says or these override; the rules are checked here.
  if (const char* mode = std::getenv("COWORKERD_EGRESS_MODE"); mode != nullptr && *mode) serverConfig.egress.mode = mode;
  if (const char* policy = std::getenv("COWORKERD_EGRESS_DEFAULT_POLICY"); policy != nullptr && *policy) serverConfig.egress.defaultPolicy = policy;
  if (const char* file = std::getenv("COWORKERD_PEER_KEY_FILE"); file != nullptr && *file) serverConfig.peerAuth.keyFile = file;
  KJ_REQUIRE(serverConfig.egress.mode == "on" || serverConfig.egress.mode == "off", "egress.mode must be on or off");
  KJ_REQUIRE(serverConfig.egress.defaultPolicy == "public" || serverConfig.egress.defaultPolicy == "deny",
      "egress.defaultPolicy must be public or deny");
  coworkerd::EgressService::check(serverConfig.egress);
  auto leaseConfig = LeaseConfig::fromEnvironment(launch.experimentalNaiveLease);
  if (leaseConfig.alarmWallMs < LeaseConfig::ALARM_WALL_MS) {
    serverConfig.processPool.alarmWallMsForTest = leaseConfig.alarmWallMs;
  }
  const auto configuration = configurationJson(launch, serverConfig, leaseConfig);
  std::cout << "[server] {\"event\":\"configuration\",\"version\":\"" << jsonEscape(COWORKERD_VERSION) << "\",\"form\":\""
            << launch.form << "\",\"configFile\":\"" << jsonEscape(launch.configFile.string()) << "\",\"tokenSource\":\""
            << tokenSource << "\",\"configuration\":" << configuration << "}" << std::endl;
  if (!serverConfig.ineffectiveDurableSettings.empty()) {
    std::cout << "[server] {\"event\":\"warning\",\"subject\":\"durableObjects\","
                 "\"reason\":\"These settings have no effect in this release: "
              << jsonEscape(serverConfig.ineffectiveDurableSettings) << "\"}" << std::endl;
  }
  // The V8 sandbox's mode and per-process limit on this machine (node/v8-sandbox.h), on a line of its own.
  if (!serverConfig.processPool.sandboxPlanJson.empty()) {
    std::cout << "[server] {\"event\":\"v8-sandbox\",\"plan\":" << serverConfig.processPool.sandboxPlanJson << "}" << std::endl;
    if (!serverConfig.processPool.sandboxWarning.empty())
      std::cout << "[server] {\"event\":\"warning\",\"subject\":\"v8-sandbox\",\"reason\":\"" << jsonEscape(serverConfig.processPool.sandboxWarning)
                << "\"}" << std::endl;
  }
  if (serverConfig.managementToken.empty()) {
    // The management endpoints (state, drain, rotation, trial loads, every tenant's log lines) take the token; a node
    // without one starts only where its configuration says so, for development.
    KJ_REQUIRE(serverConfig.managementAllowWithoutToken, "no management token: set management.token or "
        "COWORKERD_MANAGEMENT_TOKEN (16 to 4096 printable characters); a development node may start without one with "
        "management.allowWithoutToken: true -- its management endpoints are then open to whoever reaches it");
    std::cout << "[server] {\"event\":\"management\",\"tokenSet\":false,\"allowWithoutToken\":true,\"warning\":\"the "
                 "management endpoints have no token: whoever reaches this Server's ingress or peer address can read its state "
                 "and every tenant's log lines, drain, rotate and trial-load; set management.token or COWORKERD_MANAGEMENT_TOKEN\"}"
              << std::endl;
  }
  coworkerd::PeerAuth peerAuth(serverConfig.peerAuth, serverConfig.serverId, timer);
  if (!peerAuth.enabled()) {
    std::cout << "[server] {\"event\":\"peer-auth\",\"enabled\":false,\"warning\":\"peer connections are not authenticated: "
                 "whoever reaches this Server's peer address can open calls on it; set peerAuth.keyFile (the cluster key)\"}" << std::endl;
  }
  namespace catalog = coworkerd::catalog;
  // Membership retains the admission callbacks through its last operation.
  std::optional<coworkerd::ObjectStore> objects;
  std::optional<catalog::NodeBinding<coworkerd::ObjectStore>> binding;
  auto admissionStop = kj::newPromiseAndFulfiller<int>();
  std::optional<catalog::RegistrationFence> registration;
  std::unique_ptr<coworkerd::data::VoluntaryDepartureStore> departures;
  std::shared_ptr<coworkerd::data::VoluntaryDepartureController> departure;
  std::optional<catalog::NodeAdmission> admission;
  // The lease clock: every answer of this node's object store shows it the store's time (StoreTimeGauge). Set before
  // anything is made from the configuration, so that every client of the store -- the membership's, the durable log's
  // and its workers', the shards' and the alarms' -- feeds the one gauge the lease is judged by.
  serverConfig.desiredState.objectStore.storeTime = std::make_shared<coworkerd::StoreTimeGauge>();
  auto membership = coworkerd::newMembership(serverConfig.membership, serverConfig.serverId,
      serverConfig.peerListenAddress, serverConfig.peers,
      io.provider->getNetwork(), timer, *headerTable, serverConfig.desiredState.objectStore);
  const auto stackDirectory = launch.stackDirectory;
  coworkerd::checkRootStorageFormat(stackDirectory, true);
  // The suspects ride the membership (its objects beside the heartbeat; adopted in its listing cycle).
  coworkerd::Suspects suspects(membership.get(), serverConfig.serverId, serverConfig.suspectBaseMs,
      serverConfig.suspectMaxMs, timer, serverConfig.suspectProbation && serverConfig.processPool.quarantineProcesses > 0);
  coworkerd::TenantView tenantView;
  struct QuotaTasks final: kj::TaskSet::ErrorHandler {
    void taskFailed(kj::Exception&& error) override {
      std::cerr << "[tenant] log quota not handed to the drainer: " << error.getDescription().cStr() << std::endl;
    }
  } quotaErrors;
  kj::TaskSet quotaTasks(quotaErrors);
  auto enqueueQuota = [&](const std::string& tenant, uint64_t lines, uint64_t bytes) {
    quotaTasks.add(coworkerd::WorkerdOutput::tenantQuota(*io.lowLevelProvider, tenant, lines, bytes).then([tenant](std::string answer) {
      std::cout << "[tenant] {\"event\":\"log-quota\",\"tenant\":\"" << tenant << "\",\"drainer\":" << answer << "}" << std::endl;
    }));
  };
  serverConfig.processPool.heatIdleMs = serverConfig.idleMs;
  coworkerd::MemoryWatermark memory(serverConfig.memoryBudgetBytes,
      coworkerd::daemonMemorySamplePathForTest());
  coworkerd::HostCheck hostCheck(serverConfig.hostCheck, [&memory]() { return memory.ordinaryDaemonRefusal() != nullptr; });
  // workerd calls back (the runtime's SERVER and SOURCE services) over Unix sockets in the stack's
  // run directory, the one directory a sandboxed workerd needs. The loopback TCP addresses
  // of the command line are not listened on.
  const auto runDirectory = stackDirectory / "run";
  fs::create_directories(runDirectory);
  fs::permissions(runDirectory, fs::perms::owner_all, fs::perm_options::replace);
  const auto bindingSocket = (runDirectory / "binding.sock").string(), sourceSocket = (runDirectory / "source.sock").string();
  std::vector<std::string> bindingLoopSockets, bindingLoopAddresses;
  for (unsigned i = 0; i < forwardingCount; ++i) {
    bindingLoopSockets.push_back((runDirectory / ("binding-" + std::to_string(i + 1) + ".sock")).string());
    bindingLoopAddresses.push_back("unix:" + bindingLoopSockets.back());
  }
  // The tenant Workers' outbound requests arrive here (egress.h).
  const auto egressSocket = (runDirectory / "egress.sock").string();
  const bool egressOn = serverConfig.egress.on();
  // Left behind by an earlier Server in this stack: removed only when nothing listens on them (main()
  // refused to start while a process did, and this checks again).
  auto callbackSockets = bindingLoopSockets;
  callbackSockets.insert(callbackSockets.end(), {bindingSocket, sourceSocket, egressSocket});
  for (const auto& socket : callbackSockets) {
    const int error = probeUnixSocket(socket);
    KJ_REQUIRE(error == ENOENT || error == ECONNREFUSED, "another Server runs in this stack", socket.c_str(),
               error ? strerror(error) : "the socket accepts connections");
    if (error == ECONNREFUSED) fs::remove(socket);
  }
  const auto bindingSocketAddress = "unix:" + bindingSocket, sourceSocketAddress = "unix:" + sourceSocket;
  std::cout << "[server] {\"event\":\"callback-sockets\",\"binding\":\"" << jsonEscape(bindingSocketAddress)
            << "\",\"source\":\"" << jsonEscape(sourceSocketAddress) << "\",\"ignoredBindingAddress\":\""
            << jsonEscape(launch.ignoredBindingAddress) << "\",\"ignoredSourceAddress\":\"" << jsonEscape(launch.ignoredSourceAddress)
            << "\"}" << std::endl;
  auto bindingAddresses = bindingLoopAddresses;
  bindingAddresses.insert(bindingAddresses.begin(), bindingSocketAddress);
  coworkerd::ProcessPool runtime(serverConfig.processPool,
      stackDirectory.string(), bindingSocketAddress, sourceSocketAddress, *io.provider, io.unixEventPort,
      *headerTable, suspects, serverConfig.memoryBudgetBytes, std::move(bindingAddresses));
  runtime.setHostCheckOomGuard([&hostCheck]() { return hostCheck.takeOomExposure(); });
  runtime.setExecutionIncarnation(membership->executionIncarnation());
  if (egressOn) runtime.enableEgress("unix:" + egressSocket);
  // The heartbeats announce the durable processes: a node without one is no Durable Object shard's default owner.
  membership->setDurableProcesses(runtime.durableProcesses());
  // Protected startup recovery and grouped control application add their
  // capabilities when the journal is ready. Socket receipts use the peer RPC.
  const auto peerCapabilities = std::getenv("COWORKERD_DO_TEST_LIFECYCLE_DIR") != nullptr &&
          std::getenv("COWORKERD_TEST_DISABLE_PEER_SOCKET_HANDOFF") != nullptr
      ? coworkerd::PeerCapabilities(0) : coworkerd::PEER_SOCKET_HANDOFF;
  membership->setPeerCapabilities(peerCapabilities | coworkerd::PEER_KEEPS_COVERED_FILES);
  // What the egress policy denies as the cluster's own, besides the members it learns from the membership (egress.h).
  const auto egressConfig = serverConfig.egress;
  std::vector<std::string> ownEndpoints = {launch.listenAddress, serverConfig.peerListenAddress,
      serverConfig.membership.advertisedAddress, serverConfig.desiredState.objectStore.endpoint};
  for (const auto& [peerId, address] : serverConfig.peers) ownEndpoints.push_back(address);
  using Deployment = catalog::NodeDeployment<coworkerd::ObjectStore>;
  // The catalog and durable dispatch must observe the very same
  // namespace deletions until both the log and the catalog stop.
  auto revocations = std::make_shared<coworkerd::data::NamespaceRevocations>();
  CatalogNotices notices;
  std::optional<coworkerd::NodeSummaryPublisher> summaryPublisher;
  coworkerd::UsageSources sources{[&runtime]() { return runtime.takeCpuUsage(); },
      [&runtime]() { return runtime.residentIsolatesByTenant(); },
      [&io]() { return coworkerd::WorkerdOutput::tenantLines(*io.lowLevelProvider); }};
  using WriterFence = catalog::UsageFence<coworkerd::ObjectStore>;
  std::optional<WriterFence> usageFence;
  std::unique_ptr<WriterFence::Ledger> writer;
  std::optional<catalog::UsageDriver> usage;
  kj::Own<coworkerd::DesiredState> desiredState;
  Deployment* deployment = nullptr;
  bool shuttingDown = false;
  int exitCode = 0;
  std::optional<coworkerd::ObjectStore> rootStore;
  std::optional<coworkerd::DurableRootGuard> rootGuard;
  auto shutdown = shutdownSignals->next(io.unixEventPort)
      .exclusiveJoin(kj::mv(admissionStop.promise))
      .then([&shuttingDown](int signal) { shuttingDown = true; return signal; }).fork();
  try {
    const auto& settings = serverConfig.desiredState;
    if (settings.backend == "objectStore" || serverConfig.membership.backend == "objectStore") {
      objects.emplace(settings.objectStore, io.provider->getNetwork(), timer);
      binding.emplace(*objects, serverConfig.serverId, stackDirectory);
      binding->bind(timer, settings.retryMs, settings.startupTimeoutMs)
          .exclusiveJoin(shutdown.addBranch().ignoreResult()).wait(waitScope);
      if (shuttingDown) return 0;
    }
    auto wallMs = []() { return wallTimeMsForTest(); };
    if (serverConfig.membership.backend == "objectStore") {
      const auto& local = binding->member();
      const auto& bucket = binding->checked();
      const auto& view = membership->view();
      // §11 assigns this id to one non-copied directory. The registration
      // and usage locks exclude other processes there. Setup ends before
      // admission and no running 0.7 tool can register features.
      registration.emplace(stackDirectory, bucket, local, view.instance,
          [&view, instance = view.instance]() { return !view.identityTaken && view.instance == instance; });
      auto owns = [&registration]() { return registration->owns(); };
      departures = coworkerd::data::makeDepartureStore(
          registration->duplicateDirectory(), bucket, local.memberId, owns);
      departure = std::make_shared<coworkerd::data::VoluntaryDepartureController>(local.memberId, *departures);
      departure->recover().exclusiveJoin(shutdown.addBranch().ignoreResult()).wait(waitScope);
      if (shuttingDown) return 0;
      admission.emplace(catalog::nodeAdmission(stackDirectory, bucket, local, view.instance,
          *departures, *registration, owns, [&admissionStop]() {
        if (admissionStop.fulfiller->isWaiting()) admissionStop.fulfiller->fulfill(int(0));
      }, coworkerd::data::CachedPosition::boot()));
      membership->installEpochAdmission(admission->membership);

      // A pending mutation delays only publication. Sampling starts with the node.
      usageFence.emplace(*objects, stackDirectory, bucket, local.memberId, owns, true);
      auto open = usageFence->openForService(wallMs(), serverConfig.usage.retentionHours, timer)
          .then([&writer](std::unique_ptr<WriterFence::Ledger> ready) { writer = std::move(ready); });
      open.exclusiveJoin(shutdown.addBranch().ignoreResult()).wait(waitScope);
      if (shuttingDown) return 0;
      usage.emplace(*writer, serverConfig.usage, std::move(sources), timer, wallMs,
          catalog::UsageDriver::Recovery{[&] { return usageFence->recovering(); }, [&] { return usageFence->recover(); }});
    } else {
      usage.emplace(serverConfig.membership, serverConfig.usage, std::move(sources), timer, wallMs);
    }
    auto& tenantUsage = *usage;
    if (settings.backend == "objectStore") {
      auto state = kj::heap<Deployment>(*binding, settings, timer, catalog::defaultCatalogLimits(60000),
          "*", *revocations, notices, tenantUsage, [&](std::vector<catalog::RuntimeTicket>) {
        // The consumers installed the new immutable inputs synchronously.
        // Queue a summary write without calling back into the catalog.
        if (summaryPublisher) summaryPublisher->notify();
      }, catalog::ConsoleQuotas{serverConfig.logs.totalBufferBytes, enqueueQuota});
      deployment = state.get();
      desiredState = kj::mv(state);
    } else {
      desiredState = coworkerd::newFileDesiredState(settings, manifestPath,
          serverConfig.processPool.threadedDurableTestStorage);
    }
    desiredState->start().exclusiveJoin(shutdown.addBranch().ignoreResult()).wait(waitScope);
    if (!shuttingDown && !deployment && serverConfig.membership.backend == "objectStore" &&
        runtime.durableProcesses() > 0) {
      rootStore.emplace(serverConfig.desiredState.objectStore, io.provider->getNetwork(), timer);
      auto marker = desiredState->startupRootFormat();
      // File-backed deployment may still use store-backed shard ownership.
      if (!marker) {
        auto read = coworkerd::readStartupDurableRoot(*rootStore, timer, serverConfig.desiredState.retryMs,
            serverConfig.desiredState.startupTimeoutMs);
        read.then([&marker](coworkerd::ObjectResponse answer) { marker = std::move(answer); })
            .exclusiveJoin(shutdown.addBranch().ignoreResult()).wait(waitScope);
      }
      if (marker) rootGuard.emplace(*rootStore, timer, std::move(*marker));
    }
    if (shuttingDown) return 0;
    membership->start().exclusiveJoin(shutdown.addBranch().ignoreResult()).wait(waitScope);
    if (shuttingDown) {
      membership->stop().wait(waitScope);
      return 0;
    }
  std::unique_ptr<catalog::GatewayIngress> tenantIngress;
  ServerCore server(
      *desiredState, runtime, memory, leaseConfig, std::move(serverConfig), *membership, httpOverCapnpFactory, *headerTable,
      timer);
  server.setTenancy(deployment ? nullptr : &tenantView, &tenantUsage);
  notices.server = &server;
  KJ_DEFER(notices.server = nullptr);
  if (deployment) {
    tenantIngress.reset(new catalog::HttpIngress<coworkerd::ObjectStore>(deployment->ingress(
        {runtime.cpuLimitMs(), runtime.memoryLimitMiB(), leaseConfig.defaultSubrequests,
            coworkerd::DEFAULT_D1_QUERY_LIMIT}, server.assetStatistics(), *headerTable)));
  }
  server.addStateSection("host", [&hostCheck]() { return hostCheck.json(); });
  // The limits each Worker names: the pool reads the limit rows its processes write against them, and
  // sizes a new generation's WebAssembly memory cap by the largest of them.
  runtime.setWorkerLimits({[&server](const std::string& workerId) { return server.namedLimits(workerId); },
                           [&server]() { return server.maxNamedMemoryMiB(); }});
  server.setConfiguration(configuration, "{\"form\":\"" + launch.form + "\",\"configFile\":\"" + jsonEscape(launch.configFile.string()) +
      "\",\"experimentalNaiveLease\":" + (launch.experimentalNaiveLease ? "true" : "false") + "}");
  PeerForwarder peerForwarder(
      server, io.provider->getNetwork(), timer, *headerTable, httpOverCapnpFactory, peerAuth, peerCapabilities,
      runtime.invocationSocketBudget());
  // Durable Object shards: which this node owns, and where each request to an object runs (durable-shards.h).
  std::optional<coworkerd::data::OpenScratch> scratch;
  coworkerd::DurableShards shards({server.placementConfig().serverId, runtime.durableProcesses(),
      membership->view().backend == "objectStore", server.placementConfig().membership.ttlSeconds,
      server.placementConfig().membership.livenessGraceMs}, server.placementConfig().desiredState.objectStore,
      io.provider->getNetwork(), timer, membership->view(), [&server]() { return server.draining(); });
  // The log loop owns writer channels and registered partner sessions.
  // Each database recovers from its verified LTX chain and retained records.
  coworkerd::DurableLogPort logPort({server.placementConfig().serverId, membership->view().instance, launch.stackDirectory,
      server.placementConfig().durableLog,
      membership->view().backend == "objectStore" && runtime.durableProcesses() > 0,
      server.placementConfig().peerTimeoutMs},
      server.placementConfig().desiredState.objectStore, timer, membership->view(), membership->lease(),
      // The log's own sessions with its peers, on its loop (node/durable-log-peers.h).
      {&peerAuth, peerCapabilities, runtime.invocationSocketBudget()});
  // The alarms of the objects whose shards this node holds (node/alarm-schedule.h).
  coworkerd::AlarmSchedule alarmSchedule({server.placementConfig().serverId,
      server.placementConfig().durableLog, logPort.enabled(), coworkerd::alarmRetryStartForTest()},
      server.placementConfig().desiredState.objectStore,
      io.provider->getNetwork(), timer, membership->view(),
      [&shards](const std::string& ns, uint32_t shard) { return shards.heldShardEpoch(ns, shard); });
  // First opens borrow both the alarm schedule and the log port.
  KJ_DEFER(shards.closeLocalRoutes());
  kj::Maybe<coworkerd::ProcessPool::DurableChannel> durableChannel;
  if (logPort.enabled()) {
    KJ_REQUIRE(deployment && admission && departure && departure->recovered(),
        "durable storage requires an admitted catalog and recovered directory");
    const auto budget = coworkerd::data::scratchPoolBytes();
    scratch.emplace(budget, budget / 2);
    auto objectBytes = std::min<uint64_t>(server.placementConfig().durableLog.objectBytes,
        uint64_t(UINT32_MAX) * 65536);
    auto imageBytes = coworkerd::data::imageScratchBytes(512, (objectBytes + 511) / 512);
    if (budget / 2 < imageBytes) {
      KJ_LOG(WARNING, "upload scratch per tenant may not fit the largest snapshot or restore, "
          "larger images will stream directly to multipart uploads", budget / 2, objectBytes, imageBytes);
    }
    auto finishTimeout = server.placementConfig().durableLog.confirmTimeoutMs * kj::MILLISECONDS;
    durableChannel = coworkerd::data::bindWriterChannels(shards, logPort, alarmSchedule,
        binding->checked(), deployment->catalog(), {*io.lowLevelProvider, *scratch},
        {finishTimeout, {}, admission->directory, departure,
            [&membership] { return membership->refreshMembers(); }});
  }
  if (!runtime.durableProcesses() && membership->view().backend == "objectStore")
    shards.useReadOnlyRoutes(binding->checked().format);
  logPort.listen({
      .leaseEnded = [&membership](uint64_t epoch) { membership->leaseEnded(epoch); },
      .shardLost = [&shards](const std::string& namespaceId, uint32_t shard, uint64_t through) {
        shards.fenceOwner(namespaceId, shard, through);
      },
      .epochWritten = [&alarmSchedule](uint64_t epoch) { alarmSchedule.setNodeEpoch(epoch); },
      .objectChanged = [&server, &alarmSchedule](const coworkerd::DurableLogPort::ObjectNews& news) {
        if (news.reset || !news.deletedFacets.empty()) {
          for (auto* candidate : server.webSockets().managedObject(news.object.namespaceId, news.object.objectId)) {
            auto& relay = static_cast<WebSocketRelay&>(*candidate);
            if (!relay.belongsTo(news.object)) continue;
            if (news.deletedFacets.contains(relay.facetDatabase())) relay.goAway("facet-deleted");
            else if (news.reset) relay.actorReset(*news.reset);
          }
        }
        if (news.alarmAtUnixMs) alarmSchedule.alarmReported(news.object, 0, *news.alarmAtUnixMs);
        if (news.local) alarmSchedule.objectLocal(news.object, *news.local);
      },
      .retireSockets = [&server](const auto& root, const auto& process, uint64_t generation) {
        server.webSockets().retireSockets(root, process, generation);
      },
      .resetHome = [&server](const auto& root) { server.webSockets().goAwayObject(root, "actor-reset"); },
      .rootChanged = [&rootGuard]() { if (rootGuard) rootGuard->fence(); }});
  runtime.setDurableChannel(kj::mv(durableChannel), server.placementConfig().durableLog);
  shards.onShardGone([&server, &logPort, &alarmSchedule](const std::string& namespaceId, uint32_t shard,
                         uint64_t shardEpoch, const std::string& reason) {
    server.webSockets().goAwayShard(namespaceId, shard);
    logPort.shardGone(namespaceId, shard, shardEpoch, reason, alarmSchedule.shardGone(namespaceId, shard));
  });
  // The lease of this node's epoch ended -- found next to a confirmation (Events::leaseEnded), at a heartbeat or by the
  // membership's own check. It was closed first, so nothing is confirmed under that epoch any more. The shards are
  // given up here, in one turn; watchShardOwnership then closes their objects' facets.
  uint32_t leaseDroppedShards = 0;
  auto loseShards = [&shards, &membership, &leaseDroppedShards]() {
    if (shards.heldCount() == 0) return;
    leaseDroppedShards += shards.dropAll(membership->view().identityTaken ? "identity-taken" : "membership-expired");
  };
  membership->onLease([&logPort, loseShards](uint64_t, bool lost) {
    if (lost) loseShards();
    else logPort.leaseSettled();
  });
  shards.onShardTaken([&alarmSchedule, &server](const std::string& ns, uint32_t shard, uint64_t term,
                          uint64_t prior, uint64_t dataEpoch) {
    if (prior) server.webSockets().continueShard(ns, shard, term, prior, dataEpoch);
    alarmSchedule.shardTaken(ns, shard, term);
  });
  DurableDispatch durable(server, peerForwarder, shards, logPort, alarmSchedule, httpOverCapnpFactory, *headerTable,
      timer, deployment ? &deployment->catalog() : nullptr, stackDirectory);
  KJ_DEFER(runtime.dropPendingAdmissions());
  KJ_DEFER(server.webSockets().stopManagedTransports());
  BindingDispatch::LocalOpen socketOpen;
  if (forwardingCount != 0 && !server.usesDisposableDurableStorage() && !server.perCallForTest()) {
    socketOpen = [&server](ServerCore::RootPreparation preparation, std::shared_ptr<AdmissionSlot> slot)
        -> kj::Promise<OpenEvent> {
      return server.openManagedSocketEvent(kj::mv(preparation), std::move(slot));
    };
  }
  server.setDurableSocketDispatch([&durable, &server, &httpOverCapnpFactory, &headerTable, socketOpen](
      coworkerd::ManagedWebSocketDelivery frame, kj::Own<coworkerd::ManagedWebSocketUpload> upload) {
    return deliverDurableSocket(prepareDurableSocket(durable, server, std::move(frame), socketOpen),
        httpOverCapnpFactory, *headerTable, kj::mv(upload));
  });
  // Firing an alarm is a request to the object, so it needs the dispatcher.
  alarmSchedule.setAlarmSchedulingHooks([&server, &deployment](const std::string& ns) {
    if (!deployment) return alarmNamespaceStatus(server, ns);
    // Queue attribution only. resolveAlarm rechecks the active binding before dispatch.
    auto tenant = deployment->catalog().dispatch().loadedTenant(ns);
    using Status = coworkerd::AlarmNamespace::Status;
    return coworkerd::AlarmNamespace{tenant ? Status::ACTIVE : Status::UNKNOWN, tenant.value_or("")};
  },
      [&server](const coworkerd::DurableAlarm& alarm) { return server.durableProcessFor(alarm.namespaceId + "/" + alarm.objectId); });
  alarmSchedule.setAlarmHook([&durable, &server, &shards, &logPort, &alarmSchedule, &httpOverCapnpFactory, &headerTable](coworkerd::DurableAlarm alarm) {
    return fireDurableAlarm(durable, server, shards, logPort, alarmSchedule, httpOverCapnpFactory, *headerTable, std::move(alarm));
  });
  // The log judges opens and writes by the namespaces and quotas published here.
  auto publishCatalog = [&logPort, &desiredState, &tenantView,
      published = std::optional<std::pair<uint64_t, uint64_t>>()]() mutable {
    const std::pair current{desiredState->state().namespaceEpoch(), tenantView.epoch()};
    if (published != current) logPort.setCatalog({desiredState->state().namespaceOwners(), tenantView.storageQuotas()});
    published = current;
    return current;
  };
  if (!deployment) publishCatalog();
  server.addStateSection("durableShards", [&shards]() { return shards.json(); });
  server.addStateSection("durableLog", [&logPort, &alarmSchedule]() { return logPort.stateJson(alarmSchedule.json()); });
  // Control-plane addresses read alongside members/ in the object store, beside the members' and this node's own.
  coworkerd::EgressService egress(egressConfig, server.placementConfig().serverId, io.provider->getNetwork(), timer, *headerTable,
      [&membership, &ownEndpoints]() {
        auto endpoints = ownEndpoints;
        for (const auto& [id, member] : membership->view().members) endpoints.push_back(member.address);
        for (auto& address : membership->view().controlPlanes.endpoints()) endpoints.push_back(std::move(address));
        return endpoints;
      },
      [&runtime](const std::string& token) { return runtime.egressSource(token); },
      [&server, &httpOverCapnpFactory](const coworkerd::EgressInvocation& invocation) {
        const auto context = server.outboundContext(invocation);
        coworkerd::EgressRoute route;
        route.charge = [&server, context](const coworkerd::EgressInvocation& caller) {
          return server.chargeEgress(caller, context);
        };
        route.privateNetwork = context.privateNetwork;
        if (context.role) {
          route.operation = context.role->operation;
        } else if (context.attachment) {
          route.policyWorker = context.attachment->config.worker;
          route.attachmentRevision = context.attachment->revision;
          route.policy = [&server, &httpOverCapnpFactory, invocation, context](
              std::shared_ptr<coworkerd::OutboundEgressOperation> operation, double deadline,
              const coworkerd::EgressCharge& charged) -> coworkerd::EgressPolicyDispatch {
            auto selected = server.allocateOutbound(invocation, context, std::move(operation), deadline, charged);
            auto version = selected.version->versionId;
            return {kj::heap<OutboundPolicyHttpService>(server, httpOverCapnpFactory, std::move(selected)), std::move(version)};
          };
        }
        return route;
      },
      // The tenant's hourly usage rows: egressBytes.
      [&tenantUsage](const std::string& tenant, uint64_t bytes) { tenantUsage.egress(tenant, bytes); },
      runtime.invocationMemoryBudget(), runtime.invocationSocketBudget());
  server.addStateSection("egress", [&egress]() { return egress.json(); });
  server.addStateSection("controlPlane", [&membership]() { return membership->view().controlPlanes.json(monotonicTimeMs()); });
  server.addStateSection("peerAuth", [&peerAuth]() { return peerAuth.json(); });
  server.addStateSection("peerTransport", [&peerForwarder]() { return peerForwarder.messageCountsJson(); });
  server.setDaemonMemory([&logPort, &alarmSchedule, &membership, &tenantUsage, &peerAuth, &runtime, &server, &timer, &memory]()
      -> kj::Promise<std::string> {
    auto containers = "{\"durableLog\":" + co_await logPort.memoryJson(alarmSchedule.reportedCount(), alarmSchedule.scheduledCount());
    {
      coworkerd::eventLoopTrace::Span trace(coworkerd::eventLoopTrace::STATE_MEMORY);
      containers += ",\"membership\":{\"members\":{\"entries\":" + std::to_string(membership->view().members.size()) + "}}" +
          ",\"usage\":" + tenantUsage.memoryJson() + ",\"peerAuth\":" + peerAuth.memoryJson();
    }
    co_await timer.afterDelay(1 * kj::MICROSECONDS);
    {
      coworkerd::eventLoopTrace::Span trace(coworkerd::eventLoopTrace::STATE_MEMORY);
      containers += ",\"asyncLog\":" + coworkerd::WorkerdOutput::memoryJson() + ",\"processPool\":" + runtime.memoryJson() +
          ",\"serverCore\":" + server.retainedMemoryJson() + '}';
    }
    // The fresh kernel RSS/PSS sample may walk many mappings. It only needs the captured counters.
    auto sample = coworkerd::backgroundValue(
        [containers = std::move(containers), allocated = memory.daemonAllocatorSample()]() {
          return coworkerd::MemoryWatermark::daemonJson(containers, allocated);
        });
    co_return co_await kj::mv(sample);
  });
  // The legacy index has no equivalent in a tenant-scoped catalog.
  if (membership->view().backend == "objectStore" || server.placementConfig().desiredState.backend == "objectStore") {
    server.addStateSection("storage", [&membership, &desiredState, &server,
        objectState = server.placementConfig().desiredState.backend == "objectStore"]() {
      std::string out = membership->view().backend == "objectStore" ? membership->view().storageJson() : std::string("{}");
      if (!objectState) return out;
      out.pop_back();
      return out + (out.size() > 1 ? "," : "") + "\"appliedTenantsRevision\":" +
          (server.catalogIngress() ? "null" : "\"" + std::to_string(desiredState->state().revision()) + "\"") + "}";
    });
  }
  // Inbound WebSocket connections: a retiring process generation's go away (1001) at the rotation's switch.
  runtime.setRetiring([&server](const std::string& processId, uint64_t generation) {
    return server.webSockets().goAwayGeneration(processId, generation, "rotation");
  });
  if (!deployment) runtime.setRootMaintenance([&server, &logPort, &publishCatalog]() -> kj::Promise<void> {
    const auto pending = server.rootMaintenanceRequest();
    if (!pending || pending->empty()) co_return;
    // The answer relies on the log refusing every further open of these: it holds for the catalog that the log had.
    const auto asked = publishCatalog();
    server.webSockets().goAwayNamespaces(*pending);
    const auto closed = co_await logPort.closeNamespaces(*pending);
    if (publishCatalog() == asked) server.rootsMaintained(closed);
  });
  server.addStateSection("webSockets", [&server]() { return server.webSockets().json(); });
  server.addStateSection("readiness", [&server, &runtime]() {
    return "{\"ready\":" + std::string(server.processesReady() && !server.draining() ? "true" : "false") + ",\"quarantine\":" +
        runtime.quarantineReadinessJson() + "}";
  });
  auto invocationSockets = runtime.invocationSocketBudget();
  auto inboundBudget = std::make_shared<coworkerd::PeerInboundSessionBudget>(membership->view().members.size());
  const auto budgetObserverId = membership->memberDirectoryPublication().addObserver([inboundBudget, &membership]() {
    if (auto snap = membership->memberDirectoryPublication().snapshot()) {
      const size_t remotePeers = snap->members.size() > 0 ? snap->members.size() - 1 : 0;
      inboundBudget->setRemotePeerCount(remotePeers);
    }
  });
  KJ_DEFER(membership->memberDirectoryPublication().removeObserver(budgetObserverId));
  server.addStateSection("peerInbound", [inboundBudget, &server]() {
    const auto s = inboundBudget->snapshot();
    return "{\"pendingHandshakes\":" + std::to_string(s.pendingHandshakes) +
        ",\"activeSessions\":" + std::to_string(s.activeSessions) +
        ",\"maxPendingHandshakes\":" + std::to_string(s.maxPendingHandshakes) +
        ",\"maxTotalSessions\":" + std::to_string(s.maxTotalSessions) +
        ",\"refused\":" + std::to_string(s.refused) +
        ",\"nativeGrants\":" + std::to_string(server.peerLoopGrantCount()) +
        ",\"legacyFallbacks\":" + std::to_string(server.peerLegacyFallbackCount()) + "}";
  });
  auto purposeRouter = std::make_shared<coworkerd::PeerPurposeRouter>();
  auto peerInvocationMailbox = std::make_shared<coworkerd::PeerInvocationMailbox>();
  std::shared_ptr<coworkerd::PeerCallerLeaseControl> peerCallerLeases;
  auto controlInbox = std::make_shared<coworkerd::PeerSocketInbox>();
  KJ_DEFER(controlInbox->close());

  HttpForwarder forwarder(server, peerForwarder, httpOverCapnpFactory);
  TrialService trials(server, timer, httpOverCapnpFactory, *headerTable);
  WorkerLogsEndpoint workerLogs(server.placementConfig().serverId, *io.lowLevelProvider, timer, *headerTable);
  GatewayService gateway(server, peerForwarder, forwarder, trials, workerLogs, *headerTable, tenantIngress.get());
  BindingRpcService bindingRpc(
      server, peerForwarder, durable, httpOverCapnpFactory, *headerTable);
  PeerRpcService peerRpc(
      server, peerForwarder, durable, logPort, httpOverCapnpFactory, *headerTable,
      [&trials](kj::HttpMethod method, const kj::HttpHeaders& headers, kj::AsyncInputStream& body,
          kj::HttpService::Response& response) {
        return trials.serve(method, headers, body, response);
      },
      workerLogs, [&server, &peerForwarder]() { return server.stateJson(peerForwarder.stateJson(), peerForwarder.avoidanceJson(), peerForwarder.connectBudgetJson()); },
      peerAuth, inboundBudget);
  SourceService source(server, *io.lowLevelProvider, timer, *headerTable);
  server.addStateSection("tenantLogPosts", [&source]() { return source.logJson(); });
  kj::HttpServer bindingServer(timer, *headerTable, bindingRpc);
  kj::HttpServer peerServer(timer, *headerTable, peerRpc);
  kj::HttpServer sourceServer(timer, *headerTable, source, {.callbacks = source});
  kj::HttpServer egressServer(timer, *headerTable, egress);

  class ControlPeerTaskErrors final: public kj::TaskSet::ErrorHandler {
    void taskFailed(kj::Exception&& error) override {
      std::cerr << "[server] control peer session failed: " << cleanReason(error.getDescription().cStr()) << std::endl;
    }
  } controlPeerErrors;
  kj::TaskSet controlPeerTasks(controlPeerErrors);

  auto bindingAddress =
      io.provider->getNetwork().parseAddress(bindingSocketAddress.c_str()).wait(waitScope);
  auto sourceAddress =
      io.provider->getNetwork().parseAddress(sourceSocketAddress.c_str()).wait(waitScope);
  auto peerAddressText = server.placementConfig().peerListenAddress;
  auto bindingListener = coworkerd::newInvocationListener(bindingAddress->listen(),
      std::nullopt, timer, invocationSockets, coworkerd::InvocationSocket::BINDING);
  auto sourceListener = sourceAddress->listen();
  kj::Own<kj::ConnectionReceiver> egressListener;
  if (egressOn) {
    auto address = io.provider->getNetwork().parseAddress(("unix:" + egressSocket).c_str()).wait(waitScope);
    egressListener = coworkerd::newInvocationListener(address->listen(), std::nullopt, timer,
        invocationSockets, coworkerd::InvocationSocket::EGRESS_CLIENT);
  }

  {
    // The bytes this process runs (/proc/self/exe stays the original file even after it is
    // replaced on disk), for the state endpoint.
    const bool proc = fs::exists("/proc/self/exe");
    const auto self = proc ? fs::read_symlink("/proc/self/exe") : fs::absolute(executableArgument);
    server.setServerBinary(self.string(), sha256Hex(readFile(proc ? fs::path("/proc/self/exe") : self)));
  }
  std::unique_ptr<coworkerd::ForwardingLoops> forwarding;
  DrainController drain(server, runtime, *membership, shards, logPort, alarmSchedule, timer,
      server.placementConfig().drainAnnounceDelayMsForTest,
      [&]() -> kj::Promise<void> {
        // An identity or root fence can start draining before the listeners start.
        return forwarding ? forwarding->drain() : kj::Promise<void>(kj::READY_NOW);
      },
      [&]() { if (forwarding) forwarding->cutIngressAssets(); });
  // Another process holds this node's id: it writes the node's usage objects from now on, this one none (not even the
  // drain's last flush), then this one drains and exits.
  membership->onIdentityTaken([&drain, &tenantUsage](std::string reason) {
    tenantUsage.stop();
    drain.identityTaken(std::move(reason));
  });
  KJ_DEFER(membership->onIdentityTaken({}));

  if (rootGuard) {
    rootGuard->onFence = [&drain](std::string reason) { drain.rootFormatChanged(std::move(reason)); };
    logPort.guardRoot(rootGuard->accepted());
  }

  if (!deployment) desiredState->onApplied([&publishCatalog, &summaryPublisher]() {
    publishCatalog();
    if (summaryPublisher) summaryPublisher->notify();
  });
  KJ_DEFER(if (!deployment) desiredState->onApplied({}));
  // Follow membership on CONTROL before publishing to the log loop.
  // Keep the subscription inside both the log and the catalog lifetime.
  kj::Own<void> subscription;
  if (deployment && membership->view().backend == "objectStore") {
    auto follow = deployment->follow(*membership, [&logPort](const auto& view) { logPort.setMembers(view); });
    subscription = kj::heap<decltype(follow)>(kj::mv(follow));
  } else {
    membership->onMembers([&logPort, &membership]() { logPort.setMembers(membership->view()); });
  }
  const auto nodeEpoch = [&membership]() { return std::strtoull(membership->view().epoch.c_str(), nullptr, 10); };
  membership->onEpochChange([&logPort, &summaryPublisher, nodeEpoch]() {
    logPort.setNodeEpoch(nodeEpoch());
    if (summaryPublisher) summaryPublisher->notify();
  });
  membership->dependsOnLoop("durable log", [&logPort]() { return logPort.silentMs(); });
  KJ_DEFER({
    if (!subscription.get()) membership->onMembers({});
    membership->onEpochChange({});
    membership->dependsOnLoop({}, {});
  });
  // This machine's Durable Object files are judged and this node's own log read before anything is served.
  logPort.start(nodeEpoch(), purposeRouter).wait(waitScope);

  // The publisher borrows the server. Detach its producers and destroy
  // its hooks while that server still exists, including on startup failure.
  KJ_DEFER(if (summaryPublisher) {
    runtime.onSummaryChange({});
    server.onSummaryChange({});
    summaryPublisher.reset();
  });
  if (membership->view().backend == "objectStore") {
    coworkerd::NodeSummaryPublisherHooks hooks{
        []() { return monotonicTimeMs(); },
        []() { return wallTimeMsForTest(); },
        [&membership]() {
          const auto& mv = membership->view();
          return !mv.epoch.empty() && mv.leaseStatus == "active" && !mv.selfExpired && !mv.identityTaken;
        },
        [&membership]() { return membership->view().epoch; },
        [&server]() { return server.summaryFingerprint(); },
        [&server]() { return server.buildNodeSummary(); },
        [&membership](std::string body) { return membership->writeSummary(std::move(body)); },
    };
    summaryPublisher.emplace(timer, std::move(hooks));
    auto notifySummary = [&summaryPublisher]() { summaryPublisher->notify(); };
    runtime.onSummaryChange(notifySummary);
    server.onSummaryChange(notifySummary);
    server.addStateSection("stateSummary", [&summaryPublisher]() { return summaryPublisher->json(); });
    // Publish an initial summary before printing ready so newly started nodes already appear reachable in /v1/status.
    try { summaryPublisher->publishOnce().wait(waitScope); } catch (...) {}
  }
  purposeRouter->setOwner(coworkerd::PEER_PURPOSE_CONTROL, controlInbox);
  coworkerd::ForwardingPeerConfig peerConfig;
  peerConfig.memberDirectory = &membership->memberDirectoryPublication();
  peerConfig.peerAuth = &peerAuth;
  peerConfig.inboundBudget = inboundBudget;
  peerConfig.purposeRouter = purposeRouter;
  peerConfig.peerInvocationMailbox = peerInvocationMailbox;
  auto peerObjectMailbox = std::make_shared<coworkerd::SelectedIngressMailbox>();
  peerConfig.peerObjectMailbox = peerObjectMailbox;
  peerCallerLeases = std::make_shared<coworkerd::PeerCallerLeaseControl>(timer);
  peerConfig.peerCallerLeases = peerCallerLeases->mailbox();
  peerConfig.newObjectCallerLease = coworkerd::newObjectCallerLease;
  peerConfig.advertisedCapabilities = peerCapabilities;
  auto memoryBudget = runtime.invocationMemoryBudget();
  peerConfig.createPeerControl = [&server, &peerForwarder, &durable, &logPort, &httpOverCapnpFactory,
      &headerTable, &peerAuth, &peerRpc, peerInvocationMailbox, peerObjectMailbox, peerCallerLeases, memoryBudget]() {
    return rpc::PeerControl::Client(kj::heap<PeerControlServer>(
        server, peerForwarder, durable, logPort, httpOverCapnpFactory, *headerTable,
        peerAuth, peerRpc, peerInvocationMailbox, peerObjectMailbox, peerCallerLeases, memoryBudget));
  };
  forwarding = std::make_unique<coworkerd::ForwardingLoops>(*io.lowLevelProvider, gateway,
      httpOverCapnpFactory, desiredState->ingressRoutingPublication(),
      std::move(listenPlan), forwardingCount, server.placementConfig().ingressKeepalive, invocationSockets,
      runtime.invocationMemoryBudget(), &bindingRpc, bindingLoopAddresses, std::move(peerConfig),
      environmentUnsigned("COWORKERD_FORWARDING_HEADER_FOR_TEST", 0, 1) == 1,
      coworkerd::ForwardingAssetConfig{server.assetReader(), server.assetStatistics(), server.assetTtlMs(),
          deployment ? &deployment->catalog().residentAssets() : nullptr},
      server.webSockets().frameBudget());
  peerForwarder.setExtraMessageCounts([&forwarding]() {
    return std::pair{forwarding->peerMessagesSent(), forwarding->peerMessagesReceived()};
  });
  server.setForwardingPeerConnections([&forwarding]() {
    return forwarding->peerConnectionsJson();
  });
  KJ_DEFER(peerForwarder.setExtraMessageCounts({}));
  KJ_DEFER(server.setForwardingPeerConnections({}));
  std::cout << "[server] ready http=" << launch.listenAddress
            << " binding-rpc=" << bindingSocketAddress
            << " peer-rpc=" << peerAddressText
            << " source=" << sourceSocketAddress
            << " egress=" << (egressOn ? "unix:" + egressSocket : std::string("off"))
            << " threadedExecutable=" << serverConfig.processPool.threadedExecutable << std::endl;

  auto ingress = forwarding->run(timer)
      .exclusiveJoin(drain.started().then([&]() -> kj::Promise<void> {
    forwarding->beginDrain();
    return kj::NEVER_DONE;
  })).exclusiveJoin(drain.ingressClosed().then([&]() -> kj::Promise<void> {
    forwarding->stopAccepting();
    return kj::NEVER_DONE;
  }));
  auto peerService = drainControlPeerInbox(
      *io.lowLevelProvider, peerServer, peerRpc, *headerTable, *controlInbox, controlPeerTasks);
  ingress.exclusiveJoin(bindingServer.listenHttp(*bindingListener))
      .exclusiveJoin(kj::mv(peerService))
      .exclusiveJoin(sourceServer.listenHttp(*sourceListener))
      .exclusiveJoin(egressOn ? egressServer.listenHttp(*egressListener).exclusiveJoin(egress.run()) : kj::Promise<void>(kj::NEVER_DONE))
      .exclusiveJoin(peerAuth.run())
      .exclusiveJoin(runtime.run())
      .exclusiveJoin(hostCheck.run(timer))
      .exclusiveJoin(suspects.run())
      .exclusiveJoin(summaryPublisher ? summaryPublisher->run() : kj::Promise<void>(kj::NEVER_DONE))
      .exclusiveJoin(tenantUsage.run())
      .exclusiveJoin(runLeaseReaper(server, timer))
      .exclusiveJoin(sampleNodeCpu(server, timer))
      .exclusiveJoin(runLogClock(timer))
      .exclusiveJoin(membership->run())
      .exclusiveJoin(rootGuard ? rootGuard->watch(server.placementConfig().membership.heartbeatIntervalMs)
                               : kj::Promise<void>(kj::NEVER_DONE))
      .exclusiveJoin(watchShardOwnership(server, runtime, shards, *membership, timer, leaseDroppedShards))
      .exclusiveJoin(logPort.run())
      .exclusiveJoin(alarmSchedule.run())
      .exclusiveJoin(coworkerd::eventLoopTrace::runTimer(timer))
      // New calls have already stopped when the final shard checks run.
      .exclusiveJoin(desiredState->watchPackageOwner())
      .exclusiveJoin(deployment && shards.registeredOwners()
          ? deployment->run(drain.started())
          : desiredState->run().exclusiveJoin(drain.started())
              .then([]() -> kj::Promise<void> { return kj::NEVER_DONE; }))
      .exclusiveJoin(drain.signals(shutdown.addBranch(), *shutdownSignals, io.unixEventPort))
      .exclusiveJoin(drain.done().then([&exitCode](int code) { exitCode = code; }))
      .wait(waitScope);
  restart.deadline = drain.protectedUntil();
  } catch (...) {
    membership->stop().wait(waitScope);
    throw;
  }
  if (deployment) deployment->catalog().drain().wait(waitScope);
  membership->stop().wait(waitScope);
  if (!exitCode && restart.deadline && registration && admission && usageFence &&
      !membership->view().identityTaken && !membership->view().selfExpired && registration->settledForExit()) {
    // Keep all three open file descriptions locked until _exit(). The
    // caller publishes only after this frame, its event loop, the log
    // workers and the process pool have all been destroyed.
    restart.root = registration->duplicateDirectory();
    restart.identity = admission->keepIdentityLock();
    restart.usage = usageFence->keepLockForExit();
    restart.record = coworkerd::StoppedEpoch{usageFence->bucket().clusterId, binding->member().memberId,
        membership->view().instance, std::stoull(membership->view().epoch)}.bytes(coworkerd::data::CachedPosition::boot());
  }
  return exitCode;
}

// `coworkerd check --config FILE`: the node's self-check, against the configuration `coworkerd --config FILE`
// starts with -- the configuration itself, the object store (with this node's identity), the
// desired state there (the cluster's marker, the secrets key) and the sandbox's prerequisites: the process pool's startup check, which runs the
// launcher's --check when the sandbox is on (it prints its own [sandbox] line). One [check] line per check, then the
// result. Only the membership probe writes to the bucket. The startup check runs in a
// temporary directory, not in the node's stack. `coworkerd check storage ENDPOINT BUCKET` is the object store's own
// self-check.
int runSelfCheck(const std::vector<std::string>& args) {
  const std::vector<std::string> options(args.begin() + 1, args.end());
  KJ_REQUIRE(!options.empty() && (options[0] == "--config" || options[0].starts_with("--config=")),
      "usage: coworkerd check --config FILE, coworkerd check storage ENDPOINT BUCKET, or coworkerd check host [MiB]");
  bool ok = true;
  auto report = [&ok](const std::string& check, bool passed, const std::string& fields) {
    ok = ok && passed;
    std::cout << "[check] {\"check\":\"" << check << "\",\"ok\":" << (passed ? "true" : "false") << fields << "}" << std::endl;
  };
  std::optional<Launch> launch;
  auto io = kj::setupAsyncIo();
  try {
    launch = serveLaunch(options, false);
    const auto forwardingCount = nodeForwardingLoopCount();
    coworkerd::NodeListenPlan listeners(io, launch->listenAddress, fillDefaultPeerListenAddress(launch->config));
    applyProcessPoolEnvironment(launch->config);
    applyNodeDescriptorLimit(launch->config, forwardingCount, listeners.extraDescriptors(forwardingCount));
    report("configuration", true, ",\"configFile\":\"" + jsonEscape(launch->configFile.string()) + "\",\"nodeId\":\"" +
        jsonEscape(launch->config.serverId) + "\",\"webSocketsPerNode\":" + std::to_string(launch->config.webSocketAdmissionLimit));
  } catch (const kj::Exception& error) {
    report("configuration", false, ",\"reason\":\"" + jsonEscape(cleanReason(error.getDescription().cStr())) + "\"");
    std::cout << "[check] {\"event\":\"result\",\"ok\":false}" << std::endl;
    return 1;
  }
  auto& c = launch->config;
  auto& timer = io.provider->getTimer();
  auto headerTable = kj::HttpHeaderTable::Builder().build();
  // The management token (management.token, else COWORKERD_MANAGEMENT_TOKEN): without one the node does not start,
  // unless management.allowWithoutToken says it may (development).
  {
    std::string token = c.managementToken, source = token.empty() ? "unset" : "config";
    std::string problem;
    if (const char* value = std::getenv("COWORKERD_MANAGEMENT_TOKEN"); value != nullptr && *value) {
      token = value;
      source = "environment";
      try { ServerConfig::checkToken(token, "COWORKERD_MANAGEMENT_TOKEN"); }
      catch (const kj::Exception& error) { problem = cleanReason(error.getDescription().cStr()); }
    }
    if (problem.empty() && token.empty() && !c.managementAllowWithoutToken)
      problem = "no management token (management.token or COWORKERD_MANAGEMENT_TOKEN): the node would not start "
          "(management.allowWithoutToken: true starts a development node without one)";
    report("management", problem.empty(), std::string(",\"tokenSet\":") + (token.empty() ? "false" : "true") + ",\"tokenSource\":\"" +
        source + "\",\"allowWithoutToken\":" + (c.managementAllowWithoutToken ? "true" : "false") +
        (problem.empty() ? std::string() : ",\"reason\":\"" + jsonEscape(problem) + "\""));
  }
  // The outbound rules and the peer key file, with the node's environment overrides.
  if (const char* mode = std::getenv("COWORKERD_EGRESS_MODE"); mode != nullptr && *mode) c.egress.mode = mode;
  if (const char* policy = std::getenv("COWORKERD_EGRESS_DEFAULT_POLICY"); policy != nullptr && *policy) c.egress.defaultPolicy = policy;
  if (const char* file = std::getenv("COWORKERD_PEER_KEY_FILE"); file != nullptr && *file) c.peerAuth.keyFile = file;
  try {
    KJ_REQUIRE(c.egress.mode == "on" || c.egress.mode == "off", "egress.mode must be on or off");
    KJ_REQUIRE(c.egress.defaultPolicy == "public" || c.egress.defaultPolicy == "deny", "egress.defaultPolicy must be public or deny");
    coworkerd::EgressService::check(c.egress);
    report("egress", true, ",\"mode\":\"" + jsonEscape(c.egress.mode) + "\",\"defaultPolicy\":\"" +
        jsonEscape(c.egress.defaultPolicy) + "\"");
  } catch (const kj::Exception& error) {
    report("egress", false, ",\"reason\":\"" + jsonEscape(cleanReason(error.getDescription().cStr())) + "\"");
  }
  try {
    coworkerd::PeerAuth keys(c.peerAuth, c.serverId, timer);
    report("peer-auth", true, std::string(",\"enabled\":") + (keys.enabled() ? "true" : "false") + ",\"keyFile\":\"" +
        jsonEscape(c.peerAuth.keyFile) + "\"");
  } catch (const kj::Exception& error) {
    report("peer-auth", false, ",\"reason\":\"" + jsonEscape(cleanReason(error.getDescription().cStr())) + "\"");
  }
  const auto& store = c.desiredState.objectStore;
  // Use the node reader's format and features, but leave a fresh directory
  // unbound. Never probe under a different cluster id later in this check.
  std::optional<coworkerd::state::Bucket> bucket;
  {
    const auto& d = c.desiredState;
    std::string fields = ",\"backend\":\"" + jsonEscape(d.backend) + "\",\"pollIntervalMs\":" + std::to_string(d.pollIntervalMs) +
        ",\"secretsKeyFile\":\"" + jsonEscape(d.secretsKeyFile) + "\"";
    try {
      auto key = coworkerd::SecretsKey::load(d.secretsKeyFile);
      fields += ",\"secretsKey\":\"" + key.fingerprint() + "\"";
      coworkerd::ObjectStore storage(store, io.provider->getNetwork(), timer);
      auto inspected = coworkerd::state::integration::inspectNodeBucket(
          storage, c.serverId, launch->stackDirectory).wait(io.waitScope);
      coworkerd::checkRootStorageFormat(launch->stackDirectory, false);
      bucket = std::move(inspected);
      report("desiredState", true, fields + ",\"clusterFormat\":true");
    } catch (const kj::Exception& error) {
      report("desiredState", false, fields + ",\"reason\":\"" + jsonEscape(cleanReason(error.getDescription().cStr())) + "\"");
    }
  }
  try {
    KJ_REQUIRE(bucket.has_value(), "no checked node bucket");
    coworkerd::ObjectStore storage(store, io.provider->getNetwork(), timer);
    // An object that does not exist: the store answers, and accepts this node's identity, without a write.
    auto name = coworkerd::state::key(coworkerd::state::CodeKey{
        coworkerd::DEFAULT_TENANT, coworkerd::state::CodeKey::MODULE, std::string(64, '0')});
    const bool found = storage.exists(std::move(name)).wait(io.waitScope);
    report("storage", true, ",\"backend\":\"" + jsonEscape(store.backend) + "\",\"endpoint\":\"" + jsonEscape(store.endpoint) +
        "\",\"bucket\":\"" + jsonEscape(store.bucket) + "\",\"probeFound\":" + (found ? "true" : "false"));
  } catch (const kj::Exception& error) {
    report("storage", false, ",\"backend\":\"" + jsonEscape(store.backend) + "\",\"endpoint\":\"" + jsonEscape(store.endpoint) +
        "\",\"bucket\":\"" + jsonEscape(store.bucket) + "\",\"reason\":\"" + jsonEscape(cleanReason(error.getDescription().cStr())) + "\"");
  }
  // The membership's backend; on the object store also what the node's start needs: a listing of members/ (List)
  // whose Date header is near this machine's clock, and a write and removal below the node's own prefix.
  {
    const auto& m = c.membership;
    std::string fields = ",\"backend\":\"" + jsonEscape(m.backend) + "\",\"ttlSeconds\":" + std::to_string(m.ttlSeconds);
    if (m.backend != "objectStore") {
      report("membership", true, fields);
    } else try {
      fields += ",\"heartbeatIntervalMs\":" + std::to_string(m.heartbeatIntervalMs) + ",\"listIntervalMs\":" +
          std::to_string(m.listIntervalMs) + ",\"livenessGraceMs\":" + std::to_string(m.livenessGraceMs) +
          ",\"clockSkewToleranceMs\":" + std::to_string(m.clockSkewToleranceMs) + ",\"createSettleMs\":" + std::to_string(m.createSettleMs);
      coworkerd::ObjectStore storage(store, io.provider->getNetwork(), timer);
      KJ_REQUIRE(bucket.has_value(), "no checked node bucket");
      auto recheck = [&] {
        coworkerd::state::integration::inspectNodeBucket(
            storage, c.serverId, launch->stackDirectory, bucket).wait(io.waitScope);
      };
      coworkerd::ClockSample sample;
      sample.sentUnixMs = coworkerd::realClockUnixMs();
      auto listing = storage.list(coworkerd::MEMBERS_PREFIX).wait(io.waitScope);
      sample.receivedUnixMs = coworkerd::realClockUnixMs();
      sample.dateUnixMs = listing.dateUnixMs;
      const auto clock = coworkerd::checkClock(sample, m.clockSkewToleranceMs);
      const auto live = coworkerd::liveMembers(coworkerd::readMemberListing(listing), m.ttlSeconds, m.livenessGraceMs);
      const auto key = coworkerd::state::key(coworkerd::state::ProbeKey{c.serverId,
          coworkerd::state::ProbeKey::MEMBER, coworkerd::state::checkStamp(sample.sentUnixMs, getpid())});
      recheck();
      const auto created = storage.createOnce(key, "coworkerd check --config\n").wait(io.waitScope);
      if (created.created) {
        recheck();
        storage.remove(key).wait(io.waitScope);
      }
      const bool clockOk = clock.readable && !clock.exceeds;
      fields += ",\"liveMembers\":" + std::to_string(live.size()) + ",\"dateHeader\":" + (clock.readable ? "true" : "false") +
          ",\"clockSkewMs\":" + std::to_string(clock.skewMs) + ",\"ownPrefixWritable\":" + (created.created ? "true" : "false");
      if (!clockOk) fields += ",\"reason\":\"" + std::string(clock.readable
          ? "this machine's clock differs from the object store's by more than membership.clockSkewToleranceMs: the node would refuse to start"
          : "the object store's answers carry no Date header: the node would refuse to start") + "\"";
      else if (!created.created) fields += ",\"reason\":\"a new key below members/" + jsonEscape(c.serverId) + "/ was reported as existing\"";
      report("membership", clockOk && created.created, fields);
    } catch (const kj::Exception& error) {
      report("membership", false, fields + ",\"reason\":\"" + jsonEscape(cleanReason(error.getDescription().cStr())) + "\"");
    }
  }
  const char* temporary = std::getenv("TMPDIR");
  std::string pattern = (fs::path(temporary && *temporary ? temporary : "/tmp") / "coworkerd-check-XXXXXX").string();
  KJ_REQUIRE(mkdtemp(pattern.data()) != nullptr, "cannot create the check's temporary directory", strerror(errno));
  const fs::path directory = pattern;
  try {
    coworkerd::Suspects suspects(nullptr, c.serverId, c.suspectBaseMs, c.suspectMaxMs, timer,
        c.suspectProbation && c.processPool.quarantineProcesses > 0);
    c.processPool.heatIdleMs = c.idleMs;
    const auto run = directory / "run";
    coworkerd::ProcessPool pool(c.processPool, directory.string(),
        "unix:" + (run / "binding.sock").string(), "unix:" + (run / "source.sock").string(), *io.provider, io.unixEventPort,
        *headerTable, suspects);
    report("sandbox", true, ",\"mode\":\"" + jsonEscape(c.processPool.sandboxMode) + "\",\"syscalls\":\"" +
        jsonEscape(c.processPool.syscallsMode) + "\",\"threadedExecutable\":\"" +
        jsonEscape(c.processPool.threadedExecutable) + "\"");
  } catch (const kj::Exception& error) {
    report("sandbox", false, ",\"mode\":\"" + jsonEscape(c.processPool.sandboxMode) + "\",\"reason\":\"" +
        jsonEscape(cleanReason(error.getDescription().cStr())) + "\"");
  }
  std::error_code ignored;
  fs::remove_all(directory, ignored);
  std::cout << "[check] {\"event\":\"result\",\"ok\":" << (ok ? "true" : "false") << "}" << std::endl;
  return ok ? 0 : 1;
}

}  // namespace

int main(int argc, char** argv) {
  // This internal helper execs into its own address space and registers parent
  // death before allocating a sample or constructing the node's logging system.
  if (argc >= 2 && std::string_view(argv[1]) == "--host-check-child") {
    coworkerd::executableArgument = argv[0];
    return coworkerd::runHostCheckChild(argc - 2, argv + 2);
  }
  kj::printStackTraceOnCrash();
  coworkerd::MemoryWatermark::initializeDaemonThp();
  std::optional<fs::path> durableTestStack;
  const auto removeDurableTestStack = kj::defer([&] {
    if (!durableTestStack) return;
    std::error_code error;
    fs::remove_all(*durableTestStack, error);
  });
  std::unique_ptr<coworkerd::AsyncLog> logging;
  std::unique_ptr<coworkerd::WorkerdOutput> workerdOutput;
  try {
    executableArgument = argc > 0 ? argv[0] : "coworkerd";
    std::vector<std::string> args(argv + 1, argv + argc);
    if (args.size() == 1 && (args[0] == "--version" || args[0] == "version")) {
      std::cout << versionText("coworkerd");
      return 0;
    }
    if (args.empty() || (args.size() == 1 && (args[0] == "--help" || args[0] == "-h" || args[0] == "help"))) {
      (args.empty() ? std::cerr : std::cout) << USAGE;
      return args.empty() ? 2 : 0;
    }
    // The self-checks: the object store's and the node's.
    if (args[0] == "check" && args.size() >= 2 && args[1] == "storage") return coworkerd::runStorageCheck(argc - 2, argv + 2);
    if (args[0] == "check" && args.size() >= 2 && args[1] == "host") return coworkerd::runHostCheck(argc - 3, argv + 3);
    if (args[0] == "check") return runSelfCheck(args);
    std::optional<Launch> launch;
    // The test-only naive lease: this explicit switch, in either form, and nothing else.
    bool naive = false;
    std::erase_if(args, [&naive](const std::string& value) {
      if (value != "--experimental-naive-lease") return false;
      naive = true;
      return true;
    });
    launch = !args.empty() && (args[0] == "--config" || args[0].starts_with("--config=")) ? serveLaunch(args, naive)
        : positionalLaunch(args, naive);
    if (launch->config.processPool.threadedDurableTestStorage) {
      durableTestStack = makeDurableTestStack(launch->stackDirectory);
      launch->stackDirectory = *durableTestStack;
    }
    // A process still listens on a socket of this stack's run directory: another Server runs in this
    // stack, and this one does not start -- before anything changes: no log file opened, no socket
    // removed, no member registered.
    const auto stack = launch->stackDirectory;
    // The processes' sockets live in <stack>/run, and a Unix socket path is short.
    KJ_REQUIRE((stack / "run" / "q99-999999.sock").string().size() < sizeof(sockaddr_un::sun_path),
        "the stack directory's path is too long for the Unix sockets of its run/ directory", stack.string().c_str());
    if (auto live = liveStackSocket(stack)) {
      std::cout << "[server] {\"event\":\"start-refused\",\"stack\":\"" << jsonEscape(stack.string())
                << "\",\"socket\":\"" << jsonEscape(live->first) << "\",\"connect\":\""
                << jsonEscape(live->second ? strerror(live->second) : "accepted")
                << "\",\"reason\":\"another Server runs in this stack: a process listens on "
                << jsonEscape(live->first) << "; nothing was changed\"}" << std::endl;
      return 1;
    }
    fs::create_directories(stack / "logs");
    logging = std::make_unique<coworkerd::AsyncLog>();
    // The Workers' logs: the configuration's, then these environment overrides.
    auto& logs = launch->config.logs;
    logs.tenantBufferBytes = environmentUnsigned("COWORKERD_TENANT_LOG_BUFFER_BYTES", logs.tenantBufferBytes, UINT32_MAX);
    logs.totalBufferBytes = environmentUnsigned("COWORKERD_WORKER_LOG_TOTAL_BYTES", logs.totalBufferBytes, UINT64_MAX);
    logs.linesPerSecond = static_cast<uint32_t>(environmentUnsigned("COWORKERD_WORKER_LOG_LINES_PER_SECOND", logs.linesPerSecond, UINT32_MAX));
    logs.maxLineBytes = static_cast<uint32_t>(environmentUnsigned("COWORKERD_WORKER_LOG_MAX_LINE_BYTES", logs.maxLineBytes, UINT32_MAX));
    logs.sinkMaxBytes = environmentUnsigned("COWORKERD_WORKERD_LOG_MAX_BYTES", logs.sinkMaxBytes, UINT64_MAX);
    logs.sinkFiles = static_cast<uint32_t>(environmentUnsigned("COWORKERD_WORKERD_LOG_FILES", logs.sinkFiles, 64));
    workerdOutput = std::make_unique<coworkerd::WorkerdOutput>((stack / "logs" / "workerd.log").string(), logs);
    coworkerd::ShutdownSignals signals;
    shutdownSignals = &signals;
    coworkerd::RestartExit restart;
    int result;
    {
      AsyncLogCallback logCallback;
      result = run(std::move(*launch), restart);
    }
    if (result == 0 && !restart.record.empty() && !durableTestStack) {
      workerdOutput.reset();
      logging.reset();
      if (monotonicTimeMs() < restart.deadline) {
        restart.publish();
        _exit(0);
      }
    }
    return result;
  } catch (const kj::Exception& error) {
    std::cerr << "coworkerd failed: " << error.getDescription().cStr() << std::endl;
    return 1;
  } catch (const std::exception& error) {
    std::cerr << "coworkerd failed: " << error.what() << std::endl;
    return 1;
  }
}
