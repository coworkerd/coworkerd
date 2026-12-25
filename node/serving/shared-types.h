#pragma once

// A part of main.c++. Its names are in an anonymous namespace: only main.c++ and the other parts include it.

#include "catalog/worker-loads.h"
#include "invocation-contract.h"
#include "invocation-leases.h"
#include "websocket-handoff-progress.h"
#include "ordinary-websocket-transport.h"
#include "admission-credits.h"
#include "trial-verdict.h"
#include "placement-contract.h"
#include "rpc-error.h"
#include "coworkerd.capnp.h"
#include "config.h"
#include "native-resource-plan.h"
#include "log-cleaning.h"
#include "log-sink.h"
#include "support.h"
#include "durable-log.h"
#include "durable-log-port.h"
#include "managed-websocket-delivery.h"
#include "object-response.h"
#include "platform-definition.h"
#include "deployment.h"
#include "process-pool.h"
#include "peer-auth.h"
#include "peer-execution.h"
#include "request-lease.h"
#include "tenancy.h"
#include "execution-event.h"
#include "execution-http-events.h"
#include "invocation-rejection.h"
#include "managed-websocket-upload.h"
#include "native-execution-state.h"
#include "outbound-policy.h"

#include <capnp/any.h>
#include <capnp/compat/http-over-capnp.h>
#include <capnp/message.h>
#include <kj/async.h>
#include <kj/compat/http.h>
#include <kj/debug.h>
#include <kj/exception.h>
#include <kj/memory.h>
#include <kj/string.h>
#include <openssl/sha.h>

#include <algorithm>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <exception>
#include <filesystem>
#include <functional>
#include <iomanip>
#include <iostream>
#include <memory>
#include <optional>
#include <sstream>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace rpc = coworkerd::v1::rpc;
namespace fs = std::filesystem;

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

}  // namespace
