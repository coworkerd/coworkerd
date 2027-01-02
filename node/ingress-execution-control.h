#pragma once

#include "coworkerd.capnp.h"
#include "caller-lease.h"
#include "native-resource-plan.h"
#include "websocket-policy-reports.h"
#include <capnp/compat/http-over-capnp.h>
#include <kj/compat/http.h>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <string_view>

namespace coworkerd {

enum class ExecutionRpcEvent { STARTED, CALL, RELEASED, FAILED };

struct IngressExecutionFailure {
  bool opening;
  uint16_t responseStatus;
  kj::Exception::Type type;
  std::string detail;
  std::string code;
};

struct IngressFailureResolution {
  // The enclosing value distinguishes a successful accounting-only result
  // from an absent Promise value.
  kj::Own<kj::HttpService> refusal;
};

struct OpenedAcceptingWebSocket {
  std::string invocation;
  bool handoffAllowed = false;
  bool execution = true;
  bool waitForPeerPump = false;
};

// After a local upgrade the socket needs only reports, closing and limit
// lookup. It has no way to submit another invocation or finish an HTTP call.
class PublicSocketRegistration {
public:
  virtual ~PublicSocketRegistration() noexcept(false) = default;
  virtual void consume(WebSocketPolicyReports::Progress progress) = 0;
  virtual std::string limitAfterFailure() const = 0;
};

// Implemented and destroyed only on CONTROL. Transport owners refer to it by a
// local handle or a private capability, never by an AdmissionSlot or ProcessCall.
class IngressExecutionPolicy {
public:
  virtual ~IngressExecutionPolicy() noexcept(false) = default;
  virtual kj::Promise<void> watchExit() = 0;
  virtual std::optional<v1::rpc::PeerSocketHandoff::Client> takePeerReceipt() { return {}; }
  virtual v1::rpc::CallerLease::Client callerLease() { return nullptr; }
  // Only queried on the policy's owner loop. A forwarder gets a local
  // mirror, never a reference to this KJ timer or its observers.
  virtual std::shared_ptr<RequestLease> objectCaller() { return {}; }
  virtual CallerLeaseSnapshot callerLeaseSnapshot() { return {}; }
  // The returned service emits a platform refusal, not a retry of execution.
  // Once responseStatus is nonzero, only accounting is permitted; leave refusal empty.
  virtual kj::Promise<IngressFailureResolution> failure(IngressExecutionFailure value) = 0;
  virtual void responseDone(int64_t observedAtNanos, uint64_t completedAtUnixMs) = 0;
  virtual void lateFailure(IngressExecutionFailure value, uint64_t completedAtUnixMs) = 0;
  // #435 compatibility until #438 moves socket ownership. Only a GET upgrade
  // uses this, carrying the existing HTTP capability rather than a new grant.
  virtual kj::Own<kj::HttpService> handoffUpgrade(kj::Own<kj::HttpService>) {
    KJ_FAIL_REQUIRE("this preparation does not support an upgrade handoff");
  }
  virtual void bindSocketOutput(v1::rpc::ManagedSocketOutput::Client) {
    KJ_FAIL_REQUIRE("this preparation has no managed socket output");
  }
  virtual void withdrawUpgrade() { KJ_FAIL_REQUIRE("this preparation has no upgrade handoff"); }
  virtual kj::Maybe<kj::Function<void()>> upgradeResponseComplete() { return kj::none; }
  // No transfer protocol is needed to drain an ordinary local socket.
  // Declining this offer has no side effects. Managed/peer sockets need
  // the full bidirectional ownership protocol below.
  virtual std::optional<OpenedAcceptingWebSocket> tryOpenOrdinary(
      kj::StringPtr, std::function<void(std::string)>) { return {}; }
  virtual std::unique_ptr<PublicSocketRegistration> takeOrdinary() { return {}; }
  virtual OpenedAcceptingWebSocket openWebSocket(kj::StringPtr, v1::rpc::IngressExecutionControl::AcceptingWebSocket::Client,
      std::string_view) {
    KJ_FAIL_REQUIRE("this preparation has no accepting WebSocket owner");
  }
  virtual void declineWebSocket() { KJ_FAIL_REQUIRE("this preparation has no WebSocket reservation"); }
  virtual void webSocketProgress(WebSocketPolicyReports::Progress) {
    KJ_FAIL_REQUIRE("this preparation has no WebSocket reports");
  }
  virtual std::string webSocketLimit() { KJ_FAIL_REQUIRE("this preparation has no WebSocket process"); }
  virtual void rpcEvent(ExecutionRpcEvent, const std::string&, uint64_t) {
    KJ_FAIL_REQUIRE("this preparation does not support JS RPC");
  }
  virtual void rpcFailure(const std::string&, uint64_t) {
    KJ_FAIL_REQUIRE("this preparation does not support JS RPC failures");
  }
};

// Size of the live control record. Failure text is bounded separately.
extern const uint64_t INGRESS_CONTROL_BYTES;
inline constexpr size_t INGRESS_FAILURE_BYTES = 4096;

std::optional<v1::rpc::IngressExecutionControl::Client> newIngressExecutionControl(
    kj::Own<IngressExecutionPolicy> policy, capnp::HttpOverCapnpFactory& factory,
    std::shared_ptr<NativeExecutionByteBudget> memory);

}  // namespace coworkerd
