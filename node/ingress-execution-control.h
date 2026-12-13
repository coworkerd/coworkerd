#pragma once

#include "coworkerd.capnp.h"
#include "caller-lease.h"
#include "native-resource-plan.h"
#include "websocket-policy-reports.h"
#include <capnp/compat/http-over-capnp.h>
#include <kj/compat/http.h>
#include <cstdint>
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

// Implemented and destroyed only on CONTROL. Transport owners hold its private
// RPC client, never an AdmissionSlot, ProcessCall, timer or callback from here.
class IngressExecutionPolicy {
public:
  virtual ~IngressExecutionPolicy() noexcept(false) = default;
  virtual kj::Promise<void> watchExit() = 0;
  virtual std::optional<v1::rpc::PeerSocketHandoff::Client> takePeerReceipt() { return {}; }
  virtual v1::rpc::CallerLease::Client callerLease() { return nullptr; }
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

// Includes bounded failure text and the RPC server/control-block overhead.
inline constexpr uint64_t INGRESS_CONTROL_BYTES = 8192;
inline constexpr size_t INGRESS_FAILURE_BYTES = 4096;

std::optional<v1::rpc::IngressExecutionControl::Client> newIngressExecutionControl(
    kj::Own<IngressExecutionPolicy> policy, capnp::HttpOverCapnpFactory& factory,
    std::shared_ptr<NativeExecutionByteBudget> memory);

}  // namespace coworkerd
