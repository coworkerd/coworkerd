#pragma once

#include "ingress-execution-control.h"
#include "execution-http.h"
#include "rpc-error.h"
#include <chrono>
#include <map>

namespace coworkerd {

// Owned by the accepting loop. Each watch belongs to HTTP alone. The socket
// can keep its handle after that watch and the HTTP client are gone.
class PublicExecution {
public:
  virtual ~PublicExecution() noexcept(false) = default;
  virtual kj::Promise<void> watchExit() = 0;
  using RpcFailures = std::vector<std::pair<std::string, uint64_t>>;
  virtual kj::Promise<void> observeRpc(ExecutionRpcEvent event, uint64_t calls, RpcFailures failures) = 0;
  virtual void complete(int64_t at, uint64_t wall) = 0;
  virtual void late(IngressExecutionFailure failure, uint64_t wall) = 0;
  struct Socket {
    virtual void goAway(std::string cause) = 0;
  };
  virtual kj::Promise<std::optional<OpenedAcceptingWebSocket>> tryOpen(
      std::string protocol, std::weak_ptr<Socket> socket) = 0;
  virtual void terminal(WebSocketPolicyReports::Progress) = 0;
  virtual void decline() = 0;
  virtual kj::Promise<void> progress(WebSocketPolicyReports::Progress) = 0;
  virtual kj::Promise<std::string> limit() = 0;
  // Lazily import a capability for a transferable socket or failure service.
  virtual v1::rpc::IngressExecutionControl::Client capability() = 0;
};

class IngressExecutionHttp final: public std::enable_shared_from_this<IngressExecutionHttp>,
    public ExecutionHttpService::Policy {
public:
  static const uint64_t CLIENT_BYTES;

  class Reservation {
    friend class IngressExecutionHttp;
    explicit Reservation(std::shared_ptr<NativeExecutionByteBudget> memory)
        : budget(memory), credit(std::move(memory), NativeExecutionBytes::INGRESS, CLIENT_BYTES) {}
    std::shared_ptr<NativeExecutionByteBudget> budget;
    NativeExecutionByteCredit credit;
  };
  static std::unique_ptr<Reservation> tryReserve(std::shared_ptr<NativeExecutionByteBudget> memory) {
    auto result = std::unique_ptr<Reservation>(new Reservation(std::move(memory)));
    if (!result->credit.isAcquired()) return {};
    return result;
  }
  IngressExecutionHttp(v1::rpc::IngressExecutionControl::Client control,
      capnp::HttpOverCapnpFactory& factory, kj::Timer& timer, kj::TaskSet& background,
      std::shared_ptr<NativeExecutionByteBudget> memory)
      : IngressExecutionHttp(kj::mv(control), factory, timer, background, tryReserve(std::move(memory))) {}

  IngressExecutionHttp(v1::rpc::IngressExecutionControl::Client control,
      capnp::HttpOverCapnpFactory& factory, kj::Timer& timer, kj::TaskSet& background,
      std::unique_ptr<Reservation> memory, std::shared_ptr<PublicExecution> local = {})
      : memory(requireReservation(std::move(memory))), control(kj::mv(control)), local(std::move(local)),
        factory(factory), timer(timer), background(background),
        exit((this->local ? this->local->watchExit() : this->control.watchExitRequest().send().ignoreResult())
            .then([]() -> kj::Promise<void> {
          return KJ_EXCEPTION(DISCONNECTED, "execution exit watch ended without a failure");
        }).fork()) {}

  kj::Promise<void> watchOpening(kj::Promise<void> ready) {
    KJ_REQUIRE(!openingWatched && !classified && !completed, "execution open watch already consumed");
    openingWatched = true;
    return kj::mv(ready).exclusiveJoin(exit.addBranch());
  }

  kj::Promise<void> whenExited() override { return exit.addBranch(); }
  std::shared_ptr<PublicExecution> publicExecution() { return local; }
  v1::rpc::IngressExecutionControl::Client socketControl() { return kj::cp(control); }
  kj::Promise<kj::Own<kj::HttpService>> handoffUpgrade(kj::Own<kj::HttpService> native,
      v1::rpc::ManagedSocketOutput::Client output) {
    KJ_REQUIRE(!wrapped && !classified && !completed, "execution HTTP ownership already consumed");
    wrapped = true;
    auto request = control.handoffUpgradeRequest();
    request.setOutput(kj::mv(output));
    request.setHttp(factory.kjToCapnp(kj::mv(native)));
    auto reply = co_await request.send();
    KJ_REQUIRE(reply.hasHttp(), "upgrade handoff did not return its HTTP service");
    co_return factory.capnpToKj(reply.getHttp());
  }
  void withdrawUpgrade() {
    if (std::exchange(upgradeWithdrawn, true)) return;
    background.add(control.withdrawUpgradeRequest().send().ignoreResult()
        .catch_([](kj::Exception&&) {}).attach(shared_from_this()));
  }
  kj::Promise<void> startRpc() {
    if (local) return local->observeRpc(ExecutionRpcEvent::STARTED, 0, {});
    auto request = control.rpcEventRequest();
    request.setEvent(v1::rpc::IngressExecutionControl::RpcEvent::STARTED);
    return request.send().ignoreResult();
  }
  void rpcEvent(v1::rpc::IngressExecutionControl::RpcEvent event, const std::string& code = {}) {
    using Event = v1::rpc::IngressExecutionControl::RpcEvent;
    if (event == Event::CALL || event == Event::RELEASED || event == Event::FAILED) {
      KJ_REQUIRE(!rpcReleased, "RPC observation after release");
      if (event == Event::CALL) {
        KJ_REQUIRE(rpcCalls != UINT64_MAX, "RPC call counter overflow");
        ++rpcCalls;
      } else if (event == Event::RELEASED) rpcReleased = true;
      else {
        auto found = code.size() <= 128 ? rpcFailures.find(code) : rpcFailures.end();
        if (found == rpcFailures.end() && code.size() <= 128) {
          // Retain this charge through the acknowledgement, including the map,
          // encoded request and CONTROL's transient copy of the code.
          auto credit = std::make_unique<NativeExecutionByteCredit>(memory->budget,
              NativeExecutionBytes::BINDING, sizeof(FailureCount) + code.size());
          if (credit->isAcquired())
            found = rpcFailures.emplace(code, FailureCount{0, std::move(credit)}).first;
        }
        // Observation cannot replace the call's original error. This scalar
        // and its one fixed wire entry fit the policy's existing reservation.
        auto& count = found == rpcFailures.end() ? rpcPlainFailures : found->second.count;
        if (count != UINT64_MAX) ++count;
      }
      if (!rpcReporting && !rpcReportFailed) {
        rpcReporting = true;
        background.add(flushRpcCalls().attach(shared_from_this()));
      }
      return;
    }
    KJ_FAIL_REQUIRE("unexpected RPC observation");
  }

  // An open refusal is interpreted by CONTROL, never turned into a retry here.
  kj::Promise<IngressFailureResolution> openingFailure(const kj::Exception& error) {
    return classify(true, 0, error);
  }

  kj::Own<kj::HttpService> wrap(kj::Own<kj::HttpService> service) {
    KJ_REQUIRE(!wrapped && !classified && !completed, "execution HTTP wrapper already consumed");
    wrapped = true;
    return kj::heap<ExecutionHttpService>(kj::mv(service), ExecutionHttpCallbacks{}, timer, nullptr,
        std::function<void()>{}, shared_from_this());
  }

  kj::Own<kj::HttpService> wrapNative(kj::Own<kj::HttpService> service, OpenEvent& opened,
      std::shared_ptr<RequestLease> lease) {
    if (!opened.httpEvents.requestFinished) return wrap(kj::mv(service));
    KJ_REQUIRE(!wrapped && !classified && !completed, "execution HTTP wrapper already consumed");
    wrapped = true;
    return kj::heap<ExecutionHttpService>(kj::mv(service), std::exchange(opened.httpEvents, {}), timer,
        std::move(lease), std::move(opened.sqlClientDisconnected), shared_from_this());
  }

  HttpRelayHooks hooks() {
    auto self = shared_from_this();
    HttpRelayHooks result;
    result.complete = [self] {
      KJ_REQUIRE(!self->completed, "execution response completed twice");
      self->completed = true;
      const auto at = (self->timer.now() - kj::origin<kj::TimePoint>()) / kj::NANOSECONDS;
      self->completedAt = std::chrono::duration_cast<std::chrono::milliseconds>(
          std::chrono::system_clock::now().time_since_epoch()).count();
      if (self->local) {
        self->local->complete(at, self->completedAt);
        return self->completedAt;
      }
      auto request = self->control.responseDoneRequest();
      request.setObservedAtNanos(at); request.setCompletedAtUnixMs(self->completedAt);
      // Completion releases the client writer without waiting for CONTROL.
      // Keep the report alive on this loop's task set, alongside backend work.
      self->background.add(request.send().ignoreResult().attach(self));
      return self->completedAt;
    };
    result.lateFailure = [self](const kj::Exception& error, uint64_t at) {
      KJ_REQUIRE(self->completed && at == self->completedAt);
      if (self->local) {
        self->local->late({false, self->lateResponseStatus, error.getType(),
            boundedDetail(error).cStr(), rpcFailureCode(error)}, at);
        return;
      }
      auto request = self->control.lateFailureRequest();
      request.setType(failureType(error.getType()));
      request.setCode(rpcFailureCode(error).c_str());
      request.setDetail(boundedDetail(error)); request.setCompletedAtUnixMs(at);
      request.setResponseStatus(self->lateResponseStatus);
      self->background.add(request.send().ignoreResult().attach(self));
    };
    return result;
  }

private:
  // Calls accumulate on this owner while one update waits for CONTROL. The
  // final release follows that acknowledgement and carries the complete count.
  kj::Promise<void> flushRpcCalls() {
    using Event = v1::rpc::IngressExecutionControl::RpcEvent;
    KJ_DEFER(rpcReporting = false);
    KJ_ON_SCOPE_FAILURE(rpcReportFailed = true);
    for (;;) {
      const auto count = rpcCalls;
      const bool released = rpcReleased;
      auto failures = std::exchange(rpcFailures, {});
      const auto plainFailures = std::exchange(rpcPlainFailures, 0);
      if (local) {
        PublicExecution::RpcFailures counts;
        counts.reserve(failures.size() + (plainFailures != 0));
        for (const auto& [code, failure]: failures) counts.emplace_back(code, failure.count);
        if (plainFailures != 0) counts.emplace_back("EXECUTION_FAILED", plainFailures);
        co_await local->observeRpc(released ? ExecutionRpcEvent::RELEASED : ExecutionRpcEvent::CALL,
            count, std::move(counts));
      } else {
        auto request = control.rpcEventRequest();
        request.setEvent(released ? Event::RELEASED : Event::CALL);
        request.setCalls(count);
        auto encoded = request.initFailures(failures.size() + (plainFailures != 0));
        size_t index = 0;
        for (const auto& [code, failure]: failures) {
          encoded[index].setCode(code.c_str()); encoded[index].setCount(failure.count); ++index;
        }
        if (plainFailures != 0) {
          encoded[index].setCode("EXECUTION_FAILED"); encoded[index].setCount(plainFailures);
        }
        co_await request.send();
      }
      if (released || (count == rpcCalls && !rpcReleased && rpcFailures.empty() && rpcPlainFailures == 0)) co_return;
    }
  }
  kj::Promise<IngressFailureResolution> resolveFailure(uint16_t status, const kj::Exception& error) override {
    if (completed) {
      lateResponseStatus = status;
      return IngressFailureResolution{};
    }
    return classify(false, status, error);
  }

  static v1::rpc::IngressExecutionControl::FailureType failureType(kj::Exception::Type type) {
    using Type = v1::rpc::IngressExecutionControl::FailureType;
    switch (type) {
      case kj::Exception::Type::FAILED: return Type::FAILED;
      case kj::Exception::Type::OVERLOADED: return Type::OVERLOADED;
      case kj::Exception::Type::DISCONNECTED: return Type::DISCONNECTED;
      case kj::Exception::Type::UNIMPLEMENTED: return Type::UNIMPLEMENTED;
    }
    KJ_FAIL_REQUIRE("unknown execution failure type");
  }
  static kj::StringPtr boundedDetail(const kj::Exception& error) {
    auto text = error.getDescription();
    return text.size() > INGRESS_FAILURE_BYTES
        ? kj::StringPtr("execution failure detail exceeded metadata limit") : text;
  }
  kj::Promise<IngressFailureResolution> classify(bool opening, uint16_t status, const kj::Exception& error) {
    KJ_REQUIRE(!classified && !completed, "execution failure already classified or completed");
    classified = true;
    if (local) control = local->capability();
    auto request = control.failureRequest();
    request.setOpening(opening); request.setResponseStatus(status);
    request.setType(failureType(error.getType()));
    request.setCode(rpcFailureCode(error).c_str()); request.setDetail(boundedDetail(error));
    auto result = co_await request.send();
    KJ_REQUIRE(status == 0 || !result.hasHttp(), "CONTROL cannot replace a started response");
    if (!completed && result.hasHttp()) {
      co_return IngressFailureResolution{factory.capnpToKj(result.getHttp())};
    }
    co_return IngressFailureResolution{};
  }

  static std::unique_ptr<Reservation> requireReservation(std::unique_ptr<Reservation> memory) {
    KJ_REQUIRE(memory != nullptr, "node execution HTTP policy memory");
    return memory;
  }
  // Outstanding reports retain this owner and its reservation until settled.
  std::unique_ptr<Reservation> memory;
  v1::rpc::IngressExecutionControl::Client control;
  std::shared_ptr<PublicExecution> local;
  capnp::HttpOverCapnpFactory& factory;
  kj::Timer& timer;
  kj::TaskSet& background;
  kj::ForkedPromise<void> exit;
  uint64_t completedAt = 0;
  uint16_t lateResponseStatus = 0;
  uint64_t rpcCalls = 0;
  uint64_t rpcPlainFailures = 0;
  struct FailureCount {
    uint64_t count;
    std::unique_ptr<NativeExecutionByteCredit> credit;
  };
  std::map<std::string, FailureCount> rpcFailures;
  bool rpcReleased = false, rpcReporting = false, rpcReportFailed = false;
  bool openingWatched = false, wrapped = false, classified = false, completed = false, upgradeWithdrawn = false;
};

inline const uint64_t IngressExecutionHttp::CLIENT_BYTES =
    sizeof(IngressExecutionHttp) + sizeof(IngressExecutionHttp::Reservation);

}  // namespace coworkerd
