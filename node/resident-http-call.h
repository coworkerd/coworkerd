#pragma once

#include "catalog/worker-source.h"
#include "egress.h"
#include "resident-http-account.h"
#include "invocation-leases.h"
#include "support.h"
#include <unordered_map>

namespace coworkerd::resident_http {

// The lane publishes the admitted source before the first byte of RUN.
// CONTROL materializes exactly one budget for outbound and binding calls.
// Only the first drain timestamp and a cross-thread notification travel
// back to CONTROL. In particular the request timer never belongs to ingress.
class DirectCall final {
  using Source = std::shared_ptr<const coworkerd::catalog::WorkerSource>;
  using Lease = coworkerd::InvocationLeaseState;
  static inline std::mutex mutex;
  static inline std::unordered_map<std::string_view, DirectCall*> active;
  static constexpr std::string_view prefix = "http-invocation-";
  char key[32];
  const Source source;
  const std::shared_ptr<Report> instance;
  const double deadline;
  std::shared_ptr<Lease> lease;
  struct Drain {
    double at;
    bool abandoned;
    void apply(RequestLease& caller) const {
      auto time = kj::origin<kj::TimePoint>() + static_cast<int64_t>(at * 1000000) * kj::NANOSECONDS;
      if (abandoned) caller.abandonAt(time);
      else caller.beginDrainAt(time);
    }
  };
  std::optional<Drain> drain;
  // A control-side child may outlive the lane, but the lane cannot retain
  // the last strong reference to KJ objects created on CONTROL.
  std::weak_ptr<RequestLease> children;
  kj::Own<kj::CrossThreadPromiseFulfiller<Drain>> notify;

  static DirectCall* findLocked(std::string_view id) {
    if (!id.starts_with(prefix)) return nullptr;
    id.remove_prefix(prefix.size());
    if (id.size() != 32) return nullptr;
    auto pos = active.find(id);
    return pos == active.end() ? nullptr : pos->second;
  }

  std::shared_ptr<Lease> parentLocked() {
    if (!source || !instance || source->attached() || source->needsPolicy() || instance->closed.load()) return {};
    if (!lease) {
      const auto& pin = source->loaderPin();
      if (pin.workerId != instance->worker) return {};
      Lease root{"http-tree-" + std::string(key, sizeof(key)), {instance->allowance, 0}, 0, deadline, {}, {}};
      root.executionSource = InvocationExecutionSource{pin.workerId, pin.versionId,
                                                       instance->process, instance->generation};
      root.workerSource = source;
      root.presentedExpiresAtMonotonicMs = deadline;
      lease = std::make_shared<Lease>(std::move(root));
    }
    lease->held = !drain;
    if (drain) lease->expiresAtMonotonicMs = drain->at + REQUEST_DRAIN_LIMIT / kj::MILLISECONDS;
    return lease;
  }

  std::shared_ptr<RequestLease> childScopeLocked(kj::Timer& timer) {
    auto scope = children.lock();
    if (!scope) {
      scope = std::make_shared<RequestLease>(timer);
      children = scope;
      if (!drain) {
        auto event = kj::newPromiseAndCrossThreadFulfiller<Drain>();
        scope->watchCaller(kj::mv(event.promise).then([weak = children](Drain end) {
          if (auto caller = weak.lock()) end.apply(*caller);
        }));
        notify = kj::mv(event.fulfiller);
      }
    }
    return scope;
  }

 public:
  DirectCall(const char* tokens, Source source, std::shared_ptr<Report> instance, double deadline)
      : source(std::move(source)), instance(std::move(instance)), deadline(deadline) {
    std::copy_n(tokens, sizeof(key), key);
    std::lock_guard lock(mutex);
    KJ_REQUIRE(active.emplace(std::string_view(key, sizeof(key)), this).second, "duplicate HTTP invocation");
  }
  DirectCall(const DirectCall&) = delete;
  ~DirectCall() {
    {
      std::lock_guard lock(mutex);
      active.erase(std::string_view(key, sizeof(key)));
    }
    if (notify.get() != nullptr) notify->fulfill(Drain{monotonicTimeMs(), false});
  }

  void beginDrain(double now, bool abandoned = false) {
    kj::Own<kj::CrossThreadPromiseFulfiller<Drain>> pending;
    {
      std::lock_guard lock(mutex);
      if (drain) return;
      drain = Drain{now, abandoned};
      pending = kj::mv(notify);
    }
    if (pending.get() != nullptr) pending->fulfill(Drain{now, abandoned});
  }

  static std::shared_ptr<Lease> lookup(const coworkerd::EgressInvocation& call) {
    if (call.actorOwned || call.durable || !call.invocationId.starts_with(prefix)) return {};
    std::lock_guard lock(mutex);
    auto* entry = findLocked(call.invocationId);
    auto root = entry ? entry->parentLocked() : nullptr;
    if (!root || !root->matchesExecution(call.execution)) return {};
    return root;
  }

  struct Parent {
    std::shared_ptr<Lease> root;
    std::shared_ptr<RequestLease> scope;

    double childDeadline(double now, double limitMs) const {
      return std::min(root->childDeadline(now, limitMs), now + limitMs);
    }
  };

  // Object bindings and ctx.exports present the admitted loader pin. A
  // declared Service Binding uses a stored pin and cannot take this path.
  enum class Binding { OBJECT, LOOPBACK };
  static Parent bindingParent(const std::string& id, const std::string& tree,
      const VersionPin& caller, double expires, double now, const std::string& server, kj::Timer& timer,
      Binding binding) {
    if (!id.starts_with(prefix)) return {};
    std::unique_lock lock(mutex);
    auto* entry = findLocked(id);
    if (!entry || !entry->source || caller != entry->source->loaderPin()) return {};
    if (binding == Binding::LOOPBACK && !entry->source->matchesLoopbackPin(caller)) return {};
    if (binding == Binding::OBJECT && entry->source->version().durableObjects.empty()) return {};
    auto root = entry->parentLocked();
    if (!validBindingParent(root.get(), tree, expires, now)) return {};
    if (!root->pins) {
      const auto& pin = entry->source->bound().pin;
      root->pins = std::make_shared<const VersionPins>(VersionPins{{pin.workerId, pin}});
      root->ingressServerId = server;
    }
    if (root->ingressServerId != server) return {};
    auto scope = entry->childScopeLocked(timer);
    auto ending = entry->drain;
    lock.unlock();
    // A Binding can beat the notification to CONTROL. Preserve the original
    // instant and never invoke a caller observer under the publication lock.
    if (ending) ending->apply(*scope);
    if (scope->isClosed()) return {};
    return {std::move(root), std::move(scope)};
  }
};
}  // namespace coworkerd::resident_http
