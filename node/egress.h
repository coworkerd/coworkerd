#pragma once

#include "config.h"
#include "egress-destination.h"
#include "invocation-contract.h"
#include "outbound-policy.h"

#include <kj/async-io.h>
#include <kj/compat/http.h>

#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <vector>

// Tenant Workers' outbound requests reach the node's egress socket from the threaded kernel
// in proxy form, with the full destination URL in the request line and this header:
//
//   x-coworkerd-egress-source: <the process's egress token> {"workerId":...,"versionId":...}
//
// workerId is the Worker's full name, <tenant>/<worker>; its tenant is the one the limits, the rules and the
// metering are kept for.
// The token is the one this node gave the threaded process at launch. Only the kernel holds
// it, no tenant code can read it, so a request without a live process's token is not from a runtime and is refused
// (rule unknown-source). The service then, per request: the tenant's limits (in flight, per second); the rules on the
// name; the node's own resolution of the name, every address checked and the connection pinned to the checked
// addresses; TLS by the node (the system's roots and egress.caFile); the bytes of both bodies metered for the tenant.
// A refusal is answered with the header x-coworkerd-egress-error ("EGRESS_DENIED: <rule>" or "EGRESS_FAILED: <class>"),
// which the runtime throws to the tenant as an Error; a destination's own header of that name never reaches it.
namespace coworkerd {

// The process an egress token belongs to.
struct EgressSource {
  std::string processId;
  uint64_t generation = 0;
  bool durable = false;
};

struct EgressInvocation {
  InvocationExecutionSource execution;
  std::string invocationId;
  bool durable = false;
  bool actorOwned = false;
};

enum class EgressDebit { charged, exhausted, expired, unknownSource, outboundUnavailable };

// The actor root's budget is selected and charged at admission, independently
// of whether the governing event ends before the policy is allocated.
struct EgressCharge {
  EgressCharge(EgressDebit result, std::optional<InvocationBudget> actorBudget = std::nullopt)
      : result(result), actorBudget(std::move(actorBudget)) {}
  EgressDebit result;
  std::optional<InvocationBudget> actorBudget;
};

struct EgressPolicyDispatch {
  kj::Own<kj::HttpService> service;
  std::string version;
};

// What the node knows at this moment of the tenant whose code holds a raw connection.
struct EgressStanding {
  bool deleted = false, privateNetwork = false;
  bool outbound = false;  // an outbound Worker is attached
};

struct EgressRoute {
  // Select the source once. Debit after resource admission, against
  // the same tenant and attachment used for dispatch.
  std::function<EgressCharge(const EgressInvocation&)> charge;
  bool privateNetwork = false;
  // For a durable process: whether this node still holds the caller's object, as far as the node knows by itself. Raw
  // connections ask it while they are open. Empty for stateless calls.
  std::function<bool()> held;
  // The call goes on with what it was admitted with, and raw connections outlive what was decided then: they ask this when
  // they are opened and while they are open. From memory alone. Nothing when the node knows nothing now, which changes
  // nothing.
  std::function<std::optional<EgressStanding>()> standing;
  std::shared_ptr<OutboundEgressOperation> operation;
  std::string policyWorker;
  uint64_t attachmentRevision = 0;
  std::function<EgressPolicyDispatch(std::shared_ptr<OutboundEgressOperation>, double deadline,
      const EgressCharge&)> policy;
};

class NativeExecutionByteBudget;
struct InvocationSocketBudget;

class EgressService final: public kj::HttpService {
public:
  // `clusterEndpoints`: the cluster's own endpoints this node knows (members, the object store, its own listeners), in the
  // forms of egress::EgressDestinations, asked at every refresh. `source`: the process holding an egress token, if any.
  // `route`: selects the caller's debit and policy before DNS or upstream I/O. `metered`: each part of
  // either body as it passes, for the tenant's usage (TenantUsage::egress). `lookup`: replaced only by tests.
  EgressService(const EgressConfig& config, std::string serverId, kj::Network& network, kj::Timer& timer,
      const kj::HttpHeaderTable& headerTable, std::function<std::vector<std::string>()> clusterEndpoints,
      std::function<std::optional<EgressSource>(const std::string&)> source,
      std::function<EgressRoute(const EgressInvocation&)> route,
      std::function<void(const std::string& tenant, uint64_t bytes)> metered = {},
      std::shared_ptr<NativeExecutionByteBudget> memory = {},
      std::shared_ptr<InvocationSocketBudget> sockets = {},
      egress::Lookup lookup = {});
  ~EgressService() noexcept(false);

  kj::Promise<void> request(kj::HttpMethod method, kj::StringPtr url, const kj::HttpHeaders& headers,
      kj::AsyncInputStream& requestBody, Response& response) override;
  // Serves the egress socket: request() for fetch(), and CONNECT for raw TCP (egress-tcp.h), which needs more of its
  // connection than a kj::HttpServer in front of this service would leave it (egress-connection.h).
  kj::Promise<void> listen(kj::ConnectionReceiver& socket);
  kj::Promise<void> serve(kj::Own<kj::AsyncIoStream> connection);
  // The node leaves: ends the raw connections, and resolves when their targets know it, after a second at most.
  kj::Promise<void> endConnections(std::string reason);

  // Refreshes the cluster's addresses (resolving their names) every few seconds; the first refresh completes before
  // any request is checked.
  kj::Promise<void> run();
  // The state endpoint's `egress` section.
  std::string json() const;
  // The metered bytes of a tenant on this node since it started (both bodies, both directions); `metered` gets the same
  // bytes for the hourly usage rows (egressBytes).
  uint64_t egressBytes(const std::string& tenant) const;

  // Parses every rule of the configuration; throws naming the first bad one (the node's start, `coworkerd check`).
  static void check(const EgressConfig& config);

  struct Impl;

private:
  kj::Own<Impl> impl;
};

}  // namespace coworkerd
