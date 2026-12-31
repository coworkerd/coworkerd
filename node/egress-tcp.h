#pragma once

#include "egress.h"
#include "egress-connection.h"
#include "egress-destination.h"
#include "egress-tunnel.h"

#include <kj/compat/http.h>

#include <functional>
#include <list>
#include <map>
#include <memory>
#include <optional>
#include <string>

// Raw TCP for tenant code: the CONNECT requests on the node's egress socket (egress.h), one tunnel each.
//
// WHERE A DESTINATION IS DECIDED. connect() refuses before it resolves anything: an unknown source, mode off, the node's
// share, the invocation's subrequests, an attached outbound Worker, the tenant's limits, a destination without a valid
// port, and a port that neither list has (port 25 is in none). What is left goes to EgressDestinations::open(), the only
// way to a connection: it resolves once, checks every address and dials only those. The unconditional refusals (the
// cluster's own addresses, metadata, loopback, link-local, unspecified, reserved, and any of them inside an IPv6 form)
// are made there, before rule() is asked, and rule() cannot lift them. rule() is where the port lists enter: a public
// address takes tcpPublicPorts and nothing else, whatever the tenant was granted; a private one takes the grant and
// tcpPrivatePorts. The rule of fetch(), by which the grant opens every public port, is not used here.
//
// An answer is a 200 and then records (egress-records.h), or a refusal: another status with x-coworkerd-egress-error, as
// for fetch(), and proxy-status, from which the kernel takes the error's name for node:net.
namespace coworkerd {

// Who asks, as the source header and the process's token say.
struct EgressCaller {
  EgressInvocation invocation;
  std::string tenant = "-", workerId, versionId, processId = "-";
  bool known = false;
};

class EgressTcp final: private kj::TaskSet::ErrorHandler {
public:
  EgressTcp(const EgressConfig& config, std::string serverId, kj::Timer& timer, const kj::HttpHeaderTable& headerTable,
      egress::EgressDestinations& destinations, std::function<EgressRoute(const EgressInvocation&)> route,
      std::function<void(const std::string& tenant, uint64_t bytes)> metered,
      std::shared_ptr<NativeExecutionByteBudget> memory, std::shared_ptr<InvocationSocketBudget> sockets);
  ~EgressTcp() noexcept(false);
  KJ_DISALLOW_COPY_AND_MOVE(EgressTcp);

  // `connection`: the tunnel's bytes; `socket`: what is underneath them.
  kj::Promise<void> connect(kj::StringPtr authority, EgressCaller caller, kj::AsyncIoStream& connection,
      egress::KernelConnection& socket, kj::HttpService::ConnectResponse& response);
  // Ends every tunnel, and resolves when the last one has (within egress::Tunnel::NODE_END_LIMIT). None opens any more.
  kj::Promise<void> endAll(std::string reason);

  std::string json() const;

private:
  struct Ledger;
  struct Slot;
  struct Connection;
  struct Refusal {
    const char* code;
    std::string reason;
    uint32_t status;
    const char* proxyError;
  };
  void taskFailed(kj::Exception&& error) override;
  egress::Rule rule(uint16_t port, bool privateNetwork) const;
  std::string limit(Ledger& ledger);
  kj::Array<kj::byte> tryRecordBuffer() const;
  void refuse(kj::HttpService::ConnectResponse& response, Connection& connection, Refusal refusal);
  void log(Connection& connection);
  std::string objection(const Connection& connection) const;
  kj::Promise<void> watch(Connection& connection);
  kj::Promise<void> finish(kj::Own<Connection> connection);

  const EgressConfig config;
  const std::string serverId;
  kj::Timer& timer;
  const kj::HttpHeaderTable& headerTable;
  egress::EgressDestinations& destinations;
  std::function<EgressRoute(const EgressInvocation&)> route;
  std::function<void(const std::string&, uint64_t)> metered;
  std::shared_ptr<NativeExecutionByteBudget> memory, recordShare;
  std::shared_ptr<InvocationSocketBudget> sockets;
  std::map<std::string, std::shared_ptr<Ledger>> ledgers;
  std::list<Connection*> connections;
  uint64_t unknownSources = 0;
  std::string closing;  // the reason of endAll()
  // What is still to be delivered to a target whose tunnel the kernel has left.
  kj::TaskSet finishing;
};

}  // namespace coworkerd
