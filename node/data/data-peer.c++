#include "data-peer.h"

#include <algorithm>

namespace coworkerd::data {
namespace {

bool scopeValid(const Shard& shard, Term previous) {
  return shard.namespaceId.size() == 64 &&
      shard.namespaceId.find_first_not_of("0123456789abcdef") == std::string::npos &&
      previous.generation == WRITE_GENERATION &&
      previous.number != 0 && previous.number <= UINT32_MAX;
}

bool equal(kj::StringPtr field, const std::string& value) {
  return std::string_view(field.begin(), field.size()) == value;
}

class Incoming final: public FinishReceiver {
public:
  Incoming(PartnerLog& log, DataConnection binding)
      : FinishReceiver(std::move(binding)), log(log),
        receiver(AppendReceiver::bind(log, {this->binding.expected, this->binding.remote,
          [this](rpc::Sender::Reader sender) { return accepts(sender); },
          [this](const PartnerPosition& pos) { return current() && this->binding.accepts(pos); },
          this->binding.nowMs, this->binding.generations})) {}

  void disconnect() {
    FinishReceiver::disconnect();
    receiver.disconnect();
  }

private:
  PartnerLog& log;
  AppendReceiver receiver;

  kj::Promise<void> openDataLog(OpenDataLogContext context) override {
    context.getResults().setSink(receiver.open(context.getParams().getOwner()));
    return kj::READY_NOW;
  }

  kj::Promise<void> partnerStopping(PartnerStoppingContext context) override {
    auto params = context.getParams();
    KJ_REQUIRE(accepts(params.getPartner()), "unrelated stopping notice");
    auto notice = params.getNotice();
    if (notice.isLeaving()) {
      binding.stopping(remote(), std::nullopt);
    } else {
      KJ_REQUIRE(notice.isRestarting() && notice.getRestarting(), "invalid restart deadline");
      binding.stopping(remote(), notice.getRestarting());
    }
    return kj::READY_NOW;
  }

  kj::Promise<PartnerPage> readPage(FinishRequest proof, std::string cursor, uint32_t limit) override {
    return log.finish(std::move(proof.shard), proof.previous,
        {WRITE_GENERATION, proof.previous.number + 1}, std::move(cursor), limit);
  }
};

}  // namespace

FinishReceiver::FinishReceiver(DataConnection connection): binding(std::move(connection)) {
  auto& b = binding;
  KJ_REQUIRE(b.pageSize && b.local.nodeEpoch && !b.local.nodeId.empty() &&
      b.remote.matches(b.expected, b.remote.registration.memberId) &&
      b.remote.registration.memberId != b.local.nodeId && !b.instance.empty() &&
      b.generations.compatible() && b.current, "incompatible data connection");
}

bool FinishReceiver::accepts(rpc::Sender::Reader claimed) const {
  return current() && equal(claimed.getNodeId(), binding.remote.registration.memberId) &&
      claimed.getNodeEpoch() == binding.remote.epoch &&
      equal(claimed.getInstance(), binding.instance) &&
      claimed.getDestinationEpoch() == binding.local.nodeEpoch &&
      equal(claimed.getClusterId(), binding.expected.clusterId);
}

kj::Promise<void> FinishReceiver::keepAlive(KeepAliveContext) {
  KJ_REQUIRE(current() && binding.ping, "expired data connection");
  binding.ping();
  return kj::READY_NOW;
}

kj::Promise<void> FinishReceiver::finishTerm(FinishTermContext context) {
  auto params = context.getParams();
  KJ_REQUIRE(accepts(params.getSender()) && binding.authorize, "unrelated finish sender");
  auto request = params.getRequest();
  auto old = request.getPrevious();
  auto ns = old.getNamespaceId();
  KJ_REQUIRE(ns.size() == 64, "invalid namespace");
  Shard shard{{ns.begin(), ns.size()}, old.getShard()};
  Term previous{old.getGeneration(), old.getTerm()};
  KJ_REQUIRE(scopeValid(shard, previous), "invalid finish scope");
  auto bytes = request.getCursor().asChars();
  std::string cursor;
  if (bytes.size()) cursor.assign(bytes.begin(), bytes.size());
  context.releaseParams();

  FinishRequest proof{shard, previous, remote(), binding.instance, binding.local.nodeId};
  if (!(co_await binding.authorize(proof)) || !current()) {
    context.getResults().initResult().setRefused("inactive finish request");
    co_return;
  }
  // PartnerLog owns a durable refusal and all uploads even when the
  // connection goes away while awaiting the first page.
  auto page = co_await readPage(std::move(proof), std::move(cursor), binding.pageSize);
  KJ_REQUIRE(current() && page.nodeId == binding.local.nodeId && page.shard == shard &&
      page.term == previous && page.databases.size() <= binding.pageSize, "stale finish answer");
  auto result = context.getResults().initResult().initFinished();
  auto term = result.initPrevious();
  term.setNamespaceId(shard.namespaceId.c_str());
  term.setShard(shard.number);
  term.setGeneration(previous.generation);
  term.setTerm(previous.number);
  auto entries = result.initDatabases(page.databases.size());
  for (uint32_t i = 0; i < entries.size(); ++i) {
    entries[i].setObjectId(page.databases[i].object.objectId.c_str());
    entries[i].setNumber(page.databases[i].number);
  }
  result.setNext(kj::arrayPtr(page.next.data(), page.next.size()).asBytes());
}

kj::Promise<void> serveDataPeer(kj::AsyncIoStream& stream, RpcMessageCounts& messages,
    PartnerLog& log, DataConnection binding) {
  auto incoming = kj::heap<Incoming>(log, std::move(binding));
  auto& session = *incoming;
  CoarseTwoPartyServer server(rpc::DataPeer::Client(kj::mv(incoming)));
  KJ_DEFER(session.disconnect());
  co_await server.accept(stream, &messages);
}

}  // namespace coworkerd::data
