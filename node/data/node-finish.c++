#include "node-finish.h"
#include "node-sessions.h"

namespace coworkerd::data {

PartnerRound::Hooks NodeFinish::bind(const TermRecord& successor, const state::Bucket& expected,
    std::function<bool(const TermRecord&)> current, PartnerRound::Local local, Submit submit) const {
  KJ_REQUIRE(bool(local) && resolve && current && submit && timeout > 0 * kj::SECONDS);
  return {std::move(current), std::move(local), {},
    [resolve = resolve, successor, expected, submit = std::move(submit)](const std::string& id)
        -> PartnerRound::ReadPage {
      auto target = resolve(id);
      KJ_REQUIRE(target.has_value() && target->matches(expected, id), "unknown finish partner");
      return [successor, target = std::move(*target), submit, prior = std::optional<FinishLink>{}]
          (Term previous, std::string cursor) mutable -> kj::Promise<PartnerPage> {
        KJ_REQUIRE(prior.has_value() == !cursor.empty() && (!prior || prior->current()),
            "expired finish continuation");
        auto request = std::make_shared<const FinishTransfer>(FinishTransfer{
            successor, target, previous, std::move(cursor), std::move(prior)});
        auto reply = co_await submit(std::move(request));
        KJ_REQUIRE(reply.link.current(), "lost finish connection");
        prior = std::move(reply.link);
        co_return std::move(reply.page);
      };
    }};
}

kj::Promise<FinishReply> NodeSessions::finish(std::shared_ptr<const FinishTransfer> request,
    TransferGate gate, std::function<bool()> held) const {
  KJ_REQUIRE(bool(request) && request->successor.owner == binding->local &&
      request->successor.instance == binding->instance, "unrelated takeover candidate");
  auto& next = request->successor;
  auto& prior = request->prior;
  KJ_REQUIRE(request->previous.generation == WRITE_GENERATION && request->previous.number &&
      request->previous.number < next.number && prior.has_value() == !request->cursor.empty(),
      "invalid partner page request");
  auto current = [&] { return gate.current() && held() && (!prior || prior->current()); };
  KJ_REQUIRE(current(), "withdrawn partner request");
  auto cluster = binding->expected.clusterId;
  FinishLink link{{}, gate.registrations};
  auto peer = co_await open(binding, request->target, &link.connection);
  // Opening the pooled session may have replaced the connection. Do
  // not give a cursor to a new socket, even at the same address/epoch.
  KJ_REQUIRE(current() && peer.current() && link.current() && (!prior ||
      (!link.connection.owner_before(prior->connection) && !prior->connection.owner_before(link.connection))),
      "changed connection during partner finish");
  auto page = co_await requestFinishPage(peer, cluster, next, request->previous, request->cursor);
  KJ_REQUIRE(current() && peer.current() && link.current(), "expired partner page");
  co_return FinishReply{std::move(page), std::move(link)};
}

}  // namespace coworkerd::data
