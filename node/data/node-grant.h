#pragma once

#include "bucket-terms.h"
#include "../catalog/namespace-owner.h"

namespace coworkerd::data {

// One binding for one shard on the control loop. The node owns a single
// dispatch, including for pending grants, recovery and alarm revocations.
// It outlives this binding and all checks that borrow it.
class NodeGrant {
public:
  NodeGrant(catalog::NamespaceDispatch& dispatch, Shard shard, std::string tenant)
      : dispatch(dispatch), shard(std::move(shard)), tenant(std::move(tenant)) {}
  KJ_DISALLOW_COPY_AND_MOVE(NodeGrant);

  state::NamespaceReader& reader() const { return dispatch.checkedReader(); }

  TermChecks bind(TermChecks checks) const {
    checks.active = [this] { return state::namespaceActive(reader(), shard.namespaceId, tenant); };
    checks.grant = [this](TermChecks::Attempt attempt) {
      return dispatch.createTerm(shard, tenant, std::move(attempt));
    };
    return checks;
  }

  // Call only after establishing the winning OPEN. The owner supplies
  // one synchronous check of lease, current term and absence of release.
  kj::Promise<bool> adopt(Term term, std::function<bool()> eligible) {
    KJ_REQUIRE(bool(eligible));
    auto result = co_await dispatch.adopt(shard, term, eligible);
    auto owner = std::get_if<catalog::NamespaceOwner>(&result);
    if (!owner) co_return false;
    if (owner->registration.tenantId != tenant || !eligible()) {
      dispatch.release(shard, term);
      co_return false;
    }
    co_return true;
  }

  void release(Term term) { dispatch.release(shard, term); }

private:
  catalog::NamespaceDispatch& dispatch;
  Shard shard;
  std::string tenant;
};

}  // namespace coworkerd::data
