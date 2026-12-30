#pragma once

#include "bucket-tenant-storage.h"
#include "state/bucket-claim-directory.h"
#include "tenancy.h"

namespace coworkerd::control {

// One serial operation including its retries. Construct before the
// TenantStore and bind once to the store that uses this adapter.
template <typename Objects>
class BucketClaims final: public state::ClaimStore {
  using Claim = state::Claim;
public:
  BucketClaims(BucketTenantStorage<Objects>& storage, std::string defaultHost)
      : storage(storage), directory(storage.objects), defaultHost(std::move(defaultHost)) {
    // The default route reserves no DNS name. Accept its sentinel only
    // here, never in a tenant's hostname claims.
    KJ_REQUIRE(this->defaultHost == "*" || hostnameValid(this->defaultHost), "invalid default host");
    KJ_REQUIRE(storage.local.role == state::MemberFeatures::CONTROL_PLANE ||
        storage.local.role == state::MemberFeatures::TOOL, "expected a control writer");
  }
  KJ_DISALLOW_COPY_AND_MOVE(BucketClaims);

  void bind(TenantStore& store) {
    KJ_REQUIRE(!tenants, "hostname writer already bound");
    notices.emplace(store.claimLog(storage, *this));
    tenants = &store;
  }

  bool isDefaultHostname(std::string_view host) const override { return host == defaultHost; }
  void sequenceExhausted() override { storage.exhaustedCounter = "hostname sequence exhausted"; }

  kj::Promise<std::optional<Claim>> largest(std::string host) override {
    return state::largestClaim(directory, std::move(host));
  }

  kj::Promise<std::optional<Claim>> readClaim(std::string host, uint64_t sequence) override {
    return directory.readClaim(std::move(host), sequence);
  }

  kj::Promise<std::optional<state::Manifest>> current(std::string id) override {
    KJ_REQUIRE(tenants != nullptr, "missing tenant reader");
    return tenants->read(std::move(id));
  }

  // An interrupted conditional revision retains its own proposal. Resolve
  // it before resuming the higher-level operation or drawing a new number.
  bool pendingPair() const { return pending.has_value() && !uncertain; }
  kj::Promise<bool> resumePair() {
    KJ_REQUIRE(pending.has_value() && !busy && !uncertain, "no resumable hostname edit");
    busy = true;
    KJ_DEFER(busy = false);
    auto& attempt = pending->attempt;
    bool retry = attempt.has_value();
    std::variant<bool, LateRevision> result;
    try {
      result = co_await tenants->changePair(pending->edit, attempt);
    } catch (kj::Exception& error) {
      // Hostname repair can fail before its caller even has a proposal.
      // Only the pair writer knows the key it actually tried.
      if (attempt && (retry || attempt->confirmed || isWriteOutcomeUnknown(error))) {
        const auto& m = attempt->revision.manifest;
        state::markTenantRevisionUnknown(error, {m.tenantId, m.revision});
      }
      throw;
    }
    if (auto late = std::get_if<LateRevision>(&result)) {
      uncertain = true;
      try {
        co_await tenants->read(late->key.tenantId);
        failConflict("late hostname revision");
      } catch (kj::Exception& error) {
        state::markTenantRevisionUnknown(error, late->key);
        throw;
      }
    }
    bool changed = std::get<bool>(result);
    if (changed) {
      listed.reset();
      if (pending->edit.after) {
        listed.emplace(Listed{*pending->edit.after, pending->attempt->revision.manifest.revision});
      }
    }
    pending.reset();
    co_return changed;
  }

private:
  BucketTenantStorage<Objects>& storage;
  state::BucketClaimDirectory<Objects> directory;
  const std::string defaultHost;
  TenantStore* tenants = nullptr;
  std::optional<state::ChangeWriter> notices;
  struct Pending {
    TenantStore::PairChange edit;
    std::optional<Publication> attempt;
  };
  std::optional<Pending> pending;
  struct Listed {
    Claim claim;
    uint64_t revision;
    bool matches(const Claim& other) const {
      return claim.tenantId == other.tenantId && claim.hostname == other.hostname &&
          claim.number == other.number && claim.sequence == other.sequence;
    }
  };
  std::optional<Listed> listed;
  bool busy = false, uncertain = false;

  void validate(const Claim& claim) const {
    KJ_REQUIRE(tenants && !uncertain && !pending && !isDefaultHostname(claim.hostname),
        "unavailable hostname writer");
    KJ_REQUIRE(claim.tenantId != "default" || storage.local.role == state::MemberFeatures::TOOL,
        "only the tool may edit the system tenant");
  }

  std::string randomNumber() override { return state::freshClaimNumber(); }

  kj::Promise<bool> edit(TenantStore::PairChange change) {
    validate(change.before ? *change.before : *change.after);
    if (change.after) state::encodeClaim(*change.after);
    if (change.before && change.after) {
      auto& from = *change.before;
      auto& to = *change.after;
      KJ_REQUIRE(from.tenantId == to.tenantId && from.hostname == to.hostname &&
          from.number != to.number && from.sequence < to.sequence, "invalid hostname replacement");
    }
    pending.emplace(Pending{std::move(change), {}});
    KJ_DEFER(if (pending && !pending->attempt && !uncertain) pending.reset());
    co_return co_await resumePair();
  }

  kj::Promise<bool> listPair(Claim claim) override {
    return edit({{}, std::move(claim)});
  }
  kj::Promise<bool> replacePair(Claim expected, Claim replacement) override {
    return edit({std::move(expected), std::move(replacement)});
  }
  kj::Promise<bool> removePair(Claim expected) override {
    return edit({std::move(expected), {}});
  }

  kj::Promise<bool> createOnce(Claim claim) override {
    validate(claim);
    auto body = state::encodeClaim(claim);
    auto name = state::key(state::HostnameKey{claim.hostname, claim.sequence});
    co_await storage.prepareChange(name);
    co_await storage.checkWriter();
    auto result = co_await storage.objects.createOnce(std::move(name), std::move(body));
    co_return result.created;
  }

  kj::Promise<void> publishHints(Claim claim) override {
    validate(claim);
    auto owner = co_await current(claim.tenantId);
    requireStorage(owner && state::ownsHostname(claim, *owner), "hostname pair no longer current");
    auto hint = state::key(state::HostnameKey{claim.hostname, {}});
    auto bytes = state::encodeCurrentHint(claim.sequence);
    co_await storage.checkWriter();
    co_await storage.objects.put(std::move(hint), std::move(bytes));
    state::Change change;
    // The ordinary TenantStore edit can still have more claims to
    // finish. Only the standalone pair operation owns a revision here.
    bool standalone = listed && listed->matches(claim);
    if (standalone) {
      change.revisions.emplace(claim.tenantId, listed->revision);
    }
    change.claimedHostnames.push_back(claim.hostname);
    co_await storage.checkWriter();
    // ChangeWriter finishes any unresolved append at its original key
    // before allocating a fresh position, including for an identical add.
    co_await notices->append(std::move(change));
    co_await storage.settled(state::key(state::HostnameKey{claim.hostname, claim.sequence}));
    if (standalone) {
      co_await storage.settled(state::key(state::ManifestKey{claim.tenantId, listed->revision}));
      listed.reset();
    }
  }
};

}  // namespace coworkerd::control
