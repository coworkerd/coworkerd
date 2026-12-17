#pragma once

#include "../catalog/runtime-consumers.h"

namespace coworkerd::data {

// A restoring database is absent from ordinary namespace dispatch. A
// private owner can pin the tenant for exactly this reservation. The pin
// keeps the slot resident, never the authority to use an older revision.
class RestoreGrant final: private catalog::TenantAccess::WithdrawalObserver {
public:
  static kj::Promise<std::shared_ptr<RestoreGrant>> bind(state::NamespaceReader& reader,
      catalog::TenantAccess& tenants, catalog::CatalogSource& source, std::string tenant,
      std::string name, std::string destination, std::string operation) {
    auto record = co_await reader.registration(destination);
    KJ_REQUIRE(record.has_value() && record->tenantId == tenant && record->namespaceId == destination &&
        record->kind == state::NamespaceRegistration::DATABASE && record->shards == 1024,
        "unregistered restore destination");
    auto loaded = co_await tenants.byId(tenant);
    auto ticket = std::get_if<catalog::Tenant>(&loaded);
    KJ_REQUIRE(ticket && *ticket && tenants.isCurrent(*ticket), "restore tenant unavailable");
    auto& m = (*ticket)->manifest;
    auto it = m.databases.find(name);
    KJ_REQUIRE(m.tenantId == tenant && m.status == "active" && it != m.databases.end(),
        "missing restore reservation");
    auto& db = it->second;
    KJ_REQUIRE(db.id == destination && db.shards == record->shards && db.status == "restoring" &&
        db.restore && !db.restoreReceipt && db.restore->operationId == operation,
        "inactive restore reservation");
    catalog::RuntimeSeed seed{tenant, name, destination, operation, *db.restore};
    auto result = std::shared_ptr<RestoreGrant>(new RestoreGrant(
        reader, tenants, source, *ticket, std::move(*record), std::move(seed)));
    KJ_REQUIRE(co_await result->confirm(), "restore reservation withdrawn");
    co_return result;
  }

  ~RestoreGrant() { tenants.unpin(seed.tenant); }
  KJ_DISALLOW_COPY_AND_MOVE(RestoreGrant);

  const state::NamespaceRegistration record;
  const catalog::RuntimeSeed seed;

  Shard shard() const {
    return {seed.destination, shardOf(state::databaseRootId(seed.destination), record.shards)};
  }

  bool current() const {
    return !revoked && (republished || tenants.isCurrent(ticket));
  }

  // Read both the registration and the latest published manifest. The
  // owner must also check its local grant at each actual send.
  kj::Promise<bool> confirm() const {
    return catalog::tryRuntimeSeedWrite(reader, source, seed, seed,
        [this] { return current() ? ticket : catalog::Tenant{}; },
        [this](catalog::RuntimeSeed checked) -> kj::Promise<bool> {
      co_return checked == seed && current();
    });
  }

  kj::Promise<bool> create(std::function<kj::Promise<bool>()> send) const {
    if (!(co_await confirm())) co_return false;
    auto attempt = [&]() -> kj::Promise<bool> {
      if (!current()) co_return false;
      co_return co_await send();
    };
    if (!(co_await state::createNamespaceTerm(reader, seed.destination, seed.tenant, attempt))) co_return false;
    co_return co_await confirm();
  }

  kj::Promise<state::Manifest> read(std::string tenant) const {
    KJ_REQUIRE(tenant == seed.tenant);
    auto fresh = co_await source.read(std::move(tenant));
    KJ_REQUIRE(fresh.has_value() && fresh->tenantId == seed.tenant && fresh->status == "active" && current(),
        "missing restore tenant");
    auto it = fresh->databases.find(seed.database);
    KJ_REQUIRE(it != fresh->databases.end() && it->second.id == seed.destination &&
        it->second.status == "restoring" && it->second.restore == seed.intent &&
        !it->second.restoreReceipt, "changed restore reservation");
    co_return std::move(*fresh);
  }

  bool activated(const catalog::NamespaceOwner& owner) const {
    if (owner.registration != record || owner.classOrDatabase != seed.database ||
        !owner.tenant || !tenants.isCurrent(owner.tenant)) return false;
    auto& databases = owner.tenant->manifest.databases;
    auto it = databases.find(seed.database);
    return it != databases.end() && it->second.id == seed.destination && it->second.status == "active" &&
        !it->second.restore && it->second.restoreReceipt == seed.intent && it->second.restoredAtUnixMs.value_or(0);
  }

private:
  // The change feed can reinstall the exact immutable revision loaded
  // for a warm reservation. Only the catalog's synchronous publication
  // can replace pointer identity, and no later view can revive a fence.
  void withdrawn(const std::string& id) noexcept override {
    if (id == seed.tenant) revoked = true;
  }
  void replaced(const state::Manifest& m) noexcept override {
    if (revoked || m.tenantId != seed.tenant) return;
    auto& original = ticket->manifest;
    auto it = m.databases.find(seed.database);
    if (m.status != "active" || m.revision != original.revision || m.computation != original.computation ||
        it == m.databases.end() || it->second.status != "restoring" || it->second.id != seed.destination ||
        it->second.shards != record.shards || it->second.restore != seed.intent || it->second.restoreReceipt) {
      revoked = true;
      return;
    }
    republished = true;
  }

  RestoreGrant(state::NamespaceReader& reader, catalog::TenantAccess& tenants,
      catalog::CatalogSource& source, catalog::Tenant ticket, state::NamespaceRegistration record,
      catalog::RuntimeSeed seed)
      : WithdrawalObserver(tenants), record(std::move(record)), seed(std::move(seed)),
        reader(reader), tenants(tenants), source(source),
        ticket(std::move(ticket)) {
    tenants.pin(this->ticket);
  }
  state::NamespaceReader& reader;
  catalog::TenantAccess& tenants;
  catalog::CatalogSource& source;
  catalog::Tenant ticket;
  bool republished = false, revoked = false;
};

}  // namespace coworkerd::data
