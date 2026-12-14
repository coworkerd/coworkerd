#include "restore-reservation.h"

#include "deployment.h"
#include "support.h"
#include "tenancy.h"

#include <kj/debug.h>
#include <kj/encoding.h>

namespace coworkerd::control {
namespace {

using namespace state;

RestorePosition position(const data::Bookmark& point) {
  return {point.database.object.objectId, point.database.number, point.through,
      point.checksum, point.imageSha256};
}

RestoreIntent intent(const RestoreOperation& op, const data::Bookmark& resolved) {
  KJ_REQUIRE(resolved.database == op.source && resolved.through > 0 &&
      (resolved.checksum >> 63) == 1 && resolved.hasImageDigest(), "invalid restore position");
  RestoreIntent result{op.operationId, op.source.object.namespaceId, {}, position(resolved)};
  if (auto time = std::get_if<int64_t>(&op.requested)) {
    result.requested = *time;
  } else {
    KJ_REQUIRE(std::get<data::Bookmark>(op.requested) == resolved, "different restore bookmark");
    result.requested = result.resolved;
  }
  return result;
}

// D1 has one named object in the fresh namespace and uses its own database.
// Only the namespace id recorded in the manifest determines this address.
data::Database destination(const std::string& id) {
  auto bytes = kj::decodeHex(kj::arrayPtr(id.data(), id.size()));
  KJ_REQUIRE(!bytes.hadErrors && bytes.size() == 32, "invalid destination namespace");
  std::string raw(bytes.asChars().begin(), bytes.size());
  return {{id, sha256Hex(raw + "name" + DATABASE_OBJECT_NAME)}, 0};
}

std::optional<RestoreBinding> lookup(const Manifest& m, const RestoreOperation& op) {
  KJ_REQUIRE(m.tenantId == op.tenantId && m.status == "active", "restore tenant unavailable");
  for (const auto& [name, db]: m.databases) {
    const auto& saved = db.restore ? db.restore : db.restoreReceipt;
    if (name != op.name) {
      KJ_REQUIRE(!saved || saved->operationId != op.operationId, "restore operation in use");
      continue;
    }
    KJ_REQUIRE(saved.has_value(), "restore name unavailable");
    const auto& p = saved->resolved;
    data::Bookmark bookmark{{{saved->sourceNamespaceId, p.objectId}, p.database},
        p.through, p.checksum, p.imageSha256};
    KJ_REQUIRE(*saved == intent(op, bookmark), "different restore intent");
    return RestoreBinding{{destination(db.id), std::move(bookmark)}, db.restoreReceipt.has_value()};
  }
  return std::nullopt;
}

void admit(const Manifest& m, const RestoreOperation& op) {
  auto count = m.databases.size();
  for (const auto& [name, worker]: m.workers) count += worker.namespaces.size();
  KJ_REQUIRE(!m.readOnly && count < m.quotas.durableObjectNamespaces, "cannot add restore namespace");
  for (const auto& [name, db]: m.databases) {
    if (db.id == op.source.object.namespaceId && db.status == "active") return;
  }
  KJ_FAIL_REQUIRE("restore source is not active");
}

kj::Promise<void> checkDatabase(NamespaceReader& reader, std::string id, std::string tenant) {
  auto entry = co_await reader.registration(id);
  KJ_REQUIRE(entry.has_value() && entry->namespaceId == id && entry->tenantId == tenant &&
      entry->kind == NamespaceRegistration::DATABASE && entry->shards == 1024,
      "invalid database registration");
  KJ_REQUIRE(!(co_await reader.deleted(id)) && (co_await reader.registration(id)) == entry,
      "database registration retired");
}

kj::Promise<Manifest> current(TenantStore& store, std::string tenant) {
  auto m = co_await store.read(tenant);
  KJ_REQUIRE(m.has_value(), "missing restore tenant");
  co_return std::move(*m);
}

void requireSame(const data::RestoreIO::Reservation& expected, const RestoreBinding& result) {
  KJ_REQUIRE(expected.target == result.reservation.target && expected.resolved == result.reservation.resolved,
      "restore binding changed");
}

}  // namespace

kj::Promise<RestoreBinding> reserveRestore(TenantStore& store, state::NamespaceReader& reader,
    RestoreOperation op, SelectRestore select, std::optional<data::RestoreIO::Reservation> expected) {
  KJ_REQUIRE(tenantName(op.name) && state::validRestoreOperationId(op.operationId), "invalid restore request");
  if (auto point = std::get_if<data::Bookmark>(&op.requested)) intent(op, *point);
  auto base = co_await current(store, op.tenantId);
  auto existing = lookup(base, op);
  if (!existing) {
    KJ_REQUIRE(!expected, "restore binding no longer exists");
    admit(base, op);
    co_await checkDatabase(reader, op.source.object.namespaceId, op.tenantId);
    auto selected = co_await select(op.source, op.requested);
    KJ_REQUIRE(selected.has_value() && selected->sourceNamespaceId == op.source.object.namespaceId &&
        selected->requested == op.requested, "restore point unavailable");
    auto saved = intent(op, selected->resolved);
    std::optional<Publication> attempt;
    auto result = co_await store.commit(op.tenantId, [&](const state::Manifest& latest) {
      // Another writer can win while selection or registration is pending.
      // Carry its exact binding on rebase, even if history has advanced.
      Revision edit{latest};
      if (lookup(latest, op)) return edit;
      admit(latest, op);
      // TenantStore replaces this placeholder with a fresh, registered
      // random id on every preparation against a new base (§6.1).
      auto slot = state::randomNamespaceId();
      edit.manifest.databases[op.name] = {{slot, latest.revision + 1, "restoring", 1024}, saved};
      edit.registrations.push_back({slot, op.tenantId, state::NamespaceRegistration::DATABASE, 1024, 0});
      return edit;
    }, attempt);
    // A late create has no authoritative result. Never expose the proposal,
    // including its registration, to the copy path.
    if (auto committed = std::get_if<state::Manifest>(&result)) existing = lookup(*committed, op);
    else existing = lookup(co_await current(store, op.tenantId), op);
    KJ_REQUIRE(existing.has_value(), "restore reservation unconfirmed");
  }
  if (expected) requireSame(*expected, *existing);
  co_await checkDatabase(reader, existing->reservation.target.object.namespaceId, op.tenantId);
  // Activation, abandonment or reuse may have raced the registration check.
  auto verified = lookup(co_await current(store, op.tenantId), op);
  KJ_REQUIRE(verified.has_value(), "restore destination released");
  requireSame(existing->reservation, *verified);
  co_return std::move(*verified);
}

}  // namespace coworkerd::control
