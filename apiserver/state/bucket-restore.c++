#include "bucket-restore.h"
#include "object-store.h"

#include <kj/debug.h>

#include <algorithm>

namespace coworkerd::control {

kj::Promise<data::RestoreIO::Reservation> BucketRestore::reserve(data::RestoreCall call) {
  RestoreOperation op{std::move(call.tenantId), std::move(call.name), std::move(call.operationId),
      std::move(call.source), std::move(call.requested)};
  auto binding = co_await reservations.reserve(std::move(op), select);
  co_return std::move(binding.reservation);
}

kj::Promise<state::Manifest> BucketRestore::live(std::string tenantId) {
  auto current = co_await store.read(tenantId);
  KJ_REQUIRE(current.has_value(), "missing restore tenant");
  co_return std::move(*current);
}

bool BucketRestore::Binding::matches(const state::Manifest& m, bool active) const {
  if (m.tenantId != tenantId || m.status != "active") return false;
  auto it = m.databases.find(name);
  if (it == m.databases.end() || it->second.id != targetId) return false;
  auto& db = it->second;
  return active ? db.status == "active" && db.restoreReceipt == intent
                : db.status == "restoring" && db.restore == intent;
}

kj::Promise<void> BucketRestore::publish(Pending& work) {
  const auto& binding = work.binding;
  auto current = co_await live(binding.tenantId);
  auto firstFileMs = work.firstFileMs;
  if (binding.matches(current, true)) {
    // A confirmed edit keeps its original revision and position even
    // when another restore has since committed in the same tenant.
    if (!work.edit || !work.edit->confirmed) {
      work.edit.reset();
      co_await store.publishReceipt(current, work.notice, work.position);
      work.position = {};
      co_return;
    }
  } else if (!binding.matches(current, false)) {
    // The destination was abandoned. Its name or operation id may
    // already identify a different reservation.
    work.edit.reset();
    work.position = {};
    co_return;
  } else {
    if (firstFileMs <= 0) co_return;
    if (work.edit) {
      auto& db = work.edit->revision.manifest.databases.at(binding.name);
      KJ_REQUIRE(db.restoredAtUnixMs == uint64_t(firstFileMs), "restore file time changed");
    }
  }

  auto result = co_await store.commit(binding.tenantId,
      [&](const state::Manifest& base) -> std::optional<Revision> {
    if (firstFileMs <= 0 || !binding.matches(base, false)) return std::nullopt;
    Revision next{base};
    auto& db = next.manifest.databases.at(binding.name);
    db.status = "active";
    db.restoreReceipt = std::exchange(db.restore, std::nullopt);
    db.restoredAtUnixMs = uint64_t(firstFileMs);
    return next;
  }, work.edit);
  bool published = work.edit && work.edit->confirmed;
  work.edit.reset();
  if (published) co_return;

  // A competing activation or a LateRevision permits only a fresh
  // receipt check. Never replay the edit or publish a late revision.
  auto late = std::get_if<LateRevision>(&result);
  try {
    current = co_await live(binding.tenantId);
    if (binding.matches(current, true)) {
      co_await store.publishReceipt(current, work.notice, work.position);
      work.position = {};
    } else if (late) {
      failConflict("late restore activation");
    }
  } catch (kj::Exception& error) {
    if (late) state::markTenantRevisionUnknown(error, late->key);
    throw;
  }
}

kj::Promise<void> BucketRestore::activate(std::string tenantId, std::string name, std::string targetId,
    state::RestoreIntent intent, int64_t firstFileMs) {
  Binding binding{std::move(tenantId), std::move(name), std::move(targetId), std::move(intent)};
  // Join before reading. A slow second read must not let the first
  // publication finish and disappear before the second caller joins.
  auto it = std::find_if(pending.begin(), pending.end(), [&](auto& p) { return p.binding == binding; });
  if (it == pending.end()) it = pending.insert(it, Pending{std::move(binding)});
  auto& work = *it;
  KJ_DEFER(if (work.flight.expired() && !work.edit && !work.position.sequence) pending.erase(it));
  auto flight = work.flight.lock();
  if (!flight) {
    work.firstFileMs = firstFileMs;
    auto task = kj::evalLater([this, &work] { return publish(work); });
    flight = std::make_shared<kj::ForkedPromise<void>>(task.fork());
    work.flight = flight;
  } else if (firstFileMs > 0) {
    KJ_REQUIRE(work.firstFileMs <= 0 || work.firstFileMs == firstFileMs, "conflicting restore file times");
    work.firstFileMs = firstFileMs;
  }
  co_await flight->addBranch();
}

}  // namespace coworkerd::control
