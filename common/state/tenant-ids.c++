#include "tenant-ids.h"

#include "json.h"
#include "manifest.h"
#include "object-store.h"

#include <capnp/message.h>
#include <kj/debug.h>
#include <kj/encoding.h>
#include <openssl/rand.h>

#include <charconv>
#include <stdexcept>
#include <utility>

namespace coworkerd::state {
namespace {
std::string encode(const std::string& id, const char* field, uint64_t time) {
  if (!validTenantId(id)) throw std::invalid_argument("invalid tenant id");
  return "{\"format\":1,\"tenantId\":" + json::quote(id) +
      ",\"" + field + "\":\"" + std::to_string(time) + "\"}";
}

template <typename Record>
std::optional<Record> decode(std::string_view bytes, const char* field) {
  capnp::MallocMessageBuilder message;
  auto root = message.initRoot<json::Json>();
  try {
    capnp::JsonCodec().decodeRaw(kj::arrayPtr(bytes.data(), bytes.size()), root);
  } catch (const kj::Exception&) {
    return std::nullopt;
  }
  if (!root.isObject()) return std::nullopt;
  bool version = false;
  std::optional<uint64_t> time;
  std::string id;
  for (auto entry: root.asReader().getObject()) {
    auto name = entry.getName();
    auto value = entry.getValue();
    if (name == "format") {
      if (version || !value.isNumber() || value.getNumber() != 1) return std::nullopt;
      version = true;
    } else if (name == "tenantId") {
      if (!id.empty() || !value.isString()) return std::nullopt;
      auto text = value.getString();
      id.assign(text.begin(), text.size());
      if (!validTenantId(id)) return std::nullopt;
    } else if (name == field) {
      if (time || !value.isString()) return std::nullopt;
      auto text = value.getString();
      uint64_t n;
      auto result = std::from_chars(text.begin(), text.end(), n);
      if (result.ec != std::errc{} || result.ptr != text.end()) return std::nullopt;
      time = n;
    }
  }
  if (!version || id.empty() || !time) return std::nullopt;
  return Record{std::move(id), *time};
}

bool ordinaryTenant(const std::string& id) {
  return validTenantId(id) && id != "default";
}

kj::Promise<bool> reserve(TenantRegistry& store, const std::string& id, uint64_t now) {
  std::optional<kj::Exception> lost;
  try {
    co_return co_await store.registerOnce(TenantRegistration{id, now});
  } catch (const kj::Exception& error) {
    if (!isWriteOutcomeUnknown(error)) throw;
    lost.emplace(error.clone());
  }
  // A miss cannot rule out a request still in flight. Never write a
  // manifest until the reservation is known to exist.
  if (!(co_await store.registered(id))) kj::throwFatalException(kj::mv(*lost));
  co_return false;
}

kj::Promise<bool> confirmed(TenantRegistry& store, const ManifestKey& key) {
  auto count = co_await store.successors(key.tenantId, *key.revision);
  if (co_await store.deleted(key.tenantId)) co_return false;
  if (count >= 2) {
    // The slot could already have been pruned and reused. A normal
    // conflict would invite recomputing an edit that may have committed.
    auto error = KJ_EXCEPTION(FAILED, "uncertain tenant revision");
    markWriteOutcomeUnknown(error);
    kj::throwFatalException(kj::mv(error));
  }
  co_return true;
}

kj::Promise<Creation> createFirst(TenantRegistry& store, const std::string& id) {
  if (co_await store.deleted(id)) co_return Creation::DELETED;
  // Revision one may be missing after pruning. Only an empty sequence
  // with no permanent mark represents an incomplete registration.
  auto count = co_await store.successors(id, 0);
  if (co_await store.deleted(id)) co_return Creation::DELETED;
  if (count) co_return Creation::ALREADY_EXISTS;

  ManifestKey first{id, 1};
  std::optional<kj::Exception> lost;
  bool created = false;
  try {
    created = co_await store.initialManifest(id);
  } catch (const kj::Exception& error) {
    if (!isWriteOutcomeUnknown(error)) throw;
    lost.emplace(error.clone());
  }
  if (!created) {
    auto ours = co_await store.readInitialManifest(id);
    if (!ours) {
      // A definite loser can still observe a live tenant whose first
      // revision has already been pruned. A lost reply stays uncertain.
      auto remaining = co_await store.successors(id, 0);
      if (co_await store.deleted(id)) co_return Creation::DELETED;
      if (lost) kj::throwFatalException(kj::mv(*lost));
      requireStorage(remaining, "missing competing tenant revision");
      co_return Creation::ALREADY_EXISTS;
    }
    if (!lost || !*ours) {
      // A different read-back below pruned history cannot tell us whether
      // our original create took effect. Confirm its position as well.
      bool gone = lost ? !(co_await confirmed(store, first)) : co_await store.deleted(id);
      co_return gone ? Creation::DELETED : Creation::ALREADY_EXISTS;
    }
  }
  if (!(co_await publishTenantRevision(store, first))) co_return Creation::DELETED;
  co_return Creation::CREATED;
}

kj::Promise<void> purge(TenantRegistry& store, const std::string& id) {
  co_await store.removeCredentials(id);
  co_await store.removeDirectory(id);
}
}  // namespace

std::string encodeRegistration(const TenantRegistration& record) {
  return encode(record.tenantId, "createdUnixMs", record.createdUnixMs);
}
std::optional<TenantRegistration> decodeTenantRegistration(std::string_view bytes) {
  return decode<TenantRegistration>(bytes, "createdUnixMs");
}
std::string encodeDeletion(const TenantDeletion& record) {
  return encode(record.tenantId, "deletedUnixMs", record.deletedUnixMs);
}
std::optional<TenantDeletion> decodeTenantDeletion(std::string_view bytes) {
  return decode<TenantDeletion>(bytes, "deletedUnixMs");
}

std::string TenantRegistry::randomId() {
  kj::byte bytes[16];
  KJ_REQUIRE(RAND_bytes(bytes, sizeof(bytes)) == 1, "cannot draw a tenant id");
  return kj::encodeHex(kj::arrayPtr(bytes, sizeof(bytes))).cStr();
}

kj::Promise<bool> publishTenantRevision(TenantRegistry& store, ManifestKey key) {
  KJ_REQUIRE(validTenantId(key.tenantId) && key.revision && *key.revision, "invalid tenant revision");
  if (!(co_await confirmed(store, key))) co_return false;
  co_await store.publish(std::move(key));
  co_return true;
}

kj::Promise<CreatedTenant> createTenant(TenantRegistry& store, std::optional<std::string> requestedId,
    uint64_t nowUnixMs) {
  for (;;) {
    auto id = requestedId ? *requestedId : store.randomId();
    if (!ordinaryTenant(id)) co_return CreatedTenant{id, Creation::INVALID_ID};
    bool reserved = co_await reserve(store, id, nowUnixMs);
    // A generated collision must not adopt another caller's unfinished
    // reservation. An explicit request can finish it.
    if (!reserved && !requestedId) continue;
    auto result = co_await createFirst(store, id);
    if (!requestedId && result == Creation::ALREADY_EXISTS) continue;
    co_return CreatedTenant{id, result};
  }
}

void markTenantDeleting(Manifest& manifest) {
  manifest.status = "deleting";
  manifest.hostnames.clear();
}

kj::Promise<void> deleteTenant(TenantRegistry& store, std::string id, uint64_t nowUnixMs) {
  KJ_REQUIRE(ordinaryTenant(id), "invalid tenant id");
  if (co_await store.deleted(id)) {
    co_await purge(store, id);
    co_return;
  }
  if (!(co_await store.registered(id))) co_return;
  co_await store.markDeleting(id);
  co_await store.deleteNamespaces(id);
  co_await store.removeCredentials(id);
  co_await store.markDeletedOnce(TenantDeletion{id, nowUnixMs});
  co_await store.removeDirectory(id);
}

kj::Promise<std::string> revisitDeletedTenants(TenantRegistry& store, std::string continuation, uint32_t limit) {
  KJ_REQUIRE(limit > 0, "empty tenant page limit");
  auto page = co_await store.listDeleted(continuation, limit);
  requireStorage(page.tenantIds.size() <= limit, "oversized tenant page");
  requireStorage(page.continuation.empty() || page.continuation != continuation, "tenant page did not advance");
  for (auto& id: page.tenantIds) {
    requireStorage(ordinaryTenant(id) && (co_await store.deleted(id)), "unconfirmed tenant deletion");
    co_await purge(store, id);
  }
  co_return std::move(page.continuation);
}

}  // namespace coworkerd::state
