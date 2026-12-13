#include "namespaces.h"

#include "json.h"
#include "tenant-manifest.h"

#include <capnp/message.h>

#include <charconv>
#include <cmath>
#include <limits>
#include <set>
#include <stdexcept>

namespace coworkerd::state {
namespace {
using Registration = NamespaceRegistration;
using json::Json;

void validate(const Registration& record) {
  dataPrefix(record.namespaceId);  // validate with the shared key grammar
  KJ_REQUIRE(validTenantId(record.tenantId) && record.shards != 0 &&
      (record.kind == Registration::CLASS || record.kind == Registration::DATABASE),
      "invalid namespace registration");
}

std::string textField(Json::Reader object, const char* name) {
  auto field = json::field(object, name);
  KJ_REQUIRE(field.isString(), "expected string", name);
  auto text = field.getString();
  return {text.begin(), text.size()};
}

uint64_t timestamp(Json::Reader object, const char* name) {
  auto text = textField(object, name);
  uint64_t value;
  auto end = text.data() + text.size();
  auto parsed = std::from_chars(text.data(), end, value);
  KJ_REQUIRE(parsed.ec == std::errc{} && parsed.ptr == end, "invalid timestamp", name);
  return value;
}

template <class Record, class Read>
std::optional<Record> decode(std::string_view bytes, Read read) {
  try {
    capnp::MallocMessageBuilder message;
    auto root = message.initRoot<Json>();
    capnp::JsonCodec().decodeRaw(kj::arrayPtr(bytes.data(), bytes.size()), root);
    auto object = root.asReader();
    if (!object.isObject()) return std::nullopt;
    std::set<std::string_view> names;
    for (auto field: object.getObject()) {
      auto name = field.getName();
      if (!names.emplace(name.begin(), name.size()).second) return std::nullopt;
    }
    auto format = json::field(object, "format");
    if (!format.isNumber() || format.getNumber() != 1) return std::nullopt;
    auto result = read(object);
    dataPrefix(result.namespaceId);
    return result;
  } catch (const kj::Exception&) {
    return std::nullopt;
  } catch (const std::invalid_argument&) {
    return std::nullopt;
  }
}

kj::Promise<std::optional<Registration>> live(NamespaceReader& reader, std::string id, std::string tenant) {
  auto record = co_await reader.registration(id);
  if (!record || record->namespaceId != id || record->tenantId != tenant || (co_await reader.deleted(id)))
    co_return std::nullopt;
  // A reader paused between the two reads could miss a mark that has
  // already been retired. Its immutable registration would be gone too.
  co_return (co_await reader.registration(id)) == record ? record : std::nullopt;
}

kj::Promise<void> purge(NamespaceStore& store, std::string id) {
  co_await store.abortUploads(id);
  co_await store.purgeData(id);
}

kj::Promise<void> finishDeletion(NamespaceStore& store, Registration record) {
  co_await store.announceDeletion(record);
  co_await store.stopServing(record);
  co_await purge(store, record.namespaceId);
  co_await store.removeFromManifest(record);
}
}  // namespace

std::string encodeRegistration(const Registration& record) {
  validate(record);
  std::string kind = record.kind == Registration::CLASS ? "class" : "database";
  return "{\"format\":1,\"namespaceId\":\"" + record.namespaceId + "\",\"tenantId\":\"" + record.tenantId +
      "\",\"kind\":\"" + kind + "\",\"shards\":" + std::to_string(record.shards) +
      ",\"createdUnixMs\":\"" + std::to_string(record.createdUnixMs) + "\"}";
}

std::optional<Registration> decodeNamespaceRegistration(std::string_view bytes) {
  return decode<Registration>(bytes, [](Json::Reader object) {
    auto kind = textField(object, "kind");
    KJ_REQUIRE(kind == "class" || kind == "database", "unknown namespace kind");
    auto shards = json::field(object, "shards");
    KJ_REQUIRE(shards.isNumber() && shards.getNumber() >= 1 &&
        shards.getNumber() <= std::numeric_limits<uint32_t>::max() &&
        std::floor(shards.getNumber()) == shards.getNumber(), "invalid shard count");
    Registration result{textField(object, "namespaceId"), textField(object, "tenantId"),
        kind == "class" ? Registration::CLASS : Registration::DATABASE,
        static_cast<uint32_t>(shards.getNumber()), timestamp(object, "createdUnixMs")};
    validate(result);
    return result;
  });
}

std::string encodeDeletion(const NamespaceDeletion& mark) {
  dataPrefix(mark.namespaceId);
  return "{\"format\":1,\"namespaceId\":\"" + mark.namespaceId +
      "\",\"deletedUnixMs\":\"" + std::to_string(mark.deletedUnixMs) + "\"}";
}

std::optional<NamespaceDeletion> decodeNamespaceDeletion(std::string_view bytes) {
  return decode<NamespaceDeletion>(bytes, [](Json::Reader object) {
    return NamespaceDeletion{textField(object, "namespaceId"), timestamp(object, "deletedUnixMs")};
  });
}

kj::Promise<bool> namespaceActive(NamespaceReader& reader, std::string id, std::string tenant) {
  co_return (co_await live(reader, id, tenant)).has_value();
}

kj::Promise<bool> createNamespaceTerm(NamespaceReader& reader, std::string id, std::string tenant,
    std::function<kj::Promise<bool>()> create) {
  if (!(co_await namespaceActive(reader, id, tenant))) co_return false;
  if (!(co_await create())) co_return false;
  co_return co_await namespaceActive(reader, id, tenant);
}

std::string randomNamespaceId() { return newNamespaceId(); }

kj::Promise<Registration> createNamespace(NamespaceStore& store, std::string tenant,
    Registration::Kind kind, uint32_t shards, uint64_t nowUnixMs) {
  for (;;) {
    Registration record{store.randomId(), tenant, kind, shards, nowUnixMs};
    validate(record);
    if (co_await store.deleted(record.namespaceId)) continue;
    if (co_await store.registerOnce(record)) co_return record;
  }
}

kj::Promise<std::optional<Registration>> introduceNamespace(NamespaceStore& store, NamespaceRevisions& manifests,
    std::string tenant, Registration::Kind kind, uint32_t shards, uint64_t nowUnixMs,
    PublishNamespace publish, std::optional<std::string> restoreSource) {
  auto base = co_await manifests.current(tenant);
  KJ_REQUIRE(!base.permanentlyDeleted, "tenant was deleted");
  if (restoreSource) {
    auto source = co_await live(store, *restoreSource, tenant);
    KJ_REQUIRE(kind == Registration::DATABASE && source && source->kind == Registration::DATABASE,
        "restore requires a live database of this tenant");
  }
  auto record = co_await createNamespace(store, tenant, kind, shards, nowUnixMs);
  auto confirmed = co_await live(store, record.namespaceId, tenant);
  KJ_REQUIRE(confirmed == record, "namespace registration changed before commit");
  if (!(co_await publish(base.revision, record))) co_return std::nullopt;
  co_return record;
}

kj::Promise<void> deleteNamespace(NamespaceStore& store, Registration record, uint64_t nowUnixMs) {
  auto found = co_await store.registration(record.namespaceId);
  if (!found) co_return;  // already retired
  KJ_REQUIRE(found == record, "namespace registration mismatch");
  if (!(co_await store.deleted(record.namespaceId))) {
    co_await store.markDeleting(record);
    co_await store.markDeletedOnce({record.namespaceId, nowUnixMs});
  }
  co_await finishDeletion(store, record);
}

uint64_t namespaceKeepMs(uint64_t recheckMs, uint64_t partnerWaitMs, uint64_t leaseMs) {
  constexpr auto max = std::numeric_limits<uint64_t>::max();
  if (max - recheckMs < partnerWaitMs || max - recheckMs - partnerWaitMs < leaseMs) return max;
  return recheckMs + partnerWaitMs + leaseMs;
}

kj::Promise<void> sweepNamespace(NamespaceStore& store, NamespaceDeletion mark, uint64_t nowUnixMs, uint64_t keepMs) {
  if (!(co_await store.oldMark(mark, nowUnixMs, keepMs))) co_return;
  auto record = co_await store.registration(mark.namespaceId);
  if (record) {
    // A crash may have left only the mark. Finish the manifest change too.
    KJ_REQUIRE(record->namespaceId == mark.namespaceId, "namespace registration mismatch");
    co_await finishDeletion(store, *record);
  } else {
    // The registration DELETE may have succeeded without a reply.
    co_await purge(store, mark.namespaceId);
  }
  co_await store.removeRecords(mark.namespaceId);
}

kj::Promise<bool> OrphanSweep::run(NamespaceStore& store, OrphanChecks& checks,
    uint64_t sweepAgeMs, uint64_t windowMs) {
  auto record = co_await store.registration(id);
  if (!record) co_return false;
  KJ_REQUIRE(record->namespaceId == id, "namespace registration mismatch");
  if (co_await store.deleted(id)) {
    co_await finishDeletion(store, *record);
    co_return true;
  }
  auto base = co_await checks.current(record->tenantId);
  if (!base.permanentlyDeleted) {
    if (!observed) observed = base.revision;
    if (base.revision <= *observed) co_return false;
  }
  // An id may be introduced only in the next slot of its original base.
  // Once settled, that slot cannot be reopened by a late writer (§6.1).
  for (;;) {
    auto start = checks.monotonicMs();
    if ((co_await checks.ageMs(id)) <= sweepAgeMs) co_return false;
    if (!(co_await checks.dataEmpty(id))) co_return false;
    if (co_await checks.retainedReferences(id)) co_return false;
    auto end = checks.monotonicMs();
    if (end < start || end - start > windowMs) continue;
    co_await store.markDeletedOnce({id, checks.nowUnixMs()});
    co_await finishDeletion(store, *record);
    co_return true;
  }
}

}  // namespace coworkerd::state
