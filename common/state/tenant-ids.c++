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
  return "{\"format\":2,\"tenantId\":" + json::quote(id) +
      ",\"" + field + "\":" + std::to_string(time) + "}";
}

// The wire format is an integer token. JsonValue rounds numbers to double
// and accepts a NUL as end of input. Keep the tokens intact and use the
// shared codec only for escaped strings. Skip optional containers with an
// explicit stack so their depth does not consume the C++ call stack.
class RecordReader {
  std::string_view rest;

  void whitespace() {
    auto n = rest.find_first_not_of(" \t\n\r");
    rest.remove_prefix(n == rest.npos ? rest.size() : n);
  }
  bool take(char c) {
    if (!rest.starts_with(c)) return false;
    rest.remove_prefix(1);
    return true;
  }
  bool digits() {
    if (rest.empty()) return false;
    auto n = rest.find_first_not_of("0123456789");
    rest.remove_prefix(n == rest.npos ? rest.size() : n);
    return n != 0;
  }
  bool number() {
    take('-');
    if (!take('0') && !digits()) return false;
    if (take('.') && !digits()) return false;
    if (take('e') || take('E')) {
      if (!take('+')) take('-');
      if (!digits()) return false;
    }
    return true;
  }
  bool text(std::string& out) {
    auto input = rest;
    if (!take('"')) return false;
    bool escaped = false;
    while (!rest.empty()) {
      if (take('"')) {
        auto length = input.size() - rest.size();
        if (!escaped) {
          out = input.substr(1, length - 2);
        } else {
          capnp::MallocMessageBuilder message;
          auto root = message.initRoot<json::Json>();
          capnp::JsonCodec().decodeRaw(kj::arrayPtr(input.data(), length), root);
          auto decoded = root.getString();
          out.assign(decoded.begin(), decoded.size());
        }
        return true;
      }
      if (take('\\')) {
        escaped = true;
        if (rest.empty()) return false;
      }
      if (static_cast<unsigned char>(rest.front()) < 0x20) return false;
      rest.remove_prefix(1);
    }
    return false;
  }
  bool skipValue() {
    std::vector<char> ends;
    std::string ignored;
    for (;;) {
      whitespace();
      if (rest.starts_with('{') || rest.starts_with('[')) {
        auto end = rest.front() == '{' ? '}' : ']';
        rest.remove_prefix(1);
        whitespace();
        if (!take(end)) {
          ends.push_back(end);
          if (end == '}' && !member(ignored)) return false;
          continue;
        }
      } else if (rest.starts_with('"')) {
        if (!text(ignored)) return false;
      } else if (rest.starts_with("null") || rest.starts_with("true")) {
        rest.remove_prefix(4);
      } else if (rest.starts_with("false")) {
        rest.remove_prefix(5);
      } else if (!number()) {
        return false;
      }
      whitespace();
      while (!ends.empty() && take(ends.back())) {
        ends.pop_back();
        whitespace();
      }
      if (ends.empty()) return true;
      if (!take(',')) return false;
      if (ends.back() == '}' && !member(ignored)) return false;
    }
  }
  bool member(std::string& name) {
    whitespace();
    if (!text(name)) return false;
    whitespace();
    if (!take(':')) return false;
    whitespace();
    return true;
  }

public:
  explicit RecordReader(std::string_view bytes): rest(bytes) {}

  template <typename Record>
  std::optional<Record> read(std::string_view field) {
    if (rest.find('\0') != rest.npos || kj::encodeUtf16(kj::arrayPtr(rest.data(), rest.size())).hadErrors)
      return std::nullopt;
    whitespace();
    if (!take('{')) return std::nullopt;
    bool version = false;
    std::optional<uint64_t> time;
    std::string id, name;
    do {
      if (!member(name)) return std::nullopt;
      if (name == "format") {
        if (version || !take('2')) return std::nullopt;
        version = true;
      } else if (name == "tenantId") {
        if (!id.empty() || !text(id) || !validTenantId(id)) return std::nullopt;
      } else if (name == field) {
        if (time || rest.empty()) return std::nullopt;
        uint64_t n;
        auto result = std::from_chars(rest.data(), rest.data() + rest.size(), n);
        if (result.ec != std::errc{} || (rest.front() == '0' && result.ptr != rest.data() + 1))
          return std::nullopt;
        rest.remove_prefix(result.ptr - rest.data());
        time = n;
      } else if (!skipValue()) {
        return std::nullopt;
      }
      whitespace();
    } while (take(','));
    if (!take('}') || !version || id.empty() || !time) return std::nullopt;
    whitespace();
    if (!rest.empty()) return std::nullopt;
    return Record{std::move(id), *time};
  }
};

template <typename Record>
std::optional<Record> decode(std::string_view bytes, const char* field) {
  try {
    return RecordReader(bytes).read<Record>(field);
  } catch (const kj::Exception&) {
    return std::nullopt;
  }
}

bool ordinaryTenant(const std::string& id) {
  return validTenantId(id) && id != "default";
}

constexpr kj::Exception::DetailTypeId TENANT_ATTEMPT_DETAIL = 0x636f776b2d746964ull;

void uncertainWrite(kj::Exception& error, const Key& attempted) {
  auto name = key(attempted);
  markWriteOutcomeUnknown(error);
  error.setDetail(TENANT_ATTEMPT_DETAIL, kj::heapArray(kj::arrayPtr(name.data(), name.size()).asBytes()));
}

kj::Promise<bool> reserve(TenantRegistry& store, const std::string& id, uint64_t now, bool generated) {
  std::optional<kj::Exception> lost;
  try {
    if (co_await store.registerOnce(TenantRegistration{id, now})) co_return true;
  } catch (const kj::Exception& error) {
    if (!isWriteOutcomeUnknown(error)) throw;
    lost.emplace(error.clone());
  }
  // A 409 can be another create still in flight. A positive read proves
  // existence, but cannot tell who reserved a generated id after reply loss.
  bool present;
  try {
    present = co_await store.registered(id);
  } catch (kj::Exception& error) {
    if (lost) uncertainWrite(error, TenantIdKey{id, false});
    throw;
  }
  if (lost && (generated || !present)) {
    uncertainWrite(*lost, TenantIdKey{id, false});
    kj::throwFatalException(kj::mv(*lost));
  }
  requireStorage(present, "unconfirmed tenant registration");
  co_return false;
}

kj::Promise<bool> confirmed(TenantRegistry& store, const ManifestKey& key) {
  auto count = co_await store.successors(key.tenantId, key.revision);
  if (co_await store.deleted(key.tenantId)) co_return false;
  if (count >= 2) {
    // Two ordinary edits during slow confirmation suffice for pruning
    // and reuse. Do not recompute an edit that may have committed.
    failConflict("uncertain tenant revision");
  }
  co_return true;
}

kj::Promise<Creation> createFirst(TenantRegistry& store, const std::string& id, InitialState state) {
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
    created = co_await store.initialManifest(id, state);
  } catch (const kj::Exception& error) {
    if (!isWriteOutcomeUnknown(error)) throw;
    lost.emplace(error.clone());
  }
  if (!created) {
    try {
      auto ours = co_await store.readInitialManifest(id);
      if (!ours) {
        // A miss after a lost reply can be pruning. Count strictly
        // above one, even if a delayed write now recreates one.
        if (lost) {
          if (!(co_await confirmed(store, first))) co_return Creation::DELETED;
          kj::throwFatalException(kj::mv(*lost));
        }
        // A definite loser can observe a tenant whose first revision
        // was pruned before read-back.
        auto remaining = co_await store.successors(id, 0);
        if (co_await store.deleted(id)) co_return Creation::DELETED;
        requireStorage(remaining, "missing competing tenant revision");
        co_return Creation::ALREADY_EXISTS;
      }
      if (!lost || !*ours) {
        // A different read-back below pruned history cannot tell us whether
        // our original create took effect. Confirm its position as well.
        bool gone = lost ? !(co_await confirmed(store, first)) : co_await store.deleted(id);
        co_return gone ? Creation::DELETED : Creation::ALREADY_EXISTS;
      }
    } catch (kj::Exception& error) {
      if (lost) uncertainWrite(error, first);
      throw;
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

void markTenantRevisionUnknown(kj::Exception& error, ManifestKey attempted) {
  if (!validTenantId(attempted.tenantId) || !attempted.revision) {
    // Incomplete context must not turn uncertainty into a definite failure.
    markWriteOutcomeUnknown(error);
    return;
  }
  uncertainWrite(error, attempted);
}

std::optional<TenantWriteAttempt> tenantWriteAttempt(const kj::Exception& error) {
  KJ_IF_SOME(bytes, error.getDetail(TENANT_ATTEMPT_DETAIL)) {
    auto name = bytes.asChars();
    auto parsed = parseKey({name.begin(), name.size()});
    if (parsed) {
      if (auto r = std::get_if<TenantIdKey>(&*parsed); r && !r->deleted)
        return TenantWriteAttempt{r->tenantId, std::nullopt};
      if (auto m = std::get_if<ManifestKey>(&*parsed); m && m->revision)
        return TenantWriteAttempt{m->tenantId, m->revision};
    }
  }
  return std::nullopt;
}

std::string encodeRegistration(const TenantRegistration& record) {
  return encode(record.tenantId, "createdAtUnixMs", record.createdUnixMs);
}
std::optional<TenantRegistration> decodeTenantRegistration(std::string_view bytes) {
  return decode<TenantRegistration>(bytes, "createdAtUnixMs");
}
std::string encodeDeletion(const TenantDeletion& record) {
  return encode(record.tenantId, "deletedAtUnixMs", record.deletedUnixMs);
}
std::optional<TenantDeletion> decodeTenantDeletion(std::string_view bytes) {
  return decode<TenantDeletion>(bytes, "deletedAtUnixMs");
}

std::string TenantRegistry::randomId() {
  kj::byte bytes[16];
  KJ_REQUIRE(RAND_bytes(bytes, sizeof(bytes)) == 1, "cannot draw a tenant id");
  return kj::encodeHex(kj::arrayPtr(bytes, sizeof(bytes))).cStr();
}

kj::Promise<bool> TenantRegistry::registered(std::string id) {
  auto record = co_await registration(id);
  requireStorage(!record || record->tenantId == id, "tenant registration key mismatch");
  co_return record.has_value();
}

kj::Promise<bool> TenantRegistry::deleted(std::string id) {
  auto mark = co_await deletion(id);
  requireStorage(!mark || mark->tenantId == id, "tenant deletion key mismatch");
  co_return mark.has_value();
}

kj::Promise<bool> publishTenantRevision(TenantRegistry& store, ManifestKey key) {
  KJ_REQUIRE(validTenantId(key.tenantId) && key.revision, "invalid tenant revision");
  try {
    if (!(co_await confirmed(store, key))) co_return false;
    co_await store.publish(key);
  } catch (kj::Exception& error) {
    // Preserve the storage or conflict detail. The caller must read
    // again before deciding what happened to the conditional create.
    uncertainWrite(error, key);
    throw;
  }
  co_return true;
}

kj::Promise<Creation> TenantRegistry::createActive(std::string id) {
  co_return co_await createFirst(*this, id, InitialState::ACTIVE);
}

kj::Promise<CreatedTenant> createTenant(TenantRegistry& store, std::optional<std::string> requestedId,
    uint64_t nowUnixMs) {
  // Ordinary traffic reaches this bound if the random source repeats
  // occupied ids four times in a row. Stop on the first ambiguity.
  constexpr unsigned maxDraws = 4;
  for (unsigned draw = 0; draw < maxDraws; ++draw) {
    auto id = requestedId ? *requestedId : store.randomId();
    if (!ordinaryTenant(id)) co_return CreatedTenant{id, Creation::INVALID_ID};
    bool reserved = co_await reserve(store, id, nowUnixMs, !requestedId);
    // A generated collision must not adopt another caller's unfinished
    // reservation. An explicit request can finish it.
    if (!reserved && !requestedId) continue;
    auto result = co_await store.createActive(id);
    if (!requestedId && result == Creation::ALREADY_EXISTS) continue;
    co_return CreatedTenant{id, result};
  }
  failConflict("generated tenant ids already reserved");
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
  // An empty namespace scan is safe only after closing the first slot.
  // If creation won, stop the live tenant on its latest revision instead.
  auto first = co_await createFirst(store, id, InitialState::DELETING);
  if (first == Creation::DELETED) {
    co_await purge(store, id);
    co_return;
  }
  if (first == Creation::ALREADY_EXISTS) co_await store.markDeleting(id);
  co_await store.deleteNamespaces(id);
  co_await store.removeCredentials(id);
  co_await store.markDeletedOnce(TenantDeletion{id, nowUnixMs});
  requireStorage(co_await store.deleted(id), "unconfirmed permanent tenant mark");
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

kj::Promise<std::string> revisitTenantNamespaces(TenantRegistry& store, std::string continuation, uint32_t limit) {
  KJ_REQUIRE(limit > 0, "empty namespace page limit");
  auto page = co_await store.listNamespaces(continuation, limit);
  requireStorage(page.registrations.size() <= limit, "oversized namespace page");
  requireStorage(page.continuation.empty() || page.continuation != continuation, "namespace page did not advance");
  for (auto& record: page.registrations) {
    requireStorage(validTenantId(record.tenantId), "invalid namespace tenant");
    if (ordinaryTenant(record.tenantId) && (co_await store.deleted(record.tenantId)))
      co_await store.revisitNamespace(std::move(record));
  }
  co_return std::move(page.continuation);
}

}  // namespace coworkerd::state
