#include "namespaces.h"

#include "json.h"
#include "tenant-manifest.h"

#include <capnp/message.h>

#include <algorithm>
#include <charconv>
#include <limits>
#include <map>
#include <set>
#include <stdexcept>
#include <vector>

namespace coworkerd::state {
namespace {
using Registration = NamespaceRegistration;

void validate(const Registration& record) {
  dataPrefix(record.namespaceId);  // validate with the shared key grammar
  KJ_REQUIRE(validTenantId(record.tenantId) && record.shards == 1024 &&
      (record.kind == Registration::CLASS || record.kind == Registration::DATABASE),
      "invalid namespace registration");
}

// Keep the integer tokens intact. JsonValue alone rounds a fractional
// spelling to double before the reader can check the format and shards.
// Skip unknown containers iteratively, decoding escapes with the shared
// JSON codec only for strings. No recursive traversal of optional values.
class Record {
  using View = std::string_view;
  View input;
  std::map<std::string, View, std::less<>> fields;

  void space() {
    auto next = input.find_first_not_of(" \t\r\n");
    input.remove_prefix(std::min(next, input.size()));
  }
  bool take(char c) {
    if (!input.starts_with(c)) return false;
    input.remove_prefix(1);
    return true;
  }
  void expect(char c) { KJ_REQUIRE(take(c), "invalid namespace JSON"); }

  static std::string unquote(View token) {
    KJ_REQUIRE(token.starts_with('"'), "expected string");
    capnp::MallocMessageBuilder message;
    auto root = message.initRoot<json::Json>();
    capnp::JsonCodec().decodeRaw(kj::arrayPtr(token.data(), token.size()), root);
    auto text = root.getString();
    return {text.begin(), text.size()};
  }
  std::string string() {
    auto token = input;
    expect('"');
    while (!take('"')) {
      take('\\');
      KJ_REQUIRE(!input.empty() && static_cast<unsigned char>(input.front()) >= 32, "bad string");
      input.remove_prefix(1);
    }
    return unquote(token.substr(0, token.size() - input.size()));
  }
  std::string member() {
    space();
    auto name = string();
    space();
    expect(':');
    space();
    return name;
  }
  void digits() {
    auto size = std::min(input.size(), input.find_first_not_of("0123456789"));
    KJ_REQUIRE(size != 0, "expected digits");
    input.remove_prefix(size);
  }
  void scalar() {
    if (input.starts_with('"')) {
      string();
      return;
    }
    for (View literal: {"null", "false", "true"}) {
      if (input.starts_with(literal)) {
        input.remove_prefix(literal.size());
        return;
      }
    }
    take('-');
    if (!take('0')) digits();
    if (take('.')) digits();
    if (take('e') || take('E')) {
      if (!take('-')) take('+');
      digits();
    }
  }
  void value() {
    std::vector<char> stack;
    for (;;) {
      space();
      if (input.starts_with('{') || input.starts_with('[')) {
        char close = input.front() == '{' ? '}' : ']';
        input.remove_prefix(1);
        space();
        if (!take(close)) {
          stack.push_back(close);
          if (close == '}') member();
          continue;
        }
      } else {
        scalar();
      }
      for (;;) {
        if (stack.empty()) return;
        space();
        if (!take(stack.back())) break;
        stack.pop_back();
      }
      expect(',');
      if (stack.back() == '}') member();
    }
  }

public:
  Record(View bytes, std::initializer_list<View> required): input(bytes) {
    space();
    expect('{');
    do {
      auto name = member();
      auto raw = input;
      value();
      raw = raw.substr(0, raw.size() - input.size());
      if (std::find(required.begin(), required.end(), name) != required.end()) {
        KJ_REQUIRE(fields.emplace(name, raw).second, "duplicate namespace field");
      }
      space();
    } while (take(','));
    expect('}');
    space();
    KJ_REQUIRE(input.empty() && fields.size() == required.size(), "incomplete namespace record");
    KJ_REQUIRE(fields.at("format") == "2", "unknown namespace format");
  }
  std::string text(const char* name) const { return unquote(fields.at(name)); }
  uint64_t timestamp(const char* name) const {
    auto token = fields.at(name);
    uint64_t value;
    auto end = token.data() + token.size();
    auto parsed = std::from_chars(token.data(), end, value);
    KJ_REQUIRE(parsed.ec == std::errc{} && parsed.ptr == end, "invalid timestamp");
    return value;
  }
  uint32_t shards() const {
    KJ_REQUIRE(fields.at("shards") == "1024", "unsupported namespace shard count");
    return 1024;
  }
};

kj::Promise<std::optional<Registration>> live(NamespaceReader& reader, std::string id,
    std::string tenant, std::function<void()> onDeleted = {}) {
  auto record = co_await reader.registration(id);
  if (!record || record->namespaceId != id || record->tenantId != tenant) co_return std::nullopt;
  if (co_await reader.deleted(id)) {
    reader.noticeDeletion(id);
    if (onDeleted) onDeleted();
    co_return std::nullopt;
  }
  // A reader paused between the two reads could miss a mark that has
  // already been retired. Its immutable registration would be gone too.
  co_return (co_await reader.registration(id)) == record ? record : std::nullopt;
}

kj::Promise<void> purge(NamespaceStore& store, std::string id) {
  co_await store.abortUploads(id);
  co_await store.purgeData(id);
}

kj::Promise<void> finishDeletion(NamespaceStore& store, Registration record) {
  store.noticeDeletion(record.namespaceId);
  co_await store.announceDeletion(record);
  co_await store.stopServing(record);
  co_await purge(store, record.namespaceId);
  if (!(co_await store.permanentlyDeleted(record.tenantId))) co_await store.removeFromManifest(record);
}
}  // namespace

std::string encodeRegistration(const Registration& record) {
  validate(record);
  std::string kind = record.kind == Registration::CLASS ? "class" : "database";
  return "{\"format\":2,\"namespaceId\":\"" + record.namespaceId + "\",\"tenantId\":\"" + record.tenantId +
      "\",\"kind\":\"" + kind + "\",\"shards\":" + std::to_string(record.shards) +
      ",\"createdAtUnixMs\":" + std::to_string(record.createdUnixMs) + "}";
}

std::optional<Registration> decodeNamespaceRegistration(std::string_view bytes) {
  try {
    Record object(bytes, {"format", "kind", "namespaceId", "tenantId", "shards", "createdAtUnixMs"});
    auto kind = object.text("kind");
    KJ_REQUIRE(kind == "class" || kind == "database", "unknown namespace kind");
    Registration result{object.text("namespaceId"), object.text("tenantId"),
        kind == "class" ? Registration::CLASS : Registration::DATABASE,
        object.shards(), object.timestamp("createdAtUnixMs")};
    validate(result);
    return result;
  } catch (const kj::Exception&) {
    return std::nullopt;
  } catch (const std::invalid_argument&) {
    return std::nullopt;
  }
}

std::string encodeDeletion(const NamespaceDeletion& mark) {
  dataPrefix(mark.namespaceId);
  return "{\"format\":2,\"namespaceId\":\"" + mark.namespaceId +
      "\",\"deletedAtUnixMs\":" + std::to_string(mark.deletedUnixMs) + "}";
}

std::optional<NamespaceDeletion> decodeNamespaceDeletion(std::string_view bytes) {
  try {
    Record object(bytes, {"format", "namespaceId", "deletedAtUnixMs"});
    auto id = object.text("namespaceId");
    dataPrefix(id);
    return NamespaceDeletion{id, object.timestamp("deletedAtUnixMs")};
  } catch (const kj::Exception&) {
    return std::nullopt;
  } catch (const std::invalid_argument&) {
    return std::nullopt;
  }
}

void NamespaceReader::noticeDeletion(std::string_view id) {
  for (auto& check: pending) {
    if (check.id == id) check.cancelled = true;
  }
}

kj::Promise<bool> NamespaceReader::confirm(std::string id, std::string tenant,
    std::function<kj::Promise<bool>()> create, std::optional<NamespaceRegistration> expected,
    std::function<void()> onDeleted) {
  auto check = pending.insert(pending.end(), Pending{id, false});
  KJ_DEFER(pending.erase(check));
  auto before = co_await live(*this, id, tenant, onDeleted);
  if (!before || (expected && before != expected) || check->cancelled) co_return false;
  if (!create) co_return true;
  if (!(co_await create()) || check->cancelled) co_return false;
  auto confirmed = co_await live(*this, id, tenant, std::move(onDeleted));
  co_return confirmed == before && !check->cancelled;
}

kj::Promise<bool> namespaceActive(NamespaceReader& reader, std::string id, std::string tenant) {
  return reader.confirm(std::move(id), std::move(tenant), {});
}

kj::Promise<bool> createNamespaceTerm(NamespaceReader& reader, std::string id, std::string tenant,
    std::function<kj::Promise<bool>()> create) {
  KJ_REQUIRE(bool(create), "missing term create");
  return reader.confirm(std::move(id), std::move(tenant), std::move(create));
}

std::string randomNamespaceId() { return newNamespaceId(); }

kj::Promise<Registration> createNamespace(NamespaceStore& store, std::string tenant,
    Registration::Kind kind, uint32_t shards, uint64_t nowUnixMs) {
  // Count repeated draws against the budget, but never send a second
  // conditional create for an id we already know was occupied.
  std::set<std::string> attempted;
  for (unsigned draw = 0; draw < 3; ++draw) {
    Registration record{store.randomId(), tenant, kind, shards, nowUnixMs};
    validate(record);
    if (!attempted.insert(record.namespaceId).second) continue;
    if (co_await store.deleted(record.namespaceId)) continue;
    if (co_await store.registerOnce(record)) co_return record;
  }
  failConflict("repeated namespace id collisions");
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
  auto committed = co_await publish(base.revision, record);
  if (!committed) co_return std::nullopt;
  KJ_REQUIRE(committed->tenantId == tenant && committed->kind == kind && committed->shards == shards &&
      committed->namespaceId != restoreSource, "unexpected published namespace");
  // Uncertain reads propagate without either success or a corrective edit.
  if ((co_await live(store, committed->namespaceId, tenant)) != committed) {
    co_await store.withdrawIntroduction(*committed);
    failConflict("namespace unavailable after publication");
  }
  co_return committed;
}

kj::Promise<void> deleteNamespace(NamespaceStore& store, Registration record, uint64_t nowUnixMs) {
  auto found = co_await store.registration(record.namespaceId);
  if (!found) co_return;  // already retired
  KJ_REQUIRE(found == record, "namespace registration mismatch");
  if (!(co_await store.deleted(record.namespaceId))) {
    KJ_REQUIRE(!(co_await store.permanentlyDeleted(record.tenantId)), "use deleted tenant cleanup");
    co_await store.markDeleting(record);
    co_await store.markDeletedOnce({record.namespaceId, nowUnixMs});
  }
  co_await finishDeletion(store, record);
}

kj::Promise<bool> revisitDeletedNamespace(NamespaceStore& store, std::string tenant, std::string id,
    uint64_t nowUnixMs) {
  if (!(co_await store.permanentlyDeleted(tenant))) co_return false;
  auto record = co_await store.registration(id);
  if (!record || record->namespaceId != id || record->tenantId != tenant) co_return false;
  if (!(co_await store.deleted(id))) {
    if (!(co_await store.hasDataOrUploads(id))) co_return false;
    co_await store.markDeletedOnce({id, nowUnixMs});
  }
  co_await finishDeletion(store, *record);
  co_return true;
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
    KJ_REQUIRE(record->namespaceId == mark.namespaceId, "namespace registration mismatch");
    co_await finishDeletion(store, *record);
  }
  // A concurrent sweep or a lost DELETE reply can leave the registration
  // absent. Finish retirement only. Later arrivals need the §5 rule 7 age check.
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
  // Repeat once, then defer so this candidate cannot starve the next.
  for (unsigned pass = 0; pass < 2; ++pass) {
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
  co_return false;
}

}  // namespace coworkerd::state
