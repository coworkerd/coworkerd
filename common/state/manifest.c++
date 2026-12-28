#include "manifest.h"

#include "deployment.h"
#include "number-tokens.h"
#include "support.h"

#include <capnp/message.h>
#include <kj/encoding.h>

#include <algorithm>
#include <charconv>
#include <climits>
#include <cmath>
#include <set>
#include <stdexcept>
#include <type_traits>

namespace coworkerd::state {
namespace {
using Value = json::Json::Reader;

void require(bool ok) {
  if (!ok) throw std::invalid_argument("invalid tenant state");
}

void checkUtf8(std::string_view bytes) {
  if (std::ranges::any_of(bytes, [](unsigned char c) { return c >= 0x80; })) {
    require(!kj::encodeUtf16(kj::arrayPtr(bytes.data(), bytes.size())).hadErrors);
  }
}

// The pinned JSON decoder converts one UTF-16 escape at a time. Convert
// surrogate pairs together first. Skip escaped backslashes, including a
// literal "\\u" supplied by the application.
std::string joinSurrogates(std::string_view bytes) {
  auto unit = [](std::string_view s) {
    require(s.size() >= 6 && s.starts_with("\\u"));
    uint16_t n;
    auto end = s.data() + 6;
    auto [p, ec] = std::from_chars(s.data() + 2, end, n, 16);
    require(ec == std::errc{} && p == end);
    return static_cast<char16_t>(n);
  };
  std::string result;
  size_t start = 0;
  size_t next = 0;
  while (true) {
    auto i = bytes.find('\\', next);
    if (i == bytes.npos) break;
    next = i + 2;
    if (!bytes.substr(i).starts_with("\\u")) continue;
    auto high = unit(bytes.substr(i));
    if (high < 0xd800 || high > 0xdfff) continue;
    auto low = unit(bytes.substr(i + 6));
    require(high <= 0xdbff && low >= 0xdc00 && low <= 0xdfff);
    char16_t pair[] = {high, low};
    auto scalar = kj::decodeUtf16(kj::arrayPtr(pair, 2));
    result.append(bytes.substr(start, i - start));
    result.append(scalar.begin(), scalar.size());
    next = start = i + 12;
  }
  if (start) result.append(bytes.substr(start));
  return result;
}

template <typename F>
auto parse(std::string_view bytes, F read, unsigned depth = TENANT_POLICY_JSON_DEPTH) {
  checkUtf8(bytes);
  auto joined = joinSurrogates(bytes);
  if (!joined.empty()) bytes = joined;
  capnp::MallocMessageBuilder message;
  auto root = message.initRoot<json::Json>();
  capnp::JsonCodec codec;
  codec.setMaxNestingDepth(depth);
  codec.decodeRaw(kj::arrayPtr(bytes.data(), bytes.size()), root);
  NumberTokens tokens(bytes, root.asReader());
  return read(root.asReader(), tokens);
}

std::string text(Value v) {
  require(v.isString());
  return {v.getString().begin(), v.getString().size()};
}

template <typename T>
T decimal(Value v) {
  auto s = text(v);
  T result;
  auto end = s.data() + s.size();
  auto [p, ec] = std::from_chars(s.data(), end, result);
  require(ec == std::errc{} && p == end && std::to_string(result) == s);
  return result;
}

constexpr std::string_view HEX = "0123456789abcdef";

bool hex(std::string_view s, size_t size) {
  return s.size() == size && s.find_first_not_of(HEX) == s.npos;
}

// Each record has one field list shared by both directions. A map key is
// data, even when it has the same spelling as a future record field.
constexpr unsigned OBJECT_FORMAT = 2;
struct Format {};
enum class JsonField { DELETION, OUTBOUND_PARAMS };
template <typename T>
struct JsonObject { T& bytes; JsonField field; };

// Encoders borrow records, decoders populate them in place.
// Most 64-bit fields are decimal strings. Mark only the fields whose
// wire representation is a JSON integer, including nullable timestamps.
template <typename T> struct Integer { T& value; };

struct Encoder;
template <typename F, typename T>
using Record = std::conditional_t<std::is_same_v<F, Encoder>, const T, T>;

template <typename F>
void fields(F& f, Record<F, Manifest>& m) {
  Format format;
  f("format", format);
  f("tenantId", m.tenantId);
  f("revision", m.revision);
  f("writer", m.writer);
  f("computation", m.computation);
  Integer createdAtUnixMs{m.createdAtUnixMs};
  f("createdAtUnixMs", createdAtUnixMs);
  Integer updatedAtUnixMs{m.updatedAtUnixMs};
  f("updatedAtUnixMs", updatedAtUnixMs);
  f("status", m.status);
  f("note", m.note);
  f("quotas", m.quotas);
  f("defaultLimits", m.defaultLimits);
  f("outbound", m.outbound);
  f("privateNetwork", m.privateNetwork);
  JsonObject deletion{m.deletion, JsonField::DELETION};
  f("deletion", deletion);
  f("hostnames", m.hostnames);
  f("workers", m.workers);
  f("databases", m.databases);
}

template <typename F>
void fields(F& f, Record<F, ManifestQuotas>& q) {
  f("workers", q.workers);
  f("versionsPerWorker", q.versionsPerWorker);
  f("packageBytes", q.packageBytes);
  f("assetFiles", q.assetFiles);
  f("assetBytes", q.assetBytes);
  f("secrets", q.secrets);
  f("secretBytes", q.secretBytes);
  f("hostnames", q.hostnames);
  f("logLinesPerSecond", q.logLinesPerSecond);
  f("logBufferBytes", q.logBufferBytes);
  f("maxWorkerCpuMs", q.maxWorkerCpuMs);
  f("maxWorkerMemoryMiB", q.maxWorkerMemoryMiB);
  f("durableObjectNamespaces", q.durableObjectNamespaces);
  f("durableObjectBytes", q.durableObjectBytes);
}

template <typename F>
void fields(F& f, Record<F, WorkerLimits>& l) {
  f("cpuMs", l.cpuMs);
  f("memoryMiB", l.memoryMiB);
  f("subrequests", l.subrequests);
  f("d1Queries", l.d1Queries);
}

template <typename F>
void fields(F& f, Record<F, TenantOutbound>& o) {
  f("worker", o.worker);
  f("entrypoint", o.entrypoint);
  JsonObject params{o.params, JsonField::OUTBOUND_PARAMS};
  f("params", params);
}

template <typename F>
void fields(F& f, Record<F, HostnamePair>& h) {
  f("number", h.number);
  Integer sequence{h.sequence};
  f("sequence", sequence);
}

template <typename F>
void fields(F& f, Record<F, Worker>& w) {
  f("active", w.active);
  f("versions", w.versions);
  f("routes", w.routes);
  f("secrets", w.secrets);
  f("namespaces", w.namespaces);
}

template <typename F>
void fields(F& f, Record<F, ManifestPointer>& p) {
  f("versionId", p.versionId);
  f("definitionHash", p.definitionHash);
  f("limits", p.limits);
}

template <typename F>
void fields(F& f, Record<F, ManifestVersion>& v) {
  f("definitionHash", v.definitionHash);
  f("uploadedRevision", v.uploadedRevision);
}

template <typename F>
void fields(F& f, Record<F, ManifestRoute>& r) {
  f("host", r.host);
  f("pathPrefix", r.pathPrefix);
}

template <typename F>
void fields(F& f, Record<F, SealedSecret>& s) {
  f("keyFingerprint", s.keyFingerprint);
  f("nonce", s.value.nonce);
  f("ciphertext", s.value.ciphertext);
  Integer setAtUnixMs{s.value.setAtUnixMs};
  f("setAtUnixMs", setAtUnixMs);
}

template <typename F>
void fields(F& f, Record<F, ManifestNamespace>& n) {
  f("id", n.id);
  f("createdRevision", n.createdRevision);
  f("status", n.status);
  f("shards", n.shards);
}

template <typename F>
void fields(F& f, Record<F, DatabaseEntry>& db) {
  fields(f, static_cast<Record<F, ManifestNamespace>&>(db));
  f("restore", db.restore);
  f("restoreReceipt", db.restoreReceipt);
  Integer restoredAtUnixMs{db.restoredAtUnixMs};
  f("restoredAtUnixMs", restoredAtUnixMs);
}

template <typename F>
void fields(F& f, Record<F, RestoreIntent>& r) {
  f("operationId", r.operationId);
  f("sourceNamespaceId", r.sourceNamespaceId);
  f("requested", r.requested);
  f("resolved", r.resolved);
}

template <typename F>
void fields(F& f, Record<F, RestorePosition>& p) {
  f("objectId", p.objectId);
  f("database", p.database);
  f("through", p.through);
  f("checksum", p.checksum);
  f("imageSha256", p.imageSha256);
}

template <typename F>
void fields(F& f, Record<F, VersionDefinition>& v) {
  Format format;
  f("format", format);
  f("workerId", v.workerId);
  f("versionId", v.versionId);
  f("compatibilityDate", v.compatibilityDate);
  f("compatibilityFlags", v.compatibilityFlags);
  f("mainModule", v.mainModule);
  f("package", v.contentHash);
  f("bindings", v.bindings);
  f("variables", v.variables);
  f("assets", v.assets);
  f("assetsNotFoundHandling", v.assetsNotFoundHandling);
  f("assetsRunWorkerFirst", v.assetsRunWorkerFirst);
  f("assetsRunWorkerFirstRules", v.assetsRunWorkerFirstRules);
  f("secrets", v.secrets);
  f("durableObjects", v.durableObjects);
  f("declaredClasses", v.declaredClasses);
  f("deletedClasses", v.deletedClasses);
  f("renamedClasses", v.renamedClasses);
  f("subrequestLimit", v.subrequestLimit);
}

template <typename F>
void fields(F& f, Record<F, BindingDefinition>& b) {
  f("name", b.name);
  f("workerId", b.workerId);
  f("entrypoint", b.entrypoint);
  f("assets", b.assets);
}

template <typename F>
void fields(F& f, Record<F, EnvironmentVariable>& v) {
  f("name", v.name);
  f("type", v.type);
  f("value", v.value);
}

template <typename F>
void fields(F& f, Record<F, DurableObjectBindingDefinition>& b) {
  f("binding", b.binding);
  f("className", b.className);
  f("database", b.database);
}

template <typename F>
void fields(F& f, Record<F, DurableObjectRename>& r) {
  f("from", r.from);
  f("to", r.to);
}

// canonicalJson and the package reader use C strings for member names.
// Refuse ambiguous names at every depth before either helper sees them.
void checkJson(Value v, bool package = false) {
  if (v.isObject()) {
    std::set<std::string_view> names;
    for (auto field: v.getObject()) {
      auto name = field.getName();
      std::string_view s(name.begin(), name.size());
      require(s.find('\0') == s.npos && names.insert(s).second);
      checkJson(field.getValue(), package);
    }
  } else if (v.isArray()) {
    for (auto item: v.getArray()) checkJson(item, package);
  } else if (v.isNumber()) {
    require(std::isfinite(v.getNumber()));
    if (package) require(v.getNumber() >= 0 && v.getNumber() < 0x1p64);
  } else if (package && v.isString()) {
    require(text(v).find('\0') == std::string::npos);
  }
}

std::string objectJson(Value v, JsonField field) {
  require(v.isObject() || (field == JsonField::DELETION && v.isNull()));
  checkJson(v);
  // Deletion progress is a manifest record even before it has a fixed
  // field list. Outbound parameters belong to the application.
  if (field == JsonField::DELETION && v.isObject()) {
    for (auto member: v.getObject()) require(member.getName() != "operationId");
  }
  return canonicalJson(v);
}

// The text list includes its terminating NUL. Even with a raised manifest
// budget, a larger string would fail when the revision was read back.
constexpr bool fitsText(size_t bytes) { return bytes <= capnp::MAX_TEXT_SIZE; }
static_assert(fitsText(536870910) && !fitsText(536870911));

// JsonCodec decodes each array or object into one inline-composite list.
// A fresh segment needs both the list tag and a far pointer landing pad.
// Divide first so even a caller-supplied size_t maximum cannot wrap.
template <typename Element>
constexpr bool fitsCollection(size_t count) {
  constexpr auto words = kj::maxValueForBits<capnp::SEGMENT_WORD_COUNT_BITS>();
  return count <= (words - 2) / capnp::sizeInWords<Element>();
}
static_assert(fitsCollection<json::Json>(178956969) && !fitsCollection<json::Json>(178956970));
static_assert(!fitsCollection<json::Json>(178956971));
static_assert(fitsCollection<json::Json::Field>(268435454) && !fitsCollection<json::Json::Field>(268435455));

struct OverBudget: std::length_error {
  OverBudget(): std::length_error("encoded tenant state too large") {}
};

struct Encoder {
  std::string out;
  uint64_t limit = UINT64_MAX;

  // For an oversized candidate, count the same escaped output in chunks.
  // Preserve the last delimiter for the map and array comma checks below.
  uint64_t* discarded = nullptr;
  void room(size_t n) {
    if (discarded && out.size() >= 4096) {
      *discarded += out.size() - 1;
      out.erase(0, out.size() - 1);
    }
    if (out.size() > limit || n > limit - out.size()) throw OverBudget{};
  }
  void write(std::string_view s) {
    if (!fitsText(s.size())) throw OverBudget{};
    room(s.size());
    checkUtf8(s);
    out += '"';
    while (!s.empty()) {
      auto part = s.substr(0, 4096);
      appendJsonEscaped(out, part);
      room(0);
      s.remove_prefix(part.size());
    }
    out += '"';
  }
  void write(const std::string& s) { write(std::string_view(s)); }
  void write(Format) { out += std::to_string(OBJECT_FORMAT); }
  void write(uint32_t n) { out += std::to_string(n); }
  void write(Integer<const uint64_t> n) { out += std::to_string(n.value); }
  void write(Integer<const std::optional<uint64_t>> n) {
    out += n.value ? std::to_string(*n.value) : "null";
  }
  void write(uint64_t n) { write(std::to_string(n)); }
  void write(int64_t n) { write(std::to_string(n)); }
  void write(bool value) { out += value ? "true" : "false"; }
  void write(JsonObject<const std::string> v) {
    if (v.field == JsonField::DELETION && v.bytes.empty()) out += "null";
    else {
      // Deletion is one level below the root, outbound.params is two.
      auto depth = TENANT_POLICY_JSON_DEPTH - (v.field == JsonField::DELETION ? 1 : 2);
      out += parse(v.bytes, [&](Value value, const auto&) { return objectJson(value, v.field); }, depth);
    }
  }
  void write(const ComputationId& id) {
    out += '"';
    for (auto b: id) {
      out += HEX[b >> 4];
      out += HEX[b & 15];
    }
    out += '"';
  }
  void write(const std::variant<int64_t, RestorePosition>& point) {
    std::visit([&](auto& p) { write(p); }, point);
  }
  template <typename T>
  void write(const std::optional<T>& value) {
    if (value) write(*value);
    else out += "null";
  }
  template <typename T>
  void write(const std::vector<T>& items) {
    if (!fitsCollection<json::Json>(items.size())) throw OverBudget{};
    if constexpr (std::is_same_v<T, ManifestRoute>) {
      if (!std::is_sorted(items.begin(), items.end())) {
        auto sorted = items;
        std::sort(sorted.begin(), sorted.end());
        return write(sorted);
      }
      require(std::adjacent_find(items.begin(), items.end()) == items.end());
    }
    out += '[';
    for (auto& item: items) {
      if (out.back() != '[') out += ',';
      write(item);
    }
    out += ']';
  }
  void operator()(std::string_view name, auto& value) {
    if (out.back() != '{') out += ',';
    write(name);
    out += ':';
    write(value);
  }
  template <typename T>
  void write(const std::map<std::string, T>& entries) {
    if (!fitsCollection<json::Json::Field>(entries.size())) throw OverBudget{};
    out += '{';
    for (auto& [name, value]: entries) (*this)(name, value);
    out += '}';
  }
  void write(const auto& value) {
    out += '{';
    fields(*this, value);
    out += '}';
  }
};

// Protocol numbers are compared by their tokens, before rounding (§4.1).
struct Decoder {
  const NumberTokens& tokens;
  bool unknown = false;

  std::optional<uint64_t> integer(Value v) {
    require(v.isNumber());
    return exactInteger(tokens(v));
  }
  void read(Value v, Format) { require(integer(v) == OBJECT_FORMAT); }
  void read(Value v, std::string& s) { s = text(v); }
  void read(Value v, bool& flag) {
    require(v.isBoolean());
    flag = v.getBoolean();
  }
  void read(Value v, uint32_t& n) {
    auto exact = integer(v);
    require(exact && *exact <= UINT32_MAX);
    n = static_cast<uint32_t>(*exact);
  }
  void read(Value v, uint64_t& n) { n = decimal<uint64_t>(v); }
  void read(Value v, Integer<uint64_t> n) {
    auto value = integer(v);
    require(value.has_value());
    n.value = *value;
  }
  void read(Value v, Integer<std::optional<uint64_t>> n) {
    if (!v.isNull()) read(v, Integer{n.value.emplace()});
  }
  void read(Value v, JsonObject<std::string> data) { data.bytes = objectJson(v, data.field); }
  void read(Value v, ComputationId& id) {
    auto s = text(v);
    require(hex(s, 2 * id.size()));
    for (size_t i = 0; i < id.size(); ++i) id[i] = 16 * HEX.find(s[2 * i]) + HEX.find(s[2 * i + 1]);
  }
  void read(Value v, std::variant<int64_t, RestorePosition>& point) {
    if (v.isString()) point = decimal<int64_t>(v);
    else read(v, point.emplace<RestorePosition>());
  }
  template <typename T>
  void read(Value v, std::optional<T>& value) {
    if (!v.isNull()) read(v, value.emplace());
  }
  template <typename T>
  void read(Value v, std::vector<T>& items) {
    require(v.isArray());
    for (auto item: v.getArray()) read(item, items.emplace_back());
  }
  template <typename T>
  void read(Value v, std::map<std::string, T>& entries) {
    require(v.isObject());
    for (auto field: v.getObject()) {
      auto name = field.getName();
      auto [it, inserted] = entries.try_emplace(std::string(name.begin(), name.size()));
      require(inserted);
      read(field.getValue(), it->second);
    }
  }
  // A defined field occurs once, even with equal values. Unknown fields
  // are skipped even when repeated (§5 rule 6). Hashed objects refuse them
  // through `unknown`.
  void read(Value v, auto& record) {
    require(v.isObject());
    std::map<std::string_view, Value> remaining;
    std::set<std::string_view> repeated;
    for (auto field: v.getObject()) {
      auto name = field.getName();
      std::string_view s(name.begin(), name.size());
      if (!remaining.emplace(s, field.getValue()).second) repeated.insert(s);
    }
    auto take = [&](std::string_view name, auto& field) {
      auto it = remaining.find(name);
      require(it != remaining.end() && !repeated.contains(name));
      read(it->second, field);
      remaining.erase(it);
    };
    fields(take, record);
    // Only Restore consumes this field. In other defined records it is
    // reserved even for read-only readers. Map keys and application JSON
    // are read by separate overloads above.
    require(!remaining.contains("operationId"));
    unknown |= !remaining.empty();
  }
};

bool validSecret(const SecretIdentity& id) {
  return validTenantId(id.tenantId) && deploymentSafeName(id.worker) && environmentName(id.name);
}

size_t binarySize(const std::string& base64) {
  if (!fitsText(base64.size())) throw OverBudget{};
  auto data = kj::decodeBase64(kj::arrayPtr(base64.data(), base64.size()));
  require(!data.hadErrors && base64.find('\0') == base64.npos &&
      kj::encodeBase64(data.asPtr()) == base64.c_str());
  return data.size();
}

void checkNamespace(const ManifestNamespace& entry, uint64_t revision) {
  key(NamespaceKey{entry.id, false});
  require(entry.createdRevision && entry.createdRevision <= revision && entry.shards == 1024);
  require(entry.status == "active" || entry.status == "deleting" || entry.status == "restoring");
}

void checkRestore(const DatabaseEntry& db, std::set<std::string_view>& operations) {
  require((db.status == "restoring") == db.restore.has_value());
  require(!db.restoreReceipt || db.status == "active");
  require(db.restoredAtUnixMs.has_value() == db.restoreReceipt.has_value() && db.restoredAtUnixMs != 0u);
  if (!db.restore && !db.restoreReceipt) return;
  const auto& r = db.restore ? *db.restore : *db.restoreReceipt;
  require(validRestoreOperationId(r.operationId) && operations.insert(r.operationId).second);
  key(NamespaceKey{r.sourceNamespaceId, false});
  require(r.sourceNamespaceId != db.id && r.resolved.through > 0);
  require(r.resolved.database == 0 && r.resolved.objectId == databaseRootId(r.sourceNamespaceId));
  require(hex(r.resolved.imageSha256, 64));
  require((r.resolved.checksum >> 63) == 1);
  if (auto bookmark = std::get_if<RestorePosition>(&r.requested)) {
    require(*bookmark == r.resolved);
  }
}

// A pointer must name its retained version. Otherwise a walk of the version
// tables alone would miss part of the proposed graph.
void checkVersions(const Manifest& m) {
  std::set<std::string> definitions;
  for (const auto& [name, w]: m.workers) {
    require(deploymentSafeName(name));
    if (w.active) {
      auto version = w.versions.find(w.active->versionId);
      require(version != w.versions.end() && version->second.definitionHash == w.active->definitionHash);
    }
    for (const auto& [label, version]: w.versions) {
      require(deploymentSafeName(label) && version.uploadedRevision && version.uploadedRevision <= m.revision);
      key(CodeKey{m.tenantId, CodeKey::DEFINITION, version.definitionHash});
      // Distinct combinations of Worker and label cannot share a definition.
      require(definitions.insert(version.definitionHash).second);
    }
  }
}

void checkIdentity(const Manifest& m) {
  key(ManifestKey{m.tenantId, m.revision});
  writerPrefix(m.writer);
  require(m.status == "active" || m.status == "deleting");
  if (m.outbound) {
    const auto& o = *m.outbound;
    require(validTenantId(tenantOf(o.worker)) && deploymentSafeName(workerNameOf(o.worker)));
  }
  for (auto& [hostname, pair]: m.hostnames) {
    key(HostnameKey{hostname, pair.sequence});
    require(!pair.number.empty() && pair.number.find('\0') == std::string::npos);
  }
  checkVersions(m);
  std::set<std::string> namespaces;
  std::set<std::string_view> operations;
  for (auto& [name, db]: m.databases) {
    require(!name.empty() && namespaces.insert(db.id).second);
    checkNamespace(db, m.revision);
    checkRestore(db, operations);
  }
  for (auto& [name, w]: m.workers) {
    for (const auto& [secret, value]: w.secrets) require(environmentName(secret));
    for (auto& [className, entry]: w.namespaces) {
      require(!className.empty() && namespaces.insert(entry.id).second && entry.status != "restoring");
      checkNamespace(entry, m.revision);
    }
  }
}

// Read old revisions even if an operator has since lowered a publication
// limit. A write always accounts for the final, complete proposed revision.
std::optional<ManifestError> encode(const Manifest& m, ManifestLimits limits, std::string& bytes) {
  if (m.readOnly) return ManifestError::UNKNOWN_FIELD;
  try {
    checkIdentity(m);
    auto count = m.quotas.secrets, budget = m.quotas.secretBytes;
    for (const auto& [name, w]: m.workers) {
      if (w.versions.size() > m.quotas.versionsPerWorker || w.versions.size() > limits.versions)
        return ManifestError::VERSIONS;
      limits.versions -= w.versions.size();
      if (w.routes.size() > limits.routes) return ManifestError::ROUTES;
      limits.routes -= w.routes.size();
      if (w.secrets.size() > count) return ManifestError::SECRETS;
      count -= w.secrets.size();
      for (const auto& [secret, value]: w.secrets) {
        auto size = sealedBytes(value);
        if (size > budget) return ManifestError::SECRET_BYTES;
        budget -= size;
      }
    }
    Encoder encoder;
    encoder.limit = limits.encodedBytes;
    encoder.write(m);
    if (encoder.out.size() > limits.encodedBytes) return ManifestError::TOO_LARGE;
    bytes = std::move(encoder.out);
    return std::nullopt;
  } catch (const OverBudget&) {
    return ManifestError::TOO_LARGE;
  } catch (const std::invalid_argument&) {
    return ManifestError::IDENTITY;
  } catch (const kj::Exception&) {
    return ManifestError::IDENTITY;
  }
}
}  // namespace

std::string databaseRootId(std::string_view namespaceId) {
  require(hex(namespaceId, 64));
  auto bytes = kj::decodeHex(kj::arrayPtr(namespaceId.data(), namespaceId.size()));
  std::string raw(bytes.asChars().begin(), bytes.size());
  return sha256Hex(raw + "name" + DATABASE_OBJECT_NAME);
}

bool validRestoreOperationId(std::string_view id) {
  return id.size() >= 16 && id.size() <= 128 && std::ranges::all_of(id, [](char c) {
    return (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '-';
  });
}

uint64_t sealedBytes(const SealedSecret& s) {
  require(hex(s.keyFingerprint, 12));
  auto nonce = binarySize(s.value.nonce);
  auto body = binarySize(s.value.ciphertext);
  require(nonce == 12 && body >= 16);
  return nonce + body;
}

// EVP takes a signed length. KJ takes and returns signed lengths for
// base64. Each full or partial group of three bytes including the tag
// needs four characters, all in one readable manifest text field.
static constexpr bool fitsSeal(size_t bytes, size_t textLimit = capnp::MAX_TEXT_SIZE) {
  constexpr size_t tag = 16;
  const auto groups = std::min<size_t>(textLimit, INT_MAX) / 4;
  return groups * 3 >= tag && bytes <= groups * 3 - tag;
}
static_assert(fitsSeal(1610612717, INT_MAX) && !fitsSeal(1610612718, INT_MAX));
static_assert(!fitsSeal(1610612720, SIZE_MAX));
static_assert(fitsSeal(402653165) && !fitsSeal(402653166));

SealedSecret seal(const SecretsKey& key, const SecretIdentity& id, std::string_view plaintext, uint64_t now) {
  require(validSecret(id) && hex(key.fingerprint(), 12) && fitsSeal(plaintext.size()));
  return {key.fingerprint(), key.seal(secretAad(id.tenantId, id.worker, id.name), std::string(plaintext), now)};
}

std::optional<std::string> open(std::span<const SecretsKey> keys, const SecretIdentity& id, const SealedSecret& s) {
  if (!validSecret(id) || !hex(s.keyFingerprint, 12) ||
      !fitsText(s.value.nonce.size()) || !fitsText(s.value.ciphertext.size())) return std::nullopt;
  for (const auto& key: keys) {
    if (key.fingerprint() != s.keyFingerprint) continue;
    if (auto plain = key.open(secretAad(id.tenantId, id.worker, id.name), s.value)) return plain;
  }
  return std::nullopt;
}

std::optional<uint64_t> latestManifestRevision(std::string_view tenantId, std::span<const ListedObject> page) {
  std::optional<uint64_t> latest;
  for (const auto& object: page) {
    auto parsed = parseKey(object.key);
    if (!parsed) continue;
    auto revision = std::get_if<ManifestKey>(&*parsed);
    if (revision && revision->tenantId == tenantId && revision->revision > latest) latest = revision->revision;
  }
  return latest;
}

uint64_t encodedManifestSize(const Manifest& m) {
  uint64_t discarded = 0;
  Encoder encoder;
  encoder.discarded = &discarded;
  encoder.write(m);
  return discarded + encoder.out.size();
}

std::variant<std::string, ManifestError> tryEncodeManifest(const Manifest& m, ManifestLimits limits) {
  std::string bytes;
  if (auto error = encode(m, limits, bytes)) return *error;
  return bytes;
}

std::string encodeManifest(const Manifest& m, ManifestLimits limits) {
  auto result = tryEncodeManifest(m, limits);
  if (auto error = std::get_if<ManifestError>(&result)) {
    if (*error == ManifestError::TOO_LARGE) throw std::length_error("encoded tenant manifest too large");
    throw std::invalid_argument("tenant manifest cannot be published");
  }
  return std::get<std::string>(std::move(result));
}

Manifest decodeManifest(std::string_view bytes, std::string_view tenantId, uint64_t revision) {
  return decodeManifest(bytes, tenantId, revision, ManifestLimits{}.encodedBytes);
}

Manifest decodeManifest(std::string_view bytes, std::string_view tenantId, uint64_t revision, uint64_t readLimit) {
  if (bytes.size() > readLimit) throw std::length_error("stored tenant manifest too large");
  return parse(bytes, [&](Value root, const NumberTokens& tokens) {
    Decoder decoder{tokens};
    Manifest result{};
    decoder.read(root, result);
    require(result.tenantId == tenantId && result.revision == revision);
    checkIdentity(result);
    for (auto& [name, worker]: result.workers) {
      std::sort(worker.routes.begin(), worker.routes.end());
      require(std::adjacent_find(worker.routes.begin(), worker.routes.end()) == worker.routes.end());
      for (const auto& [secret, value]: worker.secrets) sealedBytes(value);
    }
    result.readOnly = decoder.unknown;
    return result;
  });
}

std::optional<ManifestError> validate(const Manifest& m, ManifestLimits limits,
    const std::function<bool(const CodeKey&)>& existsBelowTenant) {
  std::string bytes;
  if (auto error = encode(m, limits, bytes)) return error;
  for (auto& root: ManifestContentGraph().references(m)) {
    if (!existsBelowTenant(root)) return ManifestError::MISSING_CONTENT;
  }
  return std::nullopt;
}

namespace {
CodeObject object(std::string tenantId, CodeKey::Kind kind, std::string bytes) {
  CodeKey id{std::move(tenantId), kind, sha256Hex(bytes)};
  key(id);
  return {std::move(id), std::move(bytes)};
}

void checkHash(const CodeObject& o, CodeKey::Kind kind) {
  key(o.key);
  require(o.key.kind == kind && sha256Hex(o.bytes) == o.key.hash);
}

// Input location, the old bundle/package distinction and the derived hash
// have no fields on disk. Class renames are ordered migration operations.
void normalize(VersionDefinition& v, const std::string& tenantId, const std::string& worker) {
  auto full = workerFullId(tenantId, worker);
  require(deploymentSafeName(worker) && (v.workerId.empty() || v.workerId == full));
  v.workerId = full;
  require(deploymentSafeName(v.versionId) && (v.format == "v1" || v.format == "v2"));
  require(v.mainModule.empty() ? v.assets : moduleSafeName(v.mainModule));
  key(CodeKey{tenantId, CodeKey::PACKAGE, v.contentHash});
  for (const auto& b: v.bindings) {
    if (b.assets) require(b.workerId.empty() && b.entrypoint.empty());
    else require(tenantOf(b.workerId) == tenantId && deploymentSafeName(workerNameOf(b.workerId)));
  }
  std::ranges::sort(v.bindings, {}, &BindingDefinition::name);
  std::ranges::sort(v.variables, {}, &EnvironmentVariable::name);
  std::ranges::sort(v.durableObjects, {}, &DurableObjectBindingDefinition::binding);
  std::ranges::sort(v.compatibilityFlags);
  std::ranges::sort(v.secrets);
  std::ranges::sort(v.declaredClasses);
  std::ranges::sort(v.deletedClasses);
  std::ranges::sort(v.assetsRunWorkerFirstRules);
  std::set<std::string> names;
  for (auto& b: v.bindings) require(deploymentSafeName(b.name) && names.insert(b.name).second);
  for (auto& b: v.durableObjects) require(environmentName(b.binding) && names.insert(b.binding).second);
  for (auto& var: v.variables) require(environmentName(var.name) && names.insert(var.name).second);
  for (auto& s: v.secrets) require(environmentName(s) && names.insert(s).second);
}

std::string definitionBytes(VersionDefinition& v, const std::string& tenantId, const std::string& worker) {
  normalize(v, tenantId, worker);
  Encoder e;
  e.write(v);
  return std::move(e.out);
}

std::string packageBytes(const PackageContents& contents) {
  if (!fitsCollection<json::Json>(contents.modules.size()) ||
      !fitsCollection<json::Json>(contents.assets.size())) throw OverBudget{};
  // packageJson quotes C strings. Reject a suffix it would discard.
  auto intact = [](const std::string& s) { return s.find('\0') == s.npos; };
  for (auto& m: contents.modules) require(intact(m.name) && intact(m.type) && intact(m.sha256));
  for (auto& a: contents.assets) require(intact(a.path) && intact(a.contentType) && intact(a.sha256));
  return "{\"format\":" + std::to_string(OBJECT_FORMAT) + ",\"directory\":" + packageJson(contents) + '}';
}

// The top-level format accepts any numeric spelling of 1. Inside the
// directory only file sizes are numbers. Check their original integer
// tokens before passing them on, so e.g. 2^53 + 1 cannot become 2^53.
void checkDirectorySizes(std::string_view bytes) {
  unsigned depth = 0;
  bool quoted = false;
  for (size_t i = 0; i < bytes.size(); ++i) {
    auto c = bytes[i];
    if (quoted && c == '\\') ++i;
    else if (c == '"') quoted = !quoted;
    else if (quoted) continue;
    else if (c == '{' || c == '[') ++depth;
    else if (c == '}' || c == ']') --depth;
    else if (depth > 1 && (c == '-' || (c >= '0' && c <= '9'))) {
      auto end = bytes.find_first_of(" \t\r\n,]}", i);
      require(end != bytes.npos);
      uint64_t n;
      auto [p, ec] = std::from_chars(bytes.data() + i, bytes.data() + end, n);
      require(ec == std::errc{} && p == bytes.data() + end);
      double decoded = static_cast<double>(n);
      require(decoded < 0x1p64 && static_cast<uint64_t>(decoded) == n);
      i = end - 1;
    }
  }
}

PackageContents parseDirectory(std::string_view bytes, const AssetLimits& limits) {
  return parse(bytes, [&](Value root, const NumberTokens& tokens) {
    // The hash covers the original bytes. Equivalent JSON spelling is
    // allowed, but every field of a hashed object must be understood.
    require(root.isObject() && root.getObject().size() == 2);
    Decoder{tokens}.read(json::field(root, "format"), Format{});
    auto data = json::field(root, "directory");
    checkJson(data, true);
    require(data.isObject());
    for (auto f: data.getObject()) {
      if (f.getName() == "assets") require(f.getValue().isArray());
    }
    checkDirectorySizes(bytes);
    auto result = readPackage(json::encodeCompact(data), limits);
    // Compare in integer space even when a limit itself rounds up as a
    // double. Subtraction also catches a wrapped aggregate.
    auto remaining = limits.maxTotalBytes;
    for (auto& a: result.assets) {
      require(a.bytes <= limits.maxFileBytes && a.bytes <= remaining);
      remaining -= a.bytes;
    }
    return result;
  });
}

bool matches(const Manifest& m, const VersionDefinition& v) {
  auto it = m.workers.find(workerNameOf(v.workerId));
  if (tenantOf(v.workerId) != m.tenantId || it == m.workers.end()) return false;
  auto entry = it->second.versions.find(v.versionId);
  return entry != it->second.versions.end() && entry->second.definitionHash == v.definitionHash;
}

template <typename F>
bool valid(F check) {
  try {
    return check();
  } catch (const std::invalid_argument&) {
    return false;
  } catch (const kj::Exception&) {
    return false;
  }
}
}  // namespace

CodeObject definition(std::string tenantId, std::string worker, const VersionDefinition& input) {
  auto v = input;
  auto bytes = definitionBytes(v, tenantId, worker);
  auto result = object(std::move(tenantId), CodeKey::DEFINITION, std::move(bytes));
  require(input.definitionHash.empty() || input.definitionHash == result.key.hash);
  return result;
}

CodeObject package(std::string tenantId, const PackageContents& contents) {
  auto bytes = packageBytes(contents);
  // Admission policy applies to new uploads only.
  parseDirectory(bytes, AssetLimits::fromEnvironment());
  return object(std::move(tenantId), CodeKey::PACKAGE, std::move(bytes));
}

CodeObject module(std::string tenantId, std::string bytes) {
  return object(std::move(tenantId), CodeKey::MODULE, std::move(bytes));
}

VersionDefinition readDefinition(const CodeObject& o) {
  checkHash(o, CodeKey::DEFINITION);
  return parse(o.bytes, [&](Value root, const NumberTokens& tokens) {
    VersionDefinition v;
    Decoder decoder{tokens};
    decoder.read(root, v);
    require(!decoder.unknown && tenantOf(v.workerId) == o.key.tenantId);
    normalize(v, o.key.tenantId, workerNameOf(v.workerId));
    v.format = "v2";
    v.definitionHash = o.key.hash;
    return v;
  });
}

PackageContents readDirectory(const CodeObject& o) {
  checkHash(o, CodeKey::PACKAGE);
  return parseDirectory(o.bytes, {UINT64_MAX, UINT64_MAX, UINT64_MAX});
}

bool matchesDefinition(const Manifest& m, const CodeObject& o) {
  return valid([&] { return matches(m, readDefinition(o)); });
}

bool verifyContent(const CodeObject& o) {
  return valid([&] {
    switch (o.key.kind) {
      case CodeKey::DEFINITION: readDefinition(o); break;
      case CodeKey::PACKAGE: readDirectory(o); break;
      case CodeKey::MODULE: checkHash(o, CodeKey::MODULE); break;
      default: return false;
    }
    return true;
  });
}

std::vector<CodeKey> ManifestContentGraph::references(const Manifest& m) const {
  std::vector<CodeKey> roots;
  require(validTenantId(m.tenantId));
  checkVersions(m);
  for (const auto& [name, worker]: m.workers) {
    for (const auto& [label, version]: worker.versions) {
      roots.push_back({m.tenantId, CodeKey::DEFINITION, version.definitionHash});
    }
  }
  return roots;
}

std::vector<CodeKey> ManifestContentGraph::references(const CodeObject& o) const {
  std::vector<CodeKey> children;
  const auto& tenant = o.key.tenantId;
  switch (o.key.kind) {
    case CodeKey::DEFINITION:
      children.push_back({tenant, CodeKey::PACKAGE, readDefinition(o).contentHash});
      break;
    case CodeKey::PACKAGE: {
      auto contents = readDirectory(o);
      std::set<std::string_view> seen;
      auto add = [&](const auto& entry) {
        if (seen.insert(entry.sha256).second) children.push_back({tenant, CodeKey::MODULE, entry.sha256});
      };
      for (const auto& m: contents.modules) add(m);
      for (const auto& a: contents.assets) add(a);
      break;
    }
    case CodeKey::MODULE: checkHash(o, CodeKey::MODULE); break;
    default: require(false);
  }
  return children;
}

std::optional<ManifestError> validateContent(const Manifest& m, ManifestLimits limits, const ReadContent& fetch,
    const std::set<std::string>& inherited) {
  // Group the requirements first. A directory shared by many versions
  // needs one read, and a verified leaf supplies the size for all aliases.
  // Neither cache survives this validation of this tenant.
  struct Use {
    bool assets;
    std::set<std::string> mains;
  };
  std::map<std::string, Use> uses;
  auto error = validate(m, limits, [&](const CodeKey& root) {
    if (inherited.contains(root.hash)) return true;
    auto def = fetch(root);
    if (!def || def->key != root) return false;
    return valid([&] {
      auto v = readDefinition(*def);
      if (!matches(m, v)) return false;
      auto& use = uses.try_emplace(v.contentHash, Use{v.assets, {}}).first->second;
      if (!v.mainModule.empty()) use.mains.insert(v.mainModule);
      return use.assets == v.assets;
    });
  });
  if (error) return error;

  std::map<std::string, uint64_t> sizes;
  auto present = [&](const auto& entry) {
    auto [it, first] = sizes.try_emplace(entry.sha256, entry.bytes);
    if (!first) return it->second == entry.bytes;
    CodeKey id{m.tenantId, CodeKey::MODULE, entry.sha256};
    auto leaf = fetch(id);
    return leaf && leaf->key == id && leaf->bytes.size() == entry.bytes && verifyContent(*leaf);
  };
  for (auto& [hash, use]: uses) {
    CodeKey packageKey{m.tenantId, CodeKey::PACKAGE, hash};
    auto dir = fetch(packageKey);
    if (!dir || dir->key != packageKey) return ManifestError::MISSING_CONTENT;
    PackageContents contents;
    if (!valid([&] {
      contents = readDirectory(*dir);
      return use.assets == !contents.assets.empty();
    })) return ManifestError::MISSING_CONTENT;
    for (const auto& module: contents.modules) {
      if (!present(module)) return ManifestError::MISSING_CONTENT;
      if (module.type == "esm" || module.type == "cjs") use.mains.erase(module.name);
    }
    if (!use.mains.empty() || !std::ranges::all_of(contents.assets, present))
      return ManifestError::MISSING_CONTENT;
  }
  return std::nullopt;
}
}  // namespace coworkerd::state
