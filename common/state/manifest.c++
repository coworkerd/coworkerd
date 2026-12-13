#include "manifest.h"

#include "support.h"

#include <capnp/message.h>
#include <kj/encoding.h>

#include <algorithm>
#include <charconv>
#include <climits>
#include <set>
#include <stdexcept>

namespace coworkerd::state {
namespace {
using Value = json::Json::Reader;

void require(bool ok) {
  if (!ok) throw std::invalid_argument("invalid tenant state");
}

template <typename F>
auto parse(std::string_view bytes, F read) {
  capnp::MallocMessageBuilder message;
  auto root = message.initRoot<json::Json>();
  capnp::JsonCodec codec;
  codec.setMaxNestingDepth(TENANT_POLICY_JSON_DEPTH);
  codec.decodeRaw(kj::arrayPtr(bytes.data(), bytes.size()), root);
  return read(root.asReader());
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
constexpr unsigned OBJECT_FORMAT = 1;
struct Format {};
struct JsonObject { std::string& bytes; bool nullable; };

void fields(auto& f, Manifest& m) {
  Format format;
  f("format", format);
  f("tenantId", m.tenantId);
  f("revision", m.revision);
  f("writer", m.writer);
  f("computation", m.computation);
  f("generation", m.generation);
  f("createdAtUnixMs", m.createdAtUnixMs);
  f("updatedAtUnixMs", m.updatedAtUnixMs);
  f("status", m.status);
  f("note", m.note);
  f("quotas", m.quotas);
  f("defaultLimits", m.defaultLimits);
  f("outbound", m.outbound);
  f("privateNetwork", m.privateNetwork);
  JsonObject deletion{m.deletion, true};
  f("deletion", deletion);
  f("hostnames", m.hostnames);
  f("workers", m.workers);
  f("databases", m.databases);
}

void fields(auto& f, ManifestQuotas& q) {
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

void fields(auto& f, WorkerLimits& l) {
  f("cpuMs", l.cpuMs);
  f("memoryMiB", l.memoryMiB);
  f("subrequests", l.subrequests);
  f("d1Queries", l.d1Queries);
}

void fields(auto& f, TenantOutbound& o) {
  f("worker", o.worker);
  f("entrypoint", o.entrypoint);
  JsonObject params{o.params, false};
  f("params", params);
}

void fields(auto& f, HostnamePair& h) {
  f("number", h.number);
  f("sequence", h.sequence);
}

void fields(auto& f, Worker& w) {
  f("active", w.active);
  f("versions", w.versions);
  f("routes", w.routes);
  f("secrets", w.secrets);
  f("namespaces", w.namespaces);
}

void fields(auto& f, ManifestPointer& p) {
  f("versionId", p.versionId);
  f("definitionHash", p.definitionHash);
  f("limits", p.limits);
}

void fields(auto& f, ManifestVersion& v) {
  f("definitionHash", v.definitionHash);
  f("uploadedRevision", v.uploadedRevision);
}

void fields(auto& f, ManifestRoute& r) {
  f("host", r.host);
  f("pathPrefix", r.pathPrefix);
}

void fields(auto& f, SealedSecret& s) {
  f("keyFingerprint", s.keyFingerprint);
  f("nonce", s.value.nonce);
  f("ciphertext", s.value.ciphertext);
  f("setAtUnixMs", s.value.setAtUnixMs);
}

void fields(auto& f, ManifestNamespace& n) {
  f("id", n.id);
  f("createdRevision", n.createdRevision);
  f("status", n.status);
  f("shards", n.shards);
}

void fields(auto& f, DatabaseEntry& db) {
  fields(f, static_cast<ManifestNamespace&>(db));
  f("restore", db.restore);
}

void fields(auto& f, RestoreIntent& r) {
  f("sourceNamespaceId", r.sourceNamespaceId);
  f("requested", r.requested);
  f("resolved", r.resolved);
}

void fields(auto& f, RestorePosition& p) {
  f("objectId", p.objectId);
  f("database", p.database);
  f("through", p.through);
  f("checksum", p.checksum);
}

void fields(auto& f, VersionDefinition& v) {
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

void fields(auto& f, BindingDefinition& b) {
  f("name", b.name);
  f("workerId", b.workerId);
  f("entrypoint", b.entrypoint);
  f("assets", b.assets);
}

void fields(auto& f, EnvironmentVariable& v) {
  f("name", v.name);
  f("type", v.type);
  f("value", v.value);
}

void fields(auto& f, DurableObjectBindingDefinition& b) {
  f("binding", b.binding);
  f("className", b.className);
  f("database", b.database);
}

void fields(auto& f, DurableObjectRename& r) {
  f("from", r.from);
  f("to", r.to);
}

// The raw objects hold application data, not additional codec fields.
// Validate before embedding, reject duplicate keys and order the members.
std::string objectJson(Value v, bool nullable) {
  require(v.isObject() || (nullable && v.isNull()));
  return canonicalJson(v);
}

struct Encoder {
  std::string out;
  void write(std::string_view s) {
    out += '"';
    appendJsonEscaped(out, s);
    out += '"';
  }
  void write(std::string& s) { write(std::string_view(s)); }
  void write(Format) { out += std::to_string(OBJECT_FORMAT); }
  void write(uint32_t n) { out += std::to_string(n); }
  void write(uint64_t n) { write(std::to_string(n)); }
  void write(int64_t n) { write(std::to_string(n)); }
  void write(bool value) { out += value ? "true" : "false"; }
  void write(JsonObject v) {
    if (v.nullable && v.bytes.empty()) out += "null";
    else out += parse(v.bytes, [&](Value value) { return objectJson(value, v.nullable); });
  }
  void write(ComputationId& id) {
    out += '"';
    for (auto b: id) {
      out += HEX[b >> 4];
      out += HEX[b & 15];
    }
    out += '"';
  }
  void write(std::variant<int64_t, RestorePosition>& point) {
    std::visit([&](auto& p) { write(p); }, point);
  }
  template <typename T>
  void write(std::optional<T>& value) {
    if (value) write(*value);
    else out += "null";
  }
  template <typename T>
  void write(std::vector<T>& items) {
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
  void write(std::map<std::string, T>& entries) {
    out += '{';
    for (auto& [name, value]: entries) (*this)(name, value);
    out += '}';
  }
  void write(auto& value) {
    out += '{';
    fields(*this, value);
    out += '}';
  }
};

struct Decoder {
  bool unknown = false;

  void read(Value v, Format) {
    require(v.isNumber() && v.getNumber() == OBJECT_FORMAT);
  }
  void read(Value v, std::string& s) { s = text(v); }
  void read(Value v, bool& flag) {
    require(v.isBoolean());
    flag = v.getBoolean();
  }
  void read(Value v, uint32_t& n) {
    require(v.isNumber() && v.getNumber() >= 0 && v.getNumber() <= UINT32_MAX);
    n = static_cast<uint32_t>(v.getNumber());
    require(n == v.getNumber());
  }
  void read(Value v, uint64_t& n) { n = decimal<uint64_t>(v); }
  void read(Value v, JsonObject data) { data.bytes = objectJson(v, data.nullable); }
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
  void read(Value v, auto& record) {
    require(v.isObject());
    std::map<std::string_view, Value> remaining;
    for (auto field: v.getObject()) {
      auto name = field.getName();
      require(remaining.emplace(std::string_view(name.begin(), name.size()), field.getValue()).second);
    }
    auto take = [&](std::string_view name, auto& field) {
      auto it = remaining.find(name);
      require(it != remaining.end());
      read(it->second, field);
      remaining.erase(it);
    };
    fields(take, record);
    unknown |= !remaining.empty();
  }
};

bool validSecret(const SecretIdentity& id) {
  return validTenantId(id.tenantId) && deploymentSafeName(id.worker) && environmentName(id.name);
}

size_t binarySize(const std::string& base64) {
  auto data = kj::decodeBase64(kj::arrayPtr(base64.data(), base64.size()));
  require(!data.hadErrors && base64.find('\0') == base64.npos &&
      kj::encodeBase64(data.asPtr()) == base64.c_str());
  return data.size();
}

void checkNamespace(const ManifestNamespace& entry, uint64_t revision) {
  key(NamespaceKey{entry.id, false});
  require(entry.createdRevision && entry.createdRevision <= revision && entry.shards);
  require(entry.status == "active" || entry.status == "deleting" || entry.status == "restoring");
}

void checkRestore(const DatabaseEntry& db) {
  require((db.status == "restoring") == db.restore.has_value());
  if (!db.restore) return;
  const auto& r = *db.restore;
  key(NamespaceKey{r.sourceNamespaceId, false});
  require(r.sourceNamespaceId != db.id && hex(r.resolved.objectId, 64));
  if (auto bookmark = std::get_if<RestorePosition>(&r.requested)) {
    require(bookmark->objectId == r.resolved.objectId && bookmark->database == r.resolved.database);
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

void checkIdentity(Manifest& m) {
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
  for (auto& [name, db]: m.databases) {
    require(!name.empty() && namespaces.insert(db.id).second);
    checkNamespace(db, m.revision);
    checkRestore(db);
  }
  for (auto& [name, w]: m.workers) {
    std::sort(w.routes.begin(), w.routes.end());
    require(std::adjacent_find(w.routes.begin(), w.routes.end()) == w.routes.end());
    for (const auto& [secret, value]: w.secrets) require(environmentName(secret));
    for (auto& [className, entry]: w.namespaces) {
      require(!className.empty() && namespaces.insert(entry.id).second && entry.status != "restoring");
      checkNamespace(entry, m.revision);
    }
  }
}

// Read old revisions even if an operator has since lowered a publication
// limit. A write always accounts for the final, complete proposed revision.
std::optional<ManifestError> encode(Manifest m, ManifestLimits limits, std::string& bytes) {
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
    encoder.write(m);
    if (encoder.out.size() > limits.encodedBytes) return ManifestError::TOO_LARGE;
    bytes = std::move(encoder.out);
    return std::nullopt;
  } catch (const std::invalid_argument&) {
    return ManifestError::IDENTITY;
  } catch (const kj::Exception&) {
    return ManifestError::IDENTITY;
  }
}
}  // namespace

uint64_t sealedBytes(const SealedSecret& s) {
  require(hex(s.keyFingerprint, 12));
  auto nonce = binarySize(s.value.nonce);
  auto body = binarySize(s.value.ciphertext);
  require(nonce == 12 && body >= 16);
  return nonce + body;
}

SealedSecret seal(const SecretsKey& key, const SecretIdentity& id, std::string_view plaintext, uint64_t now) {
  require(validSecret(id) && hex(key.fingerprint(), 12) && plaintext.size() <= INT_MAX);
  return {key.fingerprint(), key.seal(secretAad(id.tenantId, id.worker, id.name), std::string(plaintext), now)};
}

std::optional<std::string> open(std::span<const SecretsKey> keys, const SecretIdentity& id, const SealedSecret& s) {
  if (!validSecret(id) || !hex(s.keyFingerprint, 12)) return std::nullopt;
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

std::string encodeManifest(const Manifest& m, ManifestLimits limits) {
  std::string bytes;
  if (auto error = encode(m, limits, bytes)) {
    if (*error == ManifestError::TOO_LARGE) throw std::length_error("encoded tenant manifest too large");
    throw std::invalid_argument("tenant manifest cannot be published");
  }
  return bytes;
}

Manifest decodeManifest(std::string_view bytes, std::string_view tenantId, uint64_t revision) {
  return parse(bytes, [&](Value root) {
    Decoder decoder;
    Manifest result{};
    decoder.read(root, result);
    require(result.tenantId == tenantId && result.revision == revision);
    checkIdentity(result);
    for (const auto& [name, worker]: result.workers) {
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
  return "{\"format\":" + std::to_string(OBJECT_FORMAT) + ",\"directory\":" + packageJson(contents) + '}';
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
  auto result = object(std::move(tenantId), CodeKey::PACKAGE, packageBytes(contents));
  readDirectory(result);
  return result;
}

CodeObject module(std::string tenantId, std::string bytes) {
  return object(std::move(tenantId), CodeKey::MODULE, std::move(bytes));
}

VersionDefinition readDefinition(const CodeObject& o) {
  checkHash(o, CodeKey::DEFINITION);
  return parse(o.bytes, [&](Value root) {
    VersionDefinition v;
    Decoder decoder;
    decoder.read(root, v);
    require(!decoder.unknown && tenantOf(v.workerId) == o.key.tenantId);
    require(definitionBytes(v, o.key.tenantId, workerNameOf(v.workerId)) == o.bytes);
    v.format = "v2";
    v.definitionHash = o.key.hash;
    return v;
  });
}

PackageContents readDirectory(const CodeObject& o) {
  checkHash(o, CodeKey::PACKAGE);
  return parse(o.bytes, [&](Value root) {
    auto directory = readPackage(json::encodeCompact(json::field(root, "directory")));
    // This also rejects extra and repeated fields at any depth.
    require(packageBytes(directory) == o.bytes);
    return directory;
  });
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
      for (const auto& m: contents.modules) children.push_back({tenant, CodeKey::MODULE, m.sha256});
      for (const auto& a: contents.assets) children.push_back({tenant, CodeKey::MODULE, a.sha256});
      break;
    }
    case CodeKey::MODULE: checkHash(o, CodeKey::MODULE); break;
    default: require(false);
  }
  return children;
}

std::optional<ManifestError> validateContent(const Manifest& m, ManifestLimits limits, const ReadContent& fetch) {
  return validate(m, limits, [&](const CodeKey& root) {
    auto def = fetch(root);
    if (!def || def->key != root) return false;
    VersionDefinition version;
    if (!valid([&] {
      version = readDefinition(*def);
      return matches(m, version);
    })) return false;
    CodeKey packageKey{m.tenantId, CodeKey::PACKAGE, version.contentHash};
    auto dir = fetch(packageKey);
    if (!dir || dir->key != packageKey) return false;
    PackageContents contents;
    if (!valid([&] {
      contents = readDirectory(*dir);
      return true;
    })) return false;
    auto present = [&](const auto& entry) {
      CodeKey id{m.tenantId, CodeKey::MODULE, entry.sha256};
      auto leaf = fetch(id);
      return leaf && leaf->key == id && leaf->bytes.size() == entry.bytes && verifyContent(*leaf);
    };
    bool main = version.mainModule.empty() && version.assets;
    if (version.assets != !contents.assets.empty()) return false;
    for (const auto& module: contents.modules) {
      if (!present(module)) return false;
      if (module.name == version.mainModule) main = module.type == "esm" || module.type == "cjs";
    }
    return main && std::ranges::all_of(contents.assets, present);
  });
}
}  // namespace coworkerd::state
