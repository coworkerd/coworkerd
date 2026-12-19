#include "credentials.h"

#include "json.h"
#include "state/number-tokens.h"
#include "support.h"

#include <capnp/message.h>
#include <kj/encoding.h>
#include <openssl/crypto.h>
#include <openssl/rand.h>

#include <algorithm>
#include <charconv>
#include <set>

namespace coworkerd::control {
namespace {
using json::Json;
using state::CredentialKey;

// ObjectStore::get rejects larger replies. The API's 200-byte descriptions
// fit easily. A direct caller can reach this with about 11 MiB of NULs.
constexpr size_t MAX_CREDENTIAL_BYTES = 64 * 1024 * 1024;

bool tenant(std::string_view id) {
  return state::validTenantId(id) && id != "default";
}

bool hex(std::string_view text, size_t size) {
  return text.size() == size && text.find_first_not_of("0123456789abcdef") == text.npos;
}

bool valid(const Token& token) {
  return tenant(token.tenantId) && hex(token.keyId, 16) && hex(token.secret, 64);
}

bool valid(const Credential& record) {
  return tenant(record.tenantId) && hex(record.keyId, 16) && record.scope == "tenant:" + record.tenantId &&
      hex(record.secretHash, 64) && (!record.expiresUnixMs || record.createdUnixMs < record.expiresUnixMs) &&
      record.description.size() <= MAX_CREDENTIAL_BYTES &&
      !kj::encodeUtf16(kj::arrayPtr(record.description.data(), record.description.size())).hadErrors;
}

bool matches(const Credential& record, const CredentialKey& key) {
  return record.tenantId == key.tenantId && record.keyId == key.keyId && valid(record);
}

bool equalSecret(std::string_view a, std::string_view b) {
  return a.size() == b.size() && CRYPTO_memcmp(a.data(), b.data(), a.size()) == 0;
}

// JsonValue represents numbers as doubles. Timestamps use decimal strings
// so neither the expiry boundary nor the zero sentinel can be rounded.
std::string text(Json::Reader object, const char* name) {
  auto value = json::field(object, name);
  KJ_REQUIRE(value.isString(), "missing or invalid credential field");
  auto string = value.getString();
  return {string.begin(), string.size()};
}

uint64_t timestamp(Json::Reader object, const state::NumberTokens& tokens, const char* name) {
  auto value = json::field(object, name);
  KJ_REQUIRE(value.isNumber(), "missing credential time");
  auto time = state::exactInteger(tokens(value));
  KJ_REQUIRE(time.has_value(), "invalid credential time");
  return *time;
}

std::string identity(const std::string& tenantId, const std::string& keyId) {
  KJ_REQUIRE(tenant(tenantId) && hex(keyId, 16), "invalid credential identity");
  return "{\"format\":1,\"tenantId\":\"" + tenantId + "\",\"keyId\":\"" + keyId + '"';
}

// The pinned JSON reader decodes each UTF-16 escape in isolation. Combine
// adjacent escaped surrogate pairs before parsing, skipping escaped backslashes.
// Keep the original bytes for ordinary input, including literal UTF-8.
std::string_view joinSurrogates(std::string_view bytes, std::string& joined) {
  if (!bytes.contains("\\uD") && !bytes.contains("\\ud")) return bytes;
  auto unit = [](std::string_view escape) -> char16_t {
    if (escape.size() < 6 || !escape.starts_with("\\u")) return 0;
    uint16_t value;
    auto end = escape.data() + 6;
    auto result = std::from_chars(escape.data() + 2, end, value, 16);
    return result.ec == std::errc{} && result.ptr == end ? value : 0;
  };
  size_t start = 0;
  for (auto i = bytes.find('\\'); i != bytes.npos && i + 1 < bytes.size(); i = bytes.find('\\', i + 2)) {
    auto high = unit(bytes.substr(i));
    if (high < 0xd800 || high > 0xdbff) continue;
    auto low = unit(bytes.substr(i + 6));
    if (low < 0xdc00 || low > 0xdfff) continue;
    char16_t pair[]{high, low};
    auto utf8 = kj::decodeUtf16(kj::arrayPtr(pair, 2));
    joined.append(bytes.substr(start, i - start));
    joined.append(utf8.begin(), utf8.size());
    start = i + 12;
    i = start - 2;
  }
  if (!start) return bytes;
  joined.append(bytes.substr(start));
  return joined;
}

// Section 10: each defined field occurs once, even with equal values.
// Unknown fields are ignored, even repeated ones. Compare the version token
// before rounding: 1.0 and 1e0 are 1, 1.00000000000000001 is not.
template <typename T, typename Read>
std::optional<T> decode(std::string_view bytes, std::initializer_list<std::string_view> defined, Read read) {
  try {
    std::string joined;
    bytes = joinSurrogates(bytes, joined);
    capnp::MallocMessageBuilder message;
    auto root = message.initRoot<Json>();
    capnp::JsonCodec().decodeRaw(kj::arrayPtr(bytes.data(), bytes.size()), root);
    if (!root.isObject()) return std::nullopt;
    auto object = root.asReader();
    std::set<std::string_view> names;
    for (auto field : object.getObject()) {
      std::string_view name(field.getName().begin(), field.getName().size());
      if (std::ranges::find(defined, name) != defined.end() && !names.insert(name).second) return std::nullopt;
    }
    auto version = json::field(object, "format");
    state::NumberTokens tokens(bytes, object);
    if (!version.isNumber() || state::exactInteger(tokens(version)) != 1)
      return std::nullopt;
    auto result = read(object, tokens);
    if (!tenant(result.tenantId) || !hex(result.keyId, 16)) return std::nullopt;
    return result;
  } catch (const kj::Exception&) {
    // Neither the input nor parser diagnostics may escape.
    return std::nullopt;
  }
}

kj::Promise<std::optional<Revocation>> checkedMark(CredentialStore& store, CredentialKey key) {
  auto mark = co_await store.readRevocation(key);
  if (mark && (mark->tenantId != key.tenantId || mark->keyId != key.keyId)) {
    failStorage("mismatched credential revocation");
  }
  co_return mark;
}

kj::Promise<ObjectListingPage> page(CredentialStore& store, std::string prefix, uint32_t limit,
    std::string continuation, ListingProgress& progress) {
  KJ_REQUIRE(limit > 0, "empty credential page requested");
  auto result = co_await store.listPage(prefix, limit, std::move(continuation));
  progress.advance(result.nextToken);
  requireStorage(result.commonPrefixes.empty() && result.objects.size() <= limit, "invalid credential listing");
  for (auto& entry : result.objects) {
    requireStorage(entry.key.starts_with(prefix) && ObjectStore::stateKey(entry.key, false),
        "foreign or invalid key in credential listing");
  }
  co_return result;
}
}  // namespace

std::string encodeCredential(const Credential& record) {
  KJ_REQUIRE(valid(record), "invalid credential");
  auto bytes = identity(record.tenantId, record.keyId) +
      ",\"scope\":\"" + record.scope + "\",\"secretHash\":\"" + record.secretHash + "\",\"description\":\"";
  auto tail = "\",\"createdAtUnixMs\":" + std::to_string(record.createdUnixMs) +
      ",\"expiresAtUnixMs\":" + std::to_string(record.expiresUnixMs) + "}";
  // Check the actual escaped representation before the conditional create.
  // Append in chunks to bound temporary space on a rejected request.
  std::string_view remaining = record.description;
  while (!remaining.empty()) {
    auto chunk = remaining.substr(0, 64 * 1024);
    appendJsonEscaped(bytes, chunk);
    KJ_REQUIRE(bytes.size() + tail.size() <= MAX_CREDENTIAL_BYTES, "encoded credential exceeds 64 MiB");
    remaining.remove_prefix(chunk.size());
  }
  bytes += tail;
  return bytes;
}

std::optional<Credential> decodeCredential(std::string_view bytes) {
  return decode<Credential>(bytes, {"format", "tenantId", "keyId", "scope", "secretHash", "description",
      "createdAtUnixMs", "expiresAtUnixMs"}, [](Json::Reader object, const state::NumberTokens& tokens) {
    Credential record{text(object, "tenantId"), text(object, "keyId"), text(object, "scope"),
        text(object, "secretHash"), text(object, "description"), timestamp(object, tokens, "createdAtUnixMs"),
        timestamp(object, tokens, "expiresAtUnixMs")};
    KJ_REQUIRE(valid(record), "invalid credential");
    return record;
  });
}

std::string encodeRevocation(const Revocation& mark) {
  return identity(mark.tenantId, mark.keyId) +
      ",\"revokedAtUnixMs\":" + std::to_string(mark.revokedUnixMs) + "}";
}

std::optional<Revocation> decodeRevocation(std::string_view bytes) {
  return decode<Revocation>(bytes, {"format", "tenantId", "keyId", "revokedAtUnixMs"},
      [](Json::Reader object, const state::NumberTokens& tokens) {
    return Revocation{text(object, "tenantId"), text(object, "keyId"), timestamp(object, tokens, "revokedAtUnixMs")};
  });
}

std::string encodeToken(const Token& token) {
  KJ_REQUIRE(valid(token), "invalid credential token");
  return "cwk_" + token.tenantId + '_' + token.keyId + '_' + token.secret;
}

std::optional<Token> decodeToken(std::string_view input) {
  if (!input.starts_with("cwk_")) return std::nullopt;
  input.remove_prefix(4);
  auto separator = input.find('_');
  if (separator == input.npos || !tenant(input.substr(0, separator))) return std::nullopt;
  auto id = input.substr(0, separator);
  input.remove_prefix(separator + 1);
  if (input.size() != 16 + 1 + 64 || input[16] != '_' ||
      !hex(input.substr(0, 16), 16) || !hex(input.substr(17), 64)) return std::nullopt;
  return Token{std::string(id), std::string(input.substr(0, 16)), std::string(input.substr(17))};
}

Token CredentialStore::generate(std::string tenantId) {
  kj::byte bytes[8 + 32];
  KJ_REQUIRE(RAND_bytes(bytes, sizeof(bytes)) == 1, "credential generation failed");
  return {std::move(tenantId), kj::encodeHex(kj::arrayPtr(bytes, 8)).cStr(),
      kj::encodeHex(kj::arrayPtr(bytes + 8, 32)).cStr()};
}

kj::Promise<bool> CredentialStore::revoked(CredentialKey key) {
  co_return (co_await checkedMark(*this, std::move(key))).has_value();
}

kj::Promise<Token> issue(CredentialStore& store, std::string tenantId, std::string scope,
    std::string description, uint64_t nowUnixMs, uint64_t expiresUnixMs) {
  KJ_REQUIRE(tenant(tenantId) && scope == "tenant:" + tenantId &&
      (!expiresUnixMs || nowUnixMs < expiresUnixMs), "invalid credential request");
  KJ_REQUIRE(co_await store.active(tenantId), "inactive tenant");
  auto token = store.generate(tenantId);
  KJ_REQUIRE(valid(token) && token.tenantId == tenantId, "invalid generated credential");
  CredentialKey mark{tenantId, token.keyId, true};
  if (co_await store.revoked(mark)) failConflict("credential id already revoked");
  Credential record{tenantId, token.keyId, std::move(scope), sha256Hex(token.secret),
      std::move(description), nowUnixMs, expiresUnixMs};
  KJ_REQUIRE(valid(record), "invalid credential");
  if (!(co_await store.createOnce(std::move(record)))) failConflict("credential id already in use");
  // Deletion may have drained the prefix while the create was in flight.
  // Never hand out a token for a revoked key or a closing tenant.
  if (co_await store.revoked(mark)) failConflict("credential already revoked");
  KJ_REQUIRE(co_await store.active(tenantId), "inactive tenant");
  co_return token;
}

kj::Promise<std::optional<Credential>> verify(CredentialStore& store, Token token,
    std::string requiredScope, uint64_t nowUnixMs) {
  if (!valid(token) || requiredScope != "tenant:" + token.tenantId) co_return std::nullopt;
  CredentialKey key{token.tenantId, token.keyId, false};
  auto record = co_await store.read(key);
  if (!record || !matches(*record, key) || record->scope != requiredScope ||
      !equalSecret(record->secretHash, sha256Hex(token.secret)) ||
      (record->expiresUnixMs && nowUnixMs >= record->expiresUnixMs)) co_return std::nullopt;
  key.revoked = true;
  if (co_await store.revoked(key)) co_return std::nullopt;
  if (!(co_await store.active(token.tenantId))) co_return std::nullopt;
  co_return record;
}

kj::Promise<std::optional<CredentialIdentity>> authenticateCredential(CredentialStore& store,
    std::string_view presented, std::string_view configuredAdministrator,
    std::string requiredScope, uint64_t nowUnixMs) {
  if (!configuredAdministrator.empty() && equalSecret(configuredAdministrator, presented)) {
    return std::optional(CredentialIdentity{true, {}, {}});
  }
  auto token = decodeToken(presented);
  if (!token) return std::optional<CredentialIdentity>{};
  return verify(store, std::move(*token), std::move(requiredScope), nowUnixMs)
      .then([](std::optional<Credential> record) -> std::optional<CredentialIdentity> {
    if (!record) return std::nullopt;
    return CredentialIdentity{false, std::move(record->tenantId), std::move(record->keyId)};
  });
}

kj::Promise<std::optional<RevocationResult>> revokeWithResult(CredentialStore& store, Revocation mark) {
  KJ_REQUIRE(tenant(mark.tenantId) && hex(mark.keyId, 16), "invalid credential identity");
  CredentialKey key{mark.tenantId, mark.keyId, false};
  auto record = co_await store.read(key);
  if (!record) co_return std::nullopt;
  requireStorage(matches(*record, key), "mismatched credential");
  key.revoked = true;
  if (auto previous = co_await checkedMark(store, key))
    co_return RevocationResult{std::move(*previous), true};
  auto proposed = mark.revokedUnixMs;
  co_await store.revokeOnce(std::move(mark));
  auto confirmed = co_await checkedMark(store, key);
  requireStorage(confirmed.has_value(), "unconfirmed credential revocation");
  bool unchanged = confirmed->revokedUnixMs != proposed;
  co_return RevocationResult{std::move(*confirmed), unchanged};
}

kj::Promise<void> revoke(CredentialStore& store, Revocation mark) {
  auto result = co_await revokeWithResult(store, std::move(mark));
  KJ_REQUIRE(result.has_value(), "credential not found");
}

kj::Promise<CredentialPage> listCredentials(CredentialStore& store, std::string tenantId,
    uint32_t limit, std::string continuation, ListingProgress& progress) {
  KJ_REQUIRE(tenant(tenantId), "invalid tenant");
  auto listed = co_await page(store, state::credentialsPrefix(tenantId), limit, std::move(continuation), progress);
  CredentialPage result{{}, std::move(listed.nextToken)};
  for (auto& entry : listed.objects) {
    auto parsed = state::parseKey(entry.key);
    auto key = parsed ? std::get_if<CredentialKey>(&*parsed) : nullptr;
    if (!key || key->revoked) continue;
    auto record = co_await store.read(*key);
    requireStorage(record && matches(*record, *key), "missing or mismatched listed credential");
    key->revoked = true;
    auto mark = co_await checkedMark(store, *key);
    result.entries.push_back({key->keyId, record->scope, record->description, record->createdUnixMs,
        record->expiresUnixMs, mark ? std::optional(mark->revokedUnixMs) : std::nullopt});
  }
  // A purge can remove the key and its mark between the two reads. It
  // closes the tenant first, so never publish a page across that change.
  if (!(co_await store.active(tenantId))) failConflict("tenant closed during credential listing");
  co_return result;
}

kj::Promise<void> removeCredentials(CredentialStore& store, std::string tenantId, uint32_t limit) {
  KJ_REQUIRE(tenant(tenantId), "invalid tenant");
  auto prefix = state::credentialsPrefix(tenantId);
  ListingProgress progress;
  std::string continuation;
  do {
    auto listed = co_await page(store, prefix, limit, std::move(continuation), progress);
    for (auto& entry : listed.objects) co_await store.removeListed(prefix, entry.key);
    continuation = std::move(listed.nextToken);
  } while (!continuation.empty());
}

}  // namespace coworkerd::control
