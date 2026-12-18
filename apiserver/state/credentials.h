#pragma once

#include "object-store.h"
#include "state/keys.h"

#include <kj/async.h>

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

// docs/bucket-format.md §§4, 8, 10. Control plane only. The token names the
// tenant and random key id. The record holds only the secret's hash.
// The administrator credential stays in configuration.
namespace coworkerd::control {

struct Credential {
  std::string tenantId, keyId, scope, secretHash, description;
  uint64_t createdUnixMs, expiresUnixMs;
};
// cwk_<tenant id>_<key id>_<secret> with 64 lowercase hex digits for the secret (§10).
struct Token {
  std::string tenantId, keyId, secret;
};
struct Revocation {
  std::string tenantId, keyId;
  uint64_t revokedUnixMs;
};
std::string encodeCredential(const Credential&);
std::optional<Credential> decodeCredential(std::string_view);
std::string encodeRevocation(const Revocation&);
std::optional<Revocation> decodeRevocation(std::string_view);
std::string encodeToken(const Token&);
std::optional<Token> decodeToken(std::string_view);

// All reads distinguish confirmed absence from uncertainty (a failed
// promise). Neither the bearer nor its secret is an argument to storage.
class CredentialStore {
public:
  virtual ~CredentialStore() = default;
  // Require a registration, latest active manifest and no permanent mark (§5).
  virtual kj::Promise<bool> active(std::string tenantId) = 0;
  virtual Token generate(std::string tenantId);
  // Conditional create only. Only the creator may return true.
  virtual kj::Promise<bool> createOnce(Credential) = 0;
  virtual kj::Promise<std::optional<Credential>> read(state::CredentialKey) = 0;
  virtual kj::Promise<std::optional<Revocation>> readRevocation(state::CredentialKey) = 0;
  virtual kj::Promise<bool> revoked(state::CredentialKey);
  // A repeat leaves the first mark intact. A conflict alone cannot prove it exists.
  virtual kj::Promise<void> revokeOnce(Revocation) = 0;
  virtual kj::Promise<ObjectListingPage> listPage(std::string prefix, uint32_t limit,
      std::string continuation) = 0;
  // Only after validating the full page under this tenant's exact prefix.
  virtual kj::Promise<void> removeListed(std::string prefix, std::string name) = 0;
};

// Supply active() from the live tenant reader. Objects is ObjectStore in the
// control plane. Tests exercise the same names and bytes with an in-memory store.
template <typename Objects>
class BucketCredentials: public CredentialStore {
public:
  explicit BucketCredentials(Objects& objects): objects(objects) {}

  kj::Promise<bool> createOnce(Credential record) override {
    auto name = state::key(state::CredentialKey{record.tenantId, record.keyId, false});
    auto result = co_await objects.create(std::move(name), encodeCredential(record));
    co_return result.created;
  }
  // For both reads only 404 NoSuchKey proves absence (§10). Any other 404,
  // such as NoSuchBucket or one without an error code, is a store failure.
  kj::Promise<std::optional<Credential>> read(state::CredentialKey key) override {
    auto response = co_await objects.get(state::key(key));
    if (response.status == 404 && objectErrorCode(response.bytes) == "NoSuchKey") co_return std::nullopt;
    requireStorage(response.status == 200, "credential read failed");
    auto record = decodeCredential(response.bytes);
    requireStorage(record.has_value(), "invalid credential record");
    co_return record;
  }
  kj::Promise<std::optional<Revocation>> readRevocation(state::CredentialKey key) override {
    auto response = co_await objects.get(state::key(key));
    if (response.status == 404 && objectErrorCode(response.bytes) == "NoSuchKey") co_return std::nullopt;
    requireStorage(response.status == 200, "credential status read failed");
    auto mark = decodeRevocation(response.bytes);
    requireStorage(mark.has_value(), "invalid credential revocation");
    co_return mark;
  }
  kj::Promise<void> revokeOnce(Revocation mark) override {
    auto name = state::key(state::CredentialKey{mark.tenantId, mark.keyId, true});
    co_await objects.create(std::move(name), encodeRevocation(mark));
  }
  kj::Promise<ObjectListingPage> listPage(std::string prefix, uint32_t limit, std::string continuation) override {
    return objects.listPage(std::move(prefix), limit, std::move(continuation));
  }
  kj::Promise<void> removeListed(std::string prefix, std::string name) override {
    // ObjectStore::removeListed handles opaque suffixes under do/ only.
    // Credential names are ordinary state keys. Send the exact listed name.
    requireStorage(prefix.ends_with('/') && name.starts_with(prefix), "foreign credential deletion");
    auto response = co_await objects.remove(std::move(name));
    requireStorage(response.status == 200 || response.status == 204 ||
        (response.status == 404 && objectErrorCode(response.bytes) == "NoSuchKey"),
        "credential deletion failed");
  }

private:
  Objects& objects;
};

kj::Promise<Token> issue(CredentialStore&, std::string tenantId, std::string scope,
    std::string description, uint64_t nowUnixMs, uint64_t expiresUnixMs);
kj::Promise<std::optional<Credential>> verify(CredentialStore&, Token, std::string requiredScope,
    uint64_t nowUnixMs);
// The API needs the first stored time even if this request lost the
// conditional create. Only confirmed absence of the key returns nullopt.
struct RevocationResult {
  Revocation mark;
  bool unchanged;
};
kj::Promise<std::optional<RevocationResult>> revokeWithResult(CredentialStore&, Revocation);
kj::Promise<void> revoke(CredentialStore&, Revocation);

struct CredentialIdentity {
  bool administrator;
  std::string tenantId, keyId;
};
// The caller has already extracted a single Bearer value from the headers.
kj::Promise<std::optional<CredentialIdentity>> authenticateCredential(CredentialStore&,
    std::string_view presented, std::string_view configuredAdministrator,
    std::string requiredScope, uint64_t nowUnixMs);

struct CredentialInfo {
  std::string keyId, scope, description;
  uint64_t createdUnixMs, expiresUnixMs;
  std::optional<uint64_t> revokedUnixMs;
};
struct CredentialPage {
  std::vector<CredentialInfo> entries;
  std::string continuation;  // Only an empty continuation means end of listing.
};
// Retain one progress guard for the whole scan. Seed it once with the
// initial cursor when resuming. Discard the scan on any failure.
kj::Promise<CredentialPage> listCredentials(CredentialStore&, std::string tenantId,
    uint32_t limit, std::string continuation, ListingProgress& progress);
// TenantRegistry::removeCredentials calls this only after closing admission
// for deletion. Repeat for permanently deleted tenants to catch late writes.
kj::Promise<void> removeCredentials(CredentialStore&, std::string tenantId, uint32_t limit);

}  // namespace coworkerd::control
