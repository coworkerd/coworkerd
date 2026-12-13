#pragma once

#include "state/keys.h"

#include <kj/async.h>

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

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

// The fake records exact keys read and simulates collisions, expiry, wrong
// scope and revocation. Never rewrite a credential to revoke it.
class CredentialStore {
public:
  virtual ~CredentialStore() = default;
  virtual Token generate(std::string tenantId) = 0;
  virtual kj::Promise<bool> createOnce(Credential) = 0;
  virtual kj::Promise<std::optional<Credential>> read(state::CredentialKey) = 0;
  virtual kj::Promise<bool> revoked(state::CredentialKey) = 0;
  virtual kj::Promise<void> revokeOnce(Revocation) = 0;
};
kj::Promise<Token> issue(CredentialStore&, std::string tenantId, std::string scope,
    std::string description, uint64_t nowUnixMs, uint64_t expiresUnixMs);
kj::Promise<std::optional<Credential>> verify(CredentialStore&, Token, uint64_t nowUnixMs);
kj::Promise<void> revoke(CredentialStore&, Revocation);

}  // namespace coworkerd::control
