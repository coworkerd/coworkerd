#pragma once

#include "durable-root-format.h"

#include "deployment.h"
#include "object-store.h"
#include "tenancy.h"

#include <array>
#include <filesystem>
#include <optional>
#include <string>

// Worker fields and secrets shared by the tenant codec and the serving process.
// The on-disk tenant record is state::Manifest in state/manifest.h.
namespace coworkerd {

// Only for detecting and refusing buckets with the old marker.
inline constexpr const char* CLUSTER_FORMAT_KEY = "cluster/format/1";

struct ManifestPointer {
  std::string versionId, definitionHash;
  WorkerLimits limits;  // the Worker's own; empty: the tenant's defaults, then the node's
  bool operator==(const ManifestPointer&) const = default;
};
struct ManifestVersion {
  std::string definitionHash;
  uint64_t uploadedRevision = 0;  // the manifest revision that added the version (its upload order)
  bool operator==(const ManifestVersion&) const = default;
};
struct ManifestRoute {
  std::string host, pathPrefix;
  auto operator<=>(const ManifestRoute&) const = default;
};
// A secret's value sealed with the cluster's secrets key (AES-256-GCM, SecretsKey): a 96-bit nonce and the ciphertext
// with its 128-bit tag, both base64; the additional data is <tenant>/<worker>/<name>.
struct ManifestSecret {
  std::string nonce, ciphertext;
  uint64_t setAtUnixMs = 0;
  bool operator==(const ManifestSecret&) const = default;
};
// A Durable Object namespace of a Worker, by its class's name: the id the control plane made when a version first
// declared the class (32 random bytes, hexadecimal; a rename moves it to the new name), the manifest revision that made
// it, its status ("active", or "deleting" once a version deleted the class: no Binding to it, no new request), and the
// shards it was made with (fixed for its life). There is one kind of object, so no tier is recorded.
struct ManifestNamespace {
  std::string id;
  uint64_t createdRevision = 0;
  std::string status = "active";
  uint32_t shards = 1024;
  bool operator==(const ManifestNamespace&) const = default;
};
std::string manifestNamespaceJson(const ManifestNamespace& entry);
// A new namespace's id: 32 random bytes, hexadecimal.
std::string newNamespaceId();

// ---- Secrets at rest ----
// The cluster's secrets key: a JSON file {"key":"<64 hexadecimal digits>"} (32 bytes) that the control plane and every
// node hold (secrets.keyFile, COWORKERD_SECRETS_KEY_FILE). Errors name the file and the rule, never its content.
class SecretsKey {
public:
  static SecretsKey load(const std::filesystem::path& file);
  // A new key file's content (32 random bytes).
  static std::string generateJson();
  ManifestSecret seal(const std::string& aad, const std::string& plaintext, uint64_t setAtUnixMs) const;
  // The plaintext, or none when the record does not open with this key (another key, damaged, or not one).
  std::optional<std::string> open(const std::string& aad, const ManifestSecret& sealed) const;
  // Only the control plane calls this. Derive a domain-specific subkey and
  // return its MAC; neither the master key nor the subkey leaves this object.
  std::string restoreNamespaceId(const std::string& tuple) const;
  // The first 12 hexadecimal digits of SHA-256("coworkerd-secrets-key" || key): which key, never the key.
  const std::string& fingerprint() const { return print; }
private:
  std::array<unsigned char, 32> key{};
  std::string print;
};
std::string secretAad(const std::string& tenant, const std::string& worker, const std::string& name);
// The length of a sealed value (the ciphertext without its tag); none when the record is not one.
std::optional<size_t> sealedLength(const ManifestSecret& sealed);

}  // namespace coworkerd
