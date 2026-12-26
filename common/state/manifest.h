#pragma once

#include "keys.h"
#include "object-store.h"
#include "code-package.h"
#include "tenant-manifest.h"

#include <array>
#include <cstdint>
#include <functional>
#include <map>
#include <optional>
#include <span>
#include <set>
#include <string>
#include <string_view>
#include <variant>
#include <vector>

// docs/bucket-format.md §§4–6, 8–11. A revision is the unit of publication.
// Readers may ignore optional fields. Rewriters must understand every active
// feature. Unknown formats and unknown fields in hashed objects fail closed.
namespace coworkerd::state {

struct SealedSecret {
  std::string keyFingerprint;
  ManifestSecret value;
  bool operator==(const SealedSecret&) const = default;
};
struct SecretIdentity {
  std::string tenantId, worker, name;
};
// Tests supply a key ring with multiple fingerprints and swap any one part
// of the identity. Selection and authenticated opening must both succeed.
SealedSecret seal(const SecretsKey&, const SecretIdentity&, std::string_view plaintext, uint64_t nowUnixMs);
std::optional<std::string> open(std::span<const SecretsKey>, const SecretIdentity&, const SealedSecret&);

struct Worker {
  std::optional<ManifestPointer> active;
  std::map<std::string, ManifestVersion> versions;
  std::vector<ManifestRoute> routes;
  std::map<std::string, SealedSecret> secrets;
  std::map<std::string, ManifestNamespace> namespaces;
  bool operator==(const Worker&) const = default;
};
// docs/bucket-format.md §§6.1, 9–10 and docs/durable-data-format.md §10.
// A bookmark identifies a database in the source namespace. Keep both the
// original time or bookmark and the actual file end chosen for that request.
struct RestorePosition {
  std::string objectId;
  uint32_t database;
  uint64_t through, checksum;
  std::string imageSha256;  // Ordered page image, independent of LTX file boundaries.
  bool operator==(const RestorePosition&) const = default;
};
struct RestoreIntent {
  std::string operationId;
  std::string sourceNamespaceId;
  std::variant<int64_t, RestorePosition> requested;  // Unix milliseconds or bookmark
  RestorePosition resolved;
  bool operator==(const RestoreIntent&) const = default;
};
bool validRestoreOperationId(std::string_view id);
// D1 uses database zero of this named object in each namespace (§9).
std::string databaseRootId(std::string_view namespaceId);
struct DatabaseEntry: ManifestNamespace {
  std::optional<RestoreIntent> restore;  // required exactly while restoring
  std::optional<RestoreIntent> restoreReceipt;  // retained while the restored destination is active
  // Exactly with restoreReceipt: the header time of the destination's first
  // file. A time request below it for this database is refused (§4.1).
  std::optional<uint64_t> restoredAtUnixMs;
  bool operator==(const DatabaseEntry&) const = default;
};
struct ManifestQuotas: TenantQuotas {
  uint64_t secretBytes = 2 * 1024 * 1024;  // independent of the secrets count
  bool operator==(const ManifestQuotas&) const = default;
};
using ComputationId = std::array<uint8_t, 16>;
// Persist both fields in every revision (§6.2). The sequence identifies the
// original claim slot after a restart. It never substitutes for the number.
struct HostnamePair {
  std::string number;
  uint64_t sequence = 0;  // encoding requires a positive slot, even while pending
  bool operator==(const HostnamePair&) const = default;
};
struct Manifest {
  std::string tenantId, status;
  std::optional<std::string> note;
  uint64_t revision, createdAtUnixMs, updatedAtUnixMs;
  std::string writer;  // same 16 lowercase hex digits as ChangeKey::writer (§7.1)
  ComputationId computation;  // fresh per computation, stable across retries of its bytes
  ManifestQuotas quotas;
  WorkerLimits defaultLimits;
  std::optional<TenantOutbound> outbound;
  bool privateNetwork;
  std::string deletion;
  std::map<std::string, HostnamePair> hostnames;
  std::map<std::string, Worker> workers;
  // Activation moves the reservation to the receipt. Marking the entry
  // deleting releases the operation id but keeps the name until purge.
  std::map<std::string, DatabaseEntry> databases;
  bool readOnly = false;  // the reader skipped at least one unknown field
  bool operator==(const Manifest&) const = default;
};
// Keep the largest recognized revision across all listing pages for this
// tenant. Gaps below retained history are normal. Ignore current and any
// unrelated names. An empty page alone cannot establish absence (§§5, 6.1).
std::optional<uint64_t> latestManifestRevision(std::string_view tenantId, std::span<const ListedObject> page);

struct ManifestLimits {
  uint64_t encodedBytes = 8 * 1024 * 1024, versions = UINT64_MAX, routes = UINT64_MAX;
};
// Enforce quotas.secrets and quotas.secretBytes independently (§10).
enum class ManifestError { TOO_LARGE, SECRETS, SECRET_BYTES, VERSIONS, ROUTES, IDENTITY, MISSING_CONTENT, UNKNOWN_FIELD };
// The callback attests to a verified closure rooted at each definition.
// Use validateContent below to do the verification with a byte reader.
std::optional<ManifestError> validate(const Manifest&, ManifestLimits,
    const std::function<bool(const CodeKey&)>& existsBelowTenant);
std::variant<std::string, ManifestError> tryEncodeManifest(const Manifest&, ManifestLimits);
std::string encodeManifest(const Manifest&, ManifestLimits);
// For reporting an encoded-size refusal. Does not authorize a write.
uint64_t encodedManifestSize(const Manifest&);
Manifest decodeManifest(std::string_view bytes, std::string_view tenantId, uint64_t revision);
// The default read budget is 8 MiB. Keep it large enough for retained
// history, even when the admission limit for new revisions is lowered.
Manifest decodeManifest(std::string_view bytes, std::string_view tenantId, uint64_t revision, uint64_t readLimit);

// A definition includes tenant id and Worker name in the hashed bytes.
// Single-file code uses a one-module package. Static files share the module
// directory. Fakes can substitute missing, corrupt and foreign-tenant bytes.
struct CodeObject {
  CodeKey key;
  std::string bytes;
};
CodeObject definition(std::string tenantId, std::string worker, const VersionDefinition&);
CodeObject package(std::string tenantId, const PackageContents&);
CodeObject module(std::string tenantId, std::string bytes);
bool verifyContent(const CodeObject&);
VersionDefinition readDefinition(const CodeObject&);
PackageContents readDirectory(const CodeObject&);
bool matchesDefinition(const Manifest&, const CodeObject&);
// Byte quota unit including the binary nonce and authentication tag.
uint64_t sealedBytes(const SealedSecret&);

// The caller walks these direct references from definitions through packages
// to modules and static assets. Reject invalid identities, foreign keys and
// hash mismatches. A leaf still requires verification and returns no children.
// Tests substitute a small graph and corrupt individual objects.
class ContentGraph {
public:
  virtual ~ContentGraph() = default;
  virtual std::vector<CodeKey> references(const Manifest&) const = 0;
  virtual std::vector<CodeKey> references(const CodeObject&) const = 0;
};

class ManifestContentGraph final: public ContentGraph {
public:
  std::vector<CodeKey> references(const Manifest&) const override;
  std::vector<CodeKey> references(const CodeObject&) const override;
};

using ReadContent = std::function<std::optional<CodeObject>(const CodeKey&)>;
// Without the versions in `inherited`: an earlier revision has them under the
// same Worker and label, so their content was validated then.
std::optional<ManifestError> validateContent(const Manifest&, ManifestLimits, const ReadContent&,
    const std::set<std::string>& inherited = {});

}  // namespace coworkerd::state
