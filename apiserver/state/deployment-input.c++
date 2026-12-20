#include "deployment-input.h"

#include <kj/debug.h>

#include <set>

namespace coworkerd::control {
namespace {

constexpr kj::Exception::DetailTypeId VERSION_CONFLICT = 0x636f776b2d766572ull;

// These are names in the unpacker's in-memory file map only. Never use a
// supplied path as the name of an object to upload. A tool batch can include
// additional versions, so walk only the files reached from this definition.
const std::string& localFile(const DeploymentCode& files, const char* prefix, const std::string& hash) {
  auto it = files.objects.find(prefix + hash);
  KJ_REQUIRE(it != files.objects.end(), "missing file in deployment");
  return it->second;
}

TenantRefusal quota(const char* name, uint64_t attempted, uint64_t limit) {
  return {422, "QUOTA_EXCEEDED",
      std::string(name) + ": attempted " + std::to_string(attempted) + ", limit " + std::to_string(limit)};
}

}  // namespace

bool isVersionConflict(const kj::Exception& error) {
  return error.getDetail(VERSION_CONFLICT) != kj::none;
}

DeploymentVersion DeploymentVersion::prepare(const std::string& tenant, const std::string& worker,
    const std::string& label, const VersionDefinition& source, const DeploymentCode& files) {
  KJ_REQUIRE(state::validTenantId(tenant) && deploymentSafeName(worker) && deploymentSafeName(label),
      "invalid deployment target");
  KJ_REQUIRE(source.workerId == workerFullId(tenant, worker) && source.versionId == label,
      "deployment is for a different Worker or version");
  // The unpacked definition has the input format's digest. Check it before
  // substituting the stored directory digest. Tenant ids here follow §4,
  // including ids that were reserved names in the old deployment index.
  validateStoredWorkerSettings(source);
  KJ_REQUIRE(source.definitionHash == deploymentSha256(definitionEncoding(source)),
      "deployment definition hash mismatch");

  DeploymentVersion result;
  PackageContents directory;
  if (source.format == "v1") {
    const auto& bytes = localFile(files, "bundles/", source.contentHash);
    // Apply readPackage's uncompressed code limit before copying the bundle.
    KJ_REQUIRE(bytes.size() <= 10 * 1024 * 1024, "single-file code exceeds 10 MiB");
    auto script = state::module(tenant, bytes);
    KJ_REQUIRE(script.key.hash == source.contentHash, "single-file code hash mismatch");
    directory.modules.push_back({source.mainModule, "esm", script.key.hash, bytes.size()});
    result.content.push_back(std::move(script));
  } else {
    const auto& bytes = localFile(files, "packages/", source.contentHash);
    KJ_REQUIRE(deploymentSha256(bytes) == source.contentHash, "input package hash mismatch");
    directory = readPackage(bytes);
    KJ_REQUIRE(packageJson(directory) == bytes, "expected the unpacker's canonical directory");
    KJ_REQUIRE(source.assets == !directory.assets.empty(), "inconsistent asset configuration");
    std::set<std::string> seen;
    auto append = [&](const auto& entry) -> const std::string& {
      const auto& data = localFile(files, "modules/", entry.sha256);
      // Two paths can share a digest. Check the length on every edge.
      KJ_REQUIRE(data.size() == entry.bytes, "deployment file length mismatch");
      if (seen.insert(entry.sha256).second) {
        auto object = state::module(tenant, data);
        KJ_REQUIRE(object.key.hash == entry.sha256, "deployment file hash mismatch");
        result.content.push_back(std::move(object));
      }
      return data;
    };
    bool main = !source.hasCode();
    for (const auto& mod: directory.modules) {
      const auto& data = append(mod);
      if (mod.type == "json") canonicalJson(data);
      if (mod.name == source.mainModule) main = mod.type == "esm" || mod.type == "cjs";
    }
    KJ_REQUIRE(main, "missing JavaScript main module");
    for (const auto& asset: directory.assets) append(asset);
    result.assetFiles = directory.assets.size();
    result.assetBytes = directory.assetBytes;
  }

  auto package = state::package(tenant, directory);
  auto version = source;
  version.definitionHash.clear();
  version.contentHash = package.key.hash;
  auto root = state::definition(tenant, worker, version);
  result.stored = state::readDefinition(root);
  validateStoredWorkerSettings(result.stored);
  result.content.push_back(std::move(package));
  result.content.push_back(std::move(root));
  return result;
}

std::variant<Revision, TenantRefusal> DeploymentVersion::propose(
    const state::Manifest& base, std::optional<uint64_t> archiveBytes) const {
  Revision edit{base};
  if (auto error = appendTo(edit, archiveBytes)) return *error;
  return edit;
}

std::optional<TenantRefusal> DeploymentVersion::appendTo(
    Revision& edit, std::optional<uint64_t> archiveBytes) const {
  auto& base = edit.manifest;
  KJ_REQUIRE(tenantOf(stored.workerId) == base.tenantId, "deployment for a different tenant");
  KJ_REQUIRE(!base.readOnly, "cannot rewrite a tenant with unknown fields");
  if (!base.revision || base.status != "active") failConflict("deployment requires an active tenant");
  if (base.revision >= state::MAX_COUNTER) failConflict("tenant manifest revision exhausted");

  const auto& q = base.quotas;
  if (archiveBytes && *archiveBytes > q.packageBytes) return quota("packageBytes", *archiveBytes, q.packageBytes);
  if (assetFiles > q.assetFiles) return quota("assetFiles", assetFiles, q.assetFiles);
  if (assetBytes > q.assetBytes) return quota("assetBytes", assetBytes, q.assetBytes);

  auto worker = workerNameOf(stored.workerId);
  const auto workerCount = base.workers.size() + (base.workers.contains(worker) ? 0 : 1);
  if (workerCount > q.workers) return quota("workers", workerCount, q.workers);
  auto& versions = base.workers[worker].versions;
  auto [at, added] = versions.try_emplace(stored.versionId, ManifestVersion{stored.definitionHash, base.revision + 1});
  if (!added && at->second.definitionHash != stored.definitionHash) {
    try {
      failConflict("deployment label conflict: publish the changed definition under a new versionId");
    } catch (kj::Exception& error) {
      error.setDetail(VERSION_CONFLICT, kj::heapArray<kj::byte>(0));
      throw;
    }
  }
  if (versions.size() > q.versionsPerWorker)
    return quota("versionsPerWorker", versions.size(), q.versionsPerWorker);

  // On a duplicate upload preserve the first upload position. The same
  // bytes can still be needed to stage a trial or repair missing content.
  edit.content.insert(edit.content.end(), content.begin(), content.end());
  return {};
}

}  // namespace coworkerd::control
