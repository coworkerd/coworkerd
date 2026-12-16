#pragma once

#include "credentials.h"
#include "object-store.h"
#include "state/fresh-bucket.h"
#include "state/tenant-objects.h"
#include "tenancy.h"

#include <kj/debug.h>

#include <optional>
#include <utility>

namespace coworkerd::control {

class TenantStore;

// Keep one scan per management listing, including empty intermediate pages.
// The scan and its store must outlive each outstanding next() call.
class CredentialScan {
public:
  CredentialScan(CredentialStore& store, std::string tenantId, std::string start = {})
      : store(store), tenantId(std::move(tenantId)), nextToken(std::move(start)) {
    if (!nextToken->empty()) progress.advance(*nextToken);
  }
  KJ_DISALLOW_COPY_AND_MOVE(CredentialScan);

  kj::Promise<CredentialPage> next(uint32_t limit) & {
    KJ_REQUIRE(nextToken.has_value(), "credential scan busy or finished");
    // Only a validated, nonfinal page permits another request. Failure
    // or cancellation discards the scan, even if the cursor already moved.
    auto input = std::exchange(nextToken, std::nullopt);
    auto page = co_await listCredentials(store, tenantId, limit, std::move(*input), progress);
    if (!page.continuation.empty()) nextToken = page.continuation;
    co_return page;
  }

private:
  CredentialStore& store;
  const std::string tenantId;
  std::optional<std::string> nextToken;
  ListingProgress progress;
};

// One request or maintenance worker per adapter. All stores must
// target the same fixed bucket verified at startup. Reader supplies
// TenantStore::read, including registration and the final deletion check.
template <typename Objects, typename Reader = TenantStore>
class BucketTenants: public state::TenantRegistry {
public:
  BucketTenants(Objects& objects, state::MarkerStore& markers, state::NamespaceReader& namespaces,
      Reader& reader, const state::Bucket& expected, state::MemberFeatures local)
      : objects(objects), markers(markers), namespaces(namespaces),
        local(std::move(local)), keys(*this, reader) {
    KJ_REQUIRE(expected.format == state::integration::FORMAT && state::sameCluster(expected, this->local),
        "unbound tenant writer");
  }

  KJ_DISALLOW_COPY_AND_MOVE(BucketTenants);

  CredentialStore& credentials() { return keys; }

  kj::Promise<bool> registerOnce(state::TenantRegistration record) final {
    co_await checkWriter();
    auto result = co_await objects.createOnce(state::key(state::TenantIdKey{record.tenantId, false}),
        state::encodeRegistration(record));
    co_return result.created;
  }

  kj::Promise<void> markDeletedOnce(state::TenantDeletion mark) final {
    KJ_REQUIRE(mark.tenantId != "default", "cannot delete the system tenant");
    co_await checkWriter();
    // The first timestamp wins. deleteTenant verifies the stored id before
    // purging, including after a collision. Do not retry a lost response.
    co_await objects.createOnce(state::key(state::TenantIdKey{mark.tenantId, true}), state::encodeDeletion(mark));
  }

  kj::Promise<std::optional<state::TenantRegistration>> registration(std::string id) final {
    return state::readTenantRecord(objects, {std::move(id), false}, state::decodeTenantRegistration);
  }

  kj::Promise<std::optional<state::TenantDeletion>> deletion(std::string id) final {
    return state::readTenantRecord(objects, {std::move(id), true}, state::decodeTenantDeletion);
  }

  kj::Promise<unsigned> successors(std::string id, uint64_t after) final {
    ListingProgress progress;
    auto prefix = state::manifestsPrefix(id);
    std::optional<uint64_t> first;
    std::string token;
    do {
      auto page = co_await list(progress, prefix, 1000, std::move(token));
      for (const auto& entry: page.objects) {
        auto parsed = state::parseKey(entry.key);
        auto manifest = parsed ? std::get_if<state::ManifestKey>(&*parsed) : nullptr;
        if (!manifest || !manifest->revision || *manifest->revision <= after) continue;
        if (first && first != manifest->revision) co_return 2;
        first = manifest->revision;
      }
      token = std::move(page.nextToken);
    } while (!token.empty());
    co_return first ? 1 : 0;
  }

  // Schedule separately. Each pass starts at the beginning, including
  // after cancellation or a failed page. Neither depends on a live manifest.
  kj::Promise<void> sweepDeletedTenants(uint32_t limit = 1000) {
    return sweep(deletions, state::revisitDeletedTenants, limit);
  }
  kj::Promise<void> sweepTenantNamespaces(uint32_t limit = 1000) {
    return sweep(registrations, state::revisitTenantNamespaces, limit);
  }

  // §6.1 also covers empty, unmarked orphans. The §6.3 cleanup above
  // handles the directory and nonempty namespaces separately. Never
  // require a surviving manifest or prune a permanently deleted tenant.
  template <typename Jobs>
  kj::Promise<void> sweepDeletedOrphans(Jobs& jobs, uint32_t limit) {
    KJ_REQUIRE(limit && limit <= 1000, "invalid maintenance page size");
    co_await sweep(deletions, [&jobs](state::TenantRegistry& store, std::string token, uint32_t size)
        -> kj::Promise<std::string> {
      auto page = co_await store.listDeleted(std::move(token), size);
      for (const auto& id: page.tenantIds) {
        ListingProgress progress(ListingProgress::Scope::INCREMENTAL);
        std::string after;
        do {
          requireStorage(id != DEFAULT_TENANT && (co_await store.deleted(id)), "unconfirmed tenant deletion");
          after = co_await jobs.sweep(id, std::move(after), size);
          progress.advance(after);
        } while (!after.empty());
      }
      co_return std::move(page.continuation);
    }, limit);
  }

  // Run even if neither tenant pass found anything. An upload can arrive
  // after the namespace registration and its last object have gone.
  kj::Promise<void> sweepUnregisteredData(uint64_t minimumAgeMs) {
    co_await checkWriter();
    // Let both inventories settle even if one fails. A failure still
    // rejects the pass and neither cursor survives it.
    co_await kj::joinPromises(kj::arr(sweepObjects(minimumAgeMs), sweepUploads(minimumAgeMs)));
  }

private:
  Objects& objects;
  state::MarkerStore& markers;
  state::NamespaceReader& namespaces;
  const state::MemberFeatures local;
  std::optional<ListingProgress> deletions, registrations;

  class Credentials final: public BucketCredentials<Objects> {
  public:
    Credentials(BucketTenants& owner, Reader& reader)
        : BucketCredentials<Objects>(owner.objects), owner(owner), reader(reader) {}

    kj::Promise<bool> active(std::string id) override {
      auto current = co_await reader.read(id);
      requireStorage(!current || current->tenantId == id, "wrong tenant in credential lookup");
      co_return current && current->status == "active";
    }

    kj::Promise<bool> createOnce(Credential record) override {
      co_await owner.checkWriter();
      co_return co_await BucketCredentials<Objects>::createOnce(std::move(record));
    }

    kj::Promise<void> revokeOnce(Revocation mark) override {
      co_await owner.checkWriter();
      co_await BucketCredentials<Objects>::revokeOnce(std::move(mark));
    }

    kj::Promise<void> removeListed(std::string prefix, std::string name) override {
      co_await owner.checkWriter();
      co_await BucketCredentials<Objects>::removeListed(std::move(prefix), std::move(name));
    }

  private:
    BucketTenants& owner;
    Reader& reader;
  } keys;

  // The tenant registry has closed admission or verified a permanent
  // mark. Each call starts an independent credential inventory.
  kj::Promise<void> removeCredentials(std::string id) final {
    co_await checkWriter();
    co_await control::removeCredentials(keys, std::move(id), 1000);
  }

  // Marker compatibility alone cannot establish exclusive ownership on
  // stores without reliable conditional creation. Use the manifest writer's
  // live authority, including after a suspended registration lookup.
  virtual bool writerHeld() const = 0;

  virtual kj::Promise<void> checkWriter() {
    auto error = co_await state::integration::check(markers, state::Access::REWRITE, local);
    KJ_REQUIRE(!error && writerHeld(), "tenant writer cannot use this bucket");
  }

  kj::Promise<ObjectListingPage> list(ListingProgress& progress, std::string prefix, uint32_t limit, std::string token) {
    auto page = co_await objects.listPage(prefix, limit, std::move(token));
    progress.advance(page.nextToken);
    requireStorage(page.objects.size() <= limit && page.commonPrefixes.empty(), "invalid tenant listing page");
    for (const auto& entry: page.objects)
      requireStorage(entry.key.starts_with(prefix), "object outside the requested tenant prefix");
    co_return page;
  }

  template <typename Visit>
  kj::Promise<void> sweep(std::optional<ListingProgress>& progress, Visit visit, uint32_t limit) {
    KJ_REQUIRE(!progress, "tenant scan already in progress");
    progress.emplace();
    KJ_DEFER(progress.reset());
    co_await checkWriter();
    std::string token;
    do {
      token = co_await visit(*this, std::move(token), limit);
    } while (!token.empty());
  }

  kj::Promise<state::DeletedTenantPage> listDeleted(std::string token, uint32_t limit) final {
    KJ_REQUIRE(deletions.has_value(), "missing tenant scan");
    auto page = co_await list(*deletions, state::tenantIdsPrefix(), limit, std::move(token));
    state::DeletedTenantPage result;
    for (const auto& entry: page.objects) {
      auto parsed = state::parseKey(entry.key);
      auto name = parsed ? std::get_if<state::TenantIdKey>(&*parsed) : nullptr;
      if (name && name->deleted) result.tenantIds.push_back(name->tenantId);
    }
    co_await checkWriter();
    result.continuation = std::move(page.nextToken);
    co_return result;
  }

  kj::Promise<state::TenantNamespacePage> listNamespaces(std::string token, uint32_t limit) final {
    KJ_REQUIRE(registrations.has_value(), "missing namespace scan");
    auto page = co_await list(*registrations, state::namespacesPrefix(), limit, std::move(token));
    state::TenantNamespacePage result;
    for (const auto& entry: page.objects) {
      auto parsed = state::parseKey(entry.key);
      auto name = parsed ? std::get_if<state::NamespaceKey>(&*parsed) : nullptr;
      if (!name || name->deleted) continue;
      auto record = co_await namespaces.registration(name->namespaceId);
      if (!record) continue;  // Retired between LIST and GET.
      requireStorage(record->namespaceId == name->namespaceId, "namespace registration key mismatch");
      result.registrations.push_back(std::move(*record));
    }
    co_await checkWriter();
    result.continuation = std::move(page.nextToken);
    co_return result;
  }

  static constexpr std::string_view DATA_ROOT = "do/";

  static std::optional<std::string> oldNamespace(std::string_view name,
      uint64_t pageDate, uint64_t created, uint64_t minimumAge) {
    if (!created || pageDate <= created || pageDate - created <= minimumAge) return std::nullopt;
    auto slash = name.find('/', DATA_ROOT.size());
    if (slash == name.npos) return std::nullopt;
    return state::parseDataPrefix(name.substr(0, slash + 1));
  }

  kj::Promise<void> sweepObjects(uint64_t minimumAge) {
    ListingProgress progress;
    std::string token;
    do {
      auto page = co_await list(progress, std::string(DATA_ROOT), 1000, std::move(token));
      co_await checkWriter();
      for (const auto& object: page.objects) {
        auto id = oldNamespace(object.key, page.dateUnixMs, object.lastModifiedUnixMs, minimumAge);
        if (!id || co_await namespaces.registration(*id)) continue;
        KJ_REQUIRE(writerHeld(), "lost writer before object removal");
        co_await objects.removeListed(state::dataPrefix(*id), object.key);
      }
      token = std::move(page.nextToken);
    } while (!token.empty());
  }

  kj::Promise<void> sweepUploads(uint64_t minimumAge) {
    ListingProgress progress;
    std::string key, uploadId;
    do {
      auto page = co_await objects.listMultipartPage(std::string(DATA_ROOT), std::move(key), std::move(uploadId));
      progress.advance(page.nextKey, page.nextUploadId);
      co_await checkWriter();
      for (const auto& upload: page.uploads) {
        auto id = oldNamespace(upload.key, page.dateUnixMs, upload.initiatedUnixMs, minimumAge);
        if (!id || co_await namespaces.registration(*id)) continue;
        KJ_REQUIRE(writerHeld(), "lost writer before multipart abort");
        // NoSuchUpload can mean a concurrent completion. Leave that
        // object's age and registration check to the object inventory.
        co_await objects.abortMultipart(upload.key, upload.uploadId);
      }
      key = std::move(page.nextKey);
      uploadId = std::move(page.nextUploadId);
    } while (!key.empty());
  }

  // Only the purge of a permanently marked tenant may remove its content.
  // This is independent of the report of unreferenced hashes in live tenants.
  kj::Promise<void> removeDirectory(std::string id) final {
    KJ_REQUIRE(id != "default", "cannot purge the system tenant");
    auto prefix = state::tenantPrefix(id);
    ListingProgress progress;
    std::string token;
    do {
      auto page = co_await list(progress, prefix, 1000, std::move(token));
      if (page.objects.empty()) co_await checkWriter();
      for (const auto& entry: page.objects) {
        // removeListed is restricted to do/<namespace>/. Tenant names
        // use the state key alphabet, including names unknown to this build.
        requireStorage(ObjectStore::stateKey(entry.key, false), "invalid tenant object key");
        co_await checkWriter();
        auto reply = co_await objects.remove(entry.key);
        if (reply.status == 404 && objectErrorCode(reply.bytes) == "NoSuchKey") continue;
        requireStorage((reply.status == 204 || reply.status == 200) && reply.bytes.empty(),
            "tenant directory removal failed");
      }
      token = std::move(page.nextToken);
    } while (!token.empty());
  }
};

}  // namespace coworkerd::control
