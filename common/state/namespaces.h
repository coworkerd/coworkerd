#pragma once

#include "keys.h"
#include "object-store.h"

#include <kj/async.h>
#include <kj/debug.h>

#include <cstdint>
#include <functional>
#include <list>
#include <optional>
#include <string>
#include <string_view>
#include <utility>

// docs/bucket-format.md §§5, 6.1, 8–9 and docs/durable-data-format.md §10.
// Register a fresh random id before a manifest can refer to it, also on
// restore. A class rename changes only the manifest. Never reuse an id.
namespace coworkerd::state {

struct NamespaceRegistration {
  enum Kind { CLASS, DATABASE };
  std::string namespaceId, tenantId;
  Kind kind;
  uint32_t shards;
  uint64_t createdUnixMs;
  bool operator==(const NamespaceRegistration&) const = default;
};
struct NamespaceDeletion {
  std::string namespaceId;
  uint64_t deletedUnixMs;
  bool operator==(const NamespaceDeletion&) const = default;
};
std::string encodeRegistration(const NamespaceRegistration&);
std::optional<NamespaceRegistration> decodeNamespaceRegistration(std::string_view);
std::string encodeDeletion(const NamespaceDeletion&);
std::optional<NamespaceDeletion> decodeNamespaceDeletion(std::string_view);

class NamespaceReader {
public:
  virtual ~NamespaceReader() = default;
  virtual kj::Promise<std::optional<NamespaceRegistration>> registration(std::string namespaceId) = 0;
  virtual kj::Promise<bool> deleted(std::string namespaceId) = 0;
  // The change-list consumer calls this on the same event loop before
  // stopping the namespace. No cancellation history survives the checks.
  void noticeDeletion(std::string_view namespaceId);
  // Check an expected registration inside the same deletion watch,
  // including the first read. No separate preflight read is needed.
  // onDeleted runs synchronously on a positive mark in either check.
  // Cancellation or a registration mismatch alone never invokes it.
  kj::Promise<bool> confirm(std::string id, std::string tenant, std::function<kj::Promise<bool>()> create,
      std::optional<NamespaceRegistration> expected = {}, std::function<void()> onDeleted = {});

private:
  struct Pending { std::string id; bool cancelled; };
  std::list<Pending> pending;
};
// Require a matching tenant registration and no mark both before and after
// each term create. The second check must succeed before OPEN.
// Check again after resolving OPEN. The caller also fences its actual
// local grant synchronously against a notice after this promise resolves.
kj::Promise<bool> namespaceActive(NamespaceReader&, std::string namespaceId, std::string tenantId);

// Each attempt (including a restart, background takeover or partner change)
// supplies just the conditional create. Only true permits proceeding to OPEN.
kj::Promise<bool> createNamespaceTerm(NamespaceReader&, std::string namespaceId, std::string tenantId,
    std::function<kj::Promise<bool>()> create);

class NamespaceStore: public NamespaceReader {
public:
  virtual std::string randomId() = 0;
  virtual kj::Promise<bool> registerOnce(NamespaceRegistration) = 0;
  // Check this exact mapping and retain its name and quota. A deleting
  // tenant already covers it (§9 step 1). Only an active tenant needs
  // an individual mark. Orphans and permanently deleted tenants
  // have separate paths that do not require a mapping.
  virtual kj::Promise<void> markDeleting(NamespaceRegistration) = 0;
  // One conditional request. The sweep must repeat its checks before
  // another attempt, including after an uncertain reply (§6.1).
  virtual kj::Promise<void> markDeletedOnce(NamespaceDeletion) = 0;
  virtual kj::Promise<void> announceDeletion(NamespaceRegistration) = 0;
  // Local reaction to deletion. The control plane does not wait for nodes.
  virtual kj::Promise<void> stopServing(NamespaceRegistration) = 0;
  virtual kj::Promise<void> purgeData(std::string namespaceId) = 0;
  virtual kj::Promise<void> abortUploads(std::string namespaceId) = 0;
  // Conditional on the id, including on conflict. An absent id is success.
  virtual kj::Promise<void> removeFromManifest(NamespaceRegistration) = 0;
  virtual kj::Promise<void> removeRecords(std::string namespaceId) = 0;
  // These operations are needed only by their respective maintenance and
  // publication paths. A missing adapter must never authorize cleanup.
  virtual kj::Promise<bool> oldMark(NamespaceDeletion, uint64_t, uint64_t) {
    failStorage("missing namespace deletion clock evidence");
  }
  virtual kj::Promise<bool> permanentlyDeleted(std::string tenantId) {
    failStorage("missing tenant deletion evidence");
  }
  virtual kj::Promise<bool> hasDataOrUploads(std::string namespaceId) {
    failStorage("missing namespace contents check");
  }
  // §6.1 correction only. Recompute against the latest manifest, removing
  // this id only while still the introduced mapping and not deleting.
  virtual kj::Promise<void> withdrawIntroduction(NamespaceRegistration) {
    failStorage("missing namespace publication repair");
  }
};

// Low-level registration for a single computation against an already read
// base. Discard the id on a change of base, even when the registration is young.
kj::Promise<NamespaceRegistration> createNamespace(NamespaceStore&, std::string tenantId,
    NamespaceRegistration::Kind, uint32_t shards, uint64_t nowUnixMs);
struct NamespaceBase {
  uint64_t revision;  // zero for no manifest
  bool permanentlyDeleted;
};
class NamespaceRevisions {
public:
  virtual ~NamespaceRevisions() = default;
  // Resolve by §5, including the permanent tenant mark after the listing.
  virtual kj::Promise<NamespaceBase> current(std::string tenantId) = 0;
};
// The writer handles §6.1 preparation (including half-age replacement)
// and commitment against this base only. Return the actual committed
// registration, nullopt on a proven conflict, or throw on uncertainty.
// Delay claims, hints and notifications until the second check succeeds.
using PublishNamespace = std::function<kj::Promise<std::optional<NamespaceRegistration>>(
    uint64_t base, NamespaceRegistration)>;
kj::Promise<std::optional<NamespaceRegistration>> introduceNamespace(NamespaceStore&, NamespaceRevisions&,
    std::string tenantId, NamespaceRegistration::Kind, uint32_t shards, uint64_t nowUnixMs,
    PublishNamespace, std::optional<std::string> restoreSource = std::nullopt);

// Mark any manifest entry, mark and announce deletion, then purge data and
// unfinished uploads before returning the name and quota. Use this same
// flow for orphan registrations. Keep records longer than the node recheck,
// partner upload wait and lease allow unseen activity. Purge late arrivals
// again, then remove registration before the mark.
kj::Promise<void> deleteNamespace(NamespaceStore&, NamespaceRegistration, uint64_t nowUnixMs);
// §6.3 after the permanent tenant mark. An unmarked, empty registration
// still requires OrphanSweep. Never edit a permanently deleted manifest.
kj::Promise<bool> revisitDeletedNamespace(NamespaceStore&, std::string tenantId,
    std::string namespaceId, uint64_t nowUnixMs);
uint64_t namespaceKeepMs(uint64_t recheckMs, uint64_t partnerWaitMs, uint64_t leaseMs);
kj::Promise<void> sweepNamespace(NamespaceStore&, NamespaceDeletion, uint64_t nowUnixMs, uint64_t keepMs);

class OrphanChecks: public NamespaceRevisions {
public:
  virtual uint64_t monotonicMs() const = 0;
  virtual uint64_t nowUnixMs() const = 0;
  // Store age of this registration. Fail on missing clock evidence.
  virtual kj::Promise<uint64_t> ageMs(std::string namespaceId) = 0;
  virtual kj::Promise<bool> dataEmpty(std::string namespaceId) = 0;
  virtual kj::Promise<bool> retainedReferences(std::string namespaceId) = 0;
};

// One candidate across maintenance rounds. Dropping it (including on
// restart) loses the observation and requires fresh evidence of advancement.
class OrphanSweep {
public:
  explicit OrphanSweep(std::string namespaceId): id(std::move(namespaceId)) {}
  const std::string& namespaceId() const { return id; }
  kj::Promise<bool> run(NamespaceStore&, OrphanChecks&, uint64_t sweepAgeMs, uint64_t windowMs);

private:
  std::string id;
  std::optional<uint64_t> observed;
};

std::string randomNamespaceId();

// Instantiate with ObjectStore or an in-memory transport with the same
// operations. Manifest commits, change notification and local shutdown are
// supplied by the caller. No transport implementation is needed to test T5.
template <typename Transport>
class NamespaceBucket: public NamespaceStore {
public:
  explicit NamespaceBucket(Transport& bucket): bucket(bucket) {}
  std::string randomId() override { return randomNamespaceId(); }

  kj::Promise<std::optional<NamespaceRegistration>> registration(std::string id) override {
    auto response = co_await read({id, false});
    if (!response) co_return std::nullopt;
    auto record = decodeNamespaceRegistration(response->bytes);
    requireStorage(record && record->namespaceId == id, "bad namespace registration");
    co_return record;
  }

  kj::Promise<bool> deleted(std::string id) override {
    co_return (co_await read({id, true})).has_value();
  }

  kj::Promise<bool> registerOnce(NamespaceRegistration record) override {
    auto name = key(NamespaceKey{record.namespaceId, false});
    bool collision = false;
    try {
      auto result = co_await bucket.createOnce(name, encodeRegistration(record));
      if (result.created) co_return true;
      requireStorage(result.status == 412, "namespace registration unconfirmed");
      collision = true;
    } catch (const kj::Exception& error) {
      if (!isWriteOutcomeUnknown(error)) throw;
    }
    // Check the existing record's key and format even on a collision.
    // A known 412 never authorizes reuse, even if the record has retired.
    auto observed = co_await registration(record.namespaceId);
    if (collision) co_return false;
    // One PUT per draw. Never recreate an id after an unanswered write.
    requireStorage(observed == record, "namespace registration outcome unknown");
    co_return true;
  }

  kj::Promise<void> markDeletedOnce(NamespaceDeletion mark) override {
    auto name = key(NamespaceKey{mark.namespaceId, true});
    auto result = co_await bucket.createOnce(name, encodeDeletion(mark));
    if (result.created) {
      noticeDeletion(mark.namespaceId);
    } else {
      requireStorage(result.status == 412 && (co_await deleted(mark.namespaceId)), "namespace deletion unconfirmed");
    }
  }

  kj::Promise<bool> oldMark(NamespaceDeletion mark, uint64_t, uint64_t keepMs) override {
    auto response = co_await read({mark.namespaceId, true});
    if (!response) co_return false;
    auto modified = response->lastModifiedUnixMs;
    auto now = response->dateUnixMs;
    requireStorage(modified && now && now >= modified, "missing or inconsistent deletion clock");
    // Both HTTP dates give whole seconds. Creation could be 999 ms later.
    co_return decodeNamespaceDeletion(response->bytes) == mark && now - modified >= 1000 &&
        now - modified - 1000 >= keepMs;
  }

  kj::Promise<bool> hasDataOrUploads(std::string id) override {
    // Completion moves an upload into the object listing. Probing in the
    // opposite order could miss both sides of that transition.
    co_return (co_await scanUploads(id, false)) || (co_await scanObjects(id, false));
  }
  kj::Promise<void> abortUploads(std::string id) override { co_await scanUploads(id, true); }
  kj::Promise<void> purgeData(std::string id) override { co_await scanObjects(id, true); }
  kj::Promise<void> removeRecords(std::string id) override {
    co_await bucket.remove(key(NamespaceKey{id, false}));
    co_await bucket.remove(key(NamespaceKey{id, true}));
  }

private:
  Transport& bucket;

  kj::Promise<std::optional<ObjectResponse>> read(NamespaceKey name) {
    auto response = co_await bucket.get(key(name));
    if (response.status == 404 && objectErrorCode(response.bytes) == "NoSuchKey") co_return std::nullopt;
    requireStorage(response.status == 200, "namespace record read failed");
    if (name.deleted) {
      auto mark = decodeNamespaceDeletion(response.bytes);
      requireStorage(mark && mark->namespaceId == name.namespaceId, "invalid namespace deletion mark");
      noticeDeletion(name.namespaceId);
    }
    co_return response;
  }

  kj::Promise<bool> scanUploads(std::string id, bool remove) {
    auto prefix = dataPrefix(id);
    ListingProgress progress;
    std::string afterKey, afterUpload;
    do {
      // A rejected continuation fails this pass. The next scheduled scan
      // starts at the beginning with a fresh guard.
      auto page = co_await bucket.listMultipartPage(prefix, afterKey, afterUpload);
      progress.advance(page.nextKey, page.nextUploadId);
      for (auto& upload: page.uploads) {
        requireStorage(upload.key.starts_with(prefix), "upload outside namespace");
        if (!remove) co_return true;
        // NoSuchUpload can mean completion won. List objects after aborts.
        co_await bucket.abortMultipart(upload.key, upload.uploadId);
      }
      afterKey = std::move(page.nextKey);
      afterUpload = std::move(page.nextUploadId);
    } while (!afterKey.empty());
    co_return false;
  }

  kj::Promise<bool> scanObjects(std::string id, bool remove) {
    auto prefix = dataPrefix(id);
    ListingProgress progress;
    std::string token;
    do {
      auto page = co_await bucket.listPage(prefix, 1000, token);
      progress.advance(page.nextToken);
      for (auto& object: page.objects) {
        requireStorage(object.key.starts_with(prefix), "object outside namespace");
        if (!remove) co_return true;
        co_await bucket.removeListed(prefix, object.key);
      }
      token = std::move(page.nextToken);
    } while (!token.empty());
    co_return false;
  }
};

}  // namespace coworkerd::state
