#pragma once

#include "keys.h"

#include <kj/async.h>
#include <kj/debug.h>

#include <cstdint>
#include <functional>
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
};
// Require a matching tenant registration and no mark both before and after
// each term create. The second check must succeed before OPEN.
// A fake can insert a deletion between the checks and prevent activation.
kj::Promise<bool> namespaceActive(NamespaceReader&, std::string namespaceId, std::string tenantId);

// Each attempt (including a restart, background takeover or partner change)
// supplies just the conditional create. Only true permits proceeding to OPEN.
kj::Promise<bool> createNamespaceTerm(NamespaceReader&, std::string namespaceId, std::string tenantId,
    std::function<kj::Promise<bool>()> create);

class NamespaceStore: public NamespaceReader {
public:
  virtual std::string randomId() = 0;
  virtual kj::Promise<bool> registerOnce(NamespaceRegistration) = 0;
  // Commit deleting for this exact id, retaining its name and quota.
  // Refuse an absent mapping. Only the orphan sweep may mark an unbound id.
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
  // Simple stores timestamp at creation. Transports with delayed requests
  // use the store's modification time (NamespaceBucket below).
  virtual kj::Promise<bool> oldMark(NamespaceDeletion mark, uint64_t nowUnixMs, uint64_t keepMs) {
    co_return nowUnixMs > mark.deletedUnixMs && nowUnixMs - mark.deletedUnixMs > keepMs &&
        (co_await deleted(mark.namespaceId));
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
// The callback commits only against the supplied base, returning false on
// conflict. An uncertain publication stays with the writer for §6.1 recovery.
using PublishNamespace = std::function<kj::Promise<bool>(uint64_t base, NamespaceRegistration)>;
kj::Promise<std::optional<NamespaceRegistration>> introduceNamespace(NamespaceStore&, NamespaceRevisions&,
    std::string tenantId, NamespaceRegistration::Kind, uint32_t shards, uint64_t nowUnixMs,
    PublishNamespace, std::optional<std::string> restoreSource = std::nullopt);

// Mark any manifest entry, mark and announce deletion, then purge data and
// unfinished uploads before returning the name and quota. Use this same
// flow for orphan registrations. Keep records longer than the node recheck,
// partner upload wait and lease allow unseen activity. Purge late arrivals
// again, then remove registration before the mark.
kj::Promise<void> deleteNamespace(NamespaceStore&, NamespaceRegistration, uint64_t nowUnixMs);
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
    auto response = co_await bucket.get(key(NamespaceKey{id, false}));
    if (response.status == 404) co_return std::nullopt;
    KJ_REQUIRE(response.status == 200, "namespace registration read failed");
    auto record = decodeNamespaceRegistration(response.bytes);
    KJ_REQUIRE(record.has_value() && record->namespaceId == id, "bad namespace registration");
    co_return record;
  }

  kj::Promise<bool> deleted(std::string id) override {
    return bucket.exists(key(NamespaceKey{id, true}));
  }

  kj::Promise<bool> registerOnce(NamespaceRegistration record) override {
    auto name = key(NamespaceKey{record.namespaceId, false});
    auto result = co_await bucket.createOnce(name, encodeRegistration(record));
    KJ_REQUIRE(result.created || result.status == 412, "namespace registration unconfirmed");
    co_return result.created;
  }

  kj::Promise<void> markDeletedOnce(NamespaceDeletion mark) override {
    auto name = key(NamespaceKey{mark.namespaceId, true});
    auto result = co_await bucket.createOnce(name, encodeDeletion(mark));
    KJ_REQUIRE(result.created || result.status == 412, "namespace deletion unconfirmed");
  }

  kj::Promise<bool> oldMark(NamespaceDeletion mark, uint64_t, uint64_t keepMs) override {
    auto response = co_await bucket.get(key(NamespaceKey{mark.namespaceId, true}));
    if (response.status == 404) co_return false;
    KJ_REQUIRE(response.status == 200 && response.lastModifiedUnixMs, "missing deletion time");
    auto modified = response.lastModifiedUnixMs;
    co_return decodeNamespaceDeletion(response.bytes) == mark && response.dateUnixMs > modified &&
        response.dateUnixMs - modified > keepMs;
  }

  kj::Promise<void> abortUploads(std::string id) override {
    auto prefix = dataPrefix(id);
    std::string afterKey, afterUpload;
    do {
      auto page = co_await bucket.listMultipartPage(prefix, afterKey, afterUpload);
      for (auto& upload: page.uploads) {
        KJ_REQUIRE(upload.key.starts_with(prefix), "upload outside namespace");
        // NoSuchUpload can mean completion won. List objects after aborts.
        co_await bucket.abortMultipart(upload.key, upload.uploadId);
      }
      KJ_REQUIRE(page.nextKey.empty() == page.nextUploadId.empty(), "incomplete upload cursor");
      afterKey = std::move(page.nextKey);
      afterUpload = std::move(page.nextUploadId);
    } while (!afterKey.empty());
  }

  kj::Promise<void> purgeData(std::string id) override {
    auto prefix = dataPrefix(id);
    std::string token;
    do {
      auto page = co_await bucket.listPage(prefix, 1000, token);
      for (auto& object: page.objects) {
        KJ_REQUIRE(object.key.starts_with(prefix), "object outside namespace");
        co_await bucket.removeListed(prefix, object.key);
      }
      token = std::move(page.nextToken);
    } while (!token.empty());
  }

  kj::Promise<void> removeRecords(std::string id) override {
    co_await bucket.remove(key(NamespaceKey{id, false}));
    co_await bucket.remove(key(NamespaceKey{id, true}));
  }

private:
  Transport& bucket;
};

}  // namespace coworkerd::state
