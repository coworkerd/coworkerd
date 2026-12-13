#pragma once

#include "keys.h"

#include <kj/async.h>

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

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
};
struct NamespaceDeletion {
  std::string namespaceId;
  uint64_t deletedUnixMs;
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

class NamespaceStore: public NamespaceReader {
public:
  virtual std::string randomId() = 0;
  virtual kj::Promise<bool> registerOnce(NamespaceRegistration) = 0;
  virtual kj::Promise<void> markDeleting(NamespaceRegistration) = 0;
  // One conditional request. The sweep must repeat its checks before
  // another attempt, including after an uncertain reply (§6.1).
  virtual kj::Promise<void> markDeletedOnce(NamespaceDeletion) = 0;
  virtual kj::Promise<void> announceDeletion(NamespaceRegistration) = 0;
  // Local reaction to deletion. The control plane does not wait for nodes.
  virtual kj::Promise<void> stopServing(NamespaceRegistration) = 0;
  virtual kj::Promise<void> purgeData(std::string namespaceId) = 0;
  virtual kj::Promise<void> abortUploads(std::string namespaceId) = 0;
  virtual kj::Promise<void> removeFromManifest(NamespaceRegistration) = 0;
  virtual kj::Promise<void> removeRecords(std::string namespaceId) = 0;
};

kj::Promise<NamespaceRegistration> createNamespace(NamespaceStore&, std::string tenantId,
    NamespaceRegistration::Kind, uint32_t shards, uint64_t nowUnixMs);
// Mark any manifest entry, mark and announce deletion, then purge data and
// unfinished uploads before returning the name and quota. Use this same
// flow for orphan registrations. Keep records longer than the node recheck,
// partner upload wait and lease allow unseen activity. Purge late arrivals
// again, then remove registration before the mark.
kj::Promise<void> deleteNamespace(NamespaceStore&, NamespaceRegistration, uint64_t nowUnixMs);
kj::Promise<void> sweepNamespace(NamespaceStore&, NamespaceDeletion, uint64_t nowUnixMs, uint64_t keepMs);

}  // namespace coworkerd::state
