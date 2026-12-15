#pragma once

#include "bucket-namespaces.h"
#include "bucket-tenants.h"
#include "deployment-write.h"

namespace coworkerd::control {

// One request (including its in-process retries) or one serial maintenance
// pass. A fresh writer takes its own streams. Keep both streams and the
// namespace adapter alive across interruptions.
template <typename Objects>
class BucketRegistry final: public BucketTenants<Objects> {
  using Base = BucketTenants<Objects>;
  using Record = state::NamespaceRegistration;
public:
  BucketRegistry(BucketNamespaces<Objects>& namespaces, state::MarkerStore& markers,
      const state::Bucket& expected, state::MemberFeatures local, uint64_t nowUnixMs, state::Manifest initial = {})
      : Base(namespaces.io.objects, markers, namespaces, namespaces.tenants, expected, local),
        namespaces(namespaces), storage(namespaces.io.storage), now(nowUnixMs), initial(std::move(initial)) {
    KJ_REQUIRE(&storage.objects == &namespaces.io.objects && &storage.markers == &markers &&
        local == storage.local && local.role == namespaces.io.role, "inconsistent tenant writer");
    KJ_REQUIRE(this->initial.workers.empty() && this->initial.databases.empty() &&
        this->initial.hostnames.empty(), "tenant registration requires an empty manifest");
  }

  DeploymentWrite beginDeployment(std::string id, ConditionalEdit edit) {
    namespaces.requireResolved();
    KJ_REQUIRE(state::validTenantId(id) && (id != "default" || storage.local.role == state::MemberFeatures::TOOL),
        "invalid tenant for deployment");
    return DeploymentWrite(namespaces.tenants, namespaces.changes, std::move(id), std::move(edit));
  }

  // Scan the marks themselves. A previous sweep may have retired the
  // registration but lost its response, leaving only the mark.
  kj::Promise<void> sweepNamespaceMarks(uint64_t recheckMs, uint64_t partnerWaitMs, uint64_t leaseMs) {
    auto keep = state::namespaceKeepMs(recheckMs, partnerWaitMs, leaseMs);
    auto prefix = state::namespacesPrefix();
    auto& objects = namespaces.io.objects;
    ListingProgress progress;
    std::string token;
    do {
      auto page = co_await objects.listPage(prefix, 1000, std::move(token));
      progress.advance(page.nextToken);
      requireStorage(page.commonPrefixes.empty() && page.objects.size() <= 1000, "invalid namespace page");
      for (const auto& entry: page.objects) {
        requireStorage(entry.key.starts_with(prefix), "foreign namespace key");
        auto parsed = state::parseKey(entry.key);
        auto name = parsed ? std::get_if<state::NamespaceKey>(&*parsed) : nullptr;
        if (!name || !name->deleted) continue;
        auto response = co_await objects.get(entry.key);
        if (response.status == 404 && objectErrorCode(response.bytes) == "NoSuchKey") continue;
        requireStorage(response.status == 200, "cannot read namespace mark");
        auto mark = state::decodeNamespaceDeletion(response.bytes);
        requireStorage(mark && mark->namespaceId == name->namespaceId, "namespace mark mismatch");
        namespaces.noticeDeletion(name->namespaceId);
        co_await state::sweepNamespace(namespaces, *mark, now, keep);
      }
      token = std::move(page.nextToken);
    } while (!token.empty());
  }

private:
  BucketNamespaces<Objects>& namespaces;
  BucketTenantStorage<Objects>& storage;
  const uint64_t now;
  state::Manifest initial;
  std::string proposed;
  std::optional<state::ChangeKey> announcement;
  std::optional<Publication> closing;
  std::optional<std::string> closed;

  bool writerHeld() const override { return storage.canWrite(); }

  kj::Promise<bool> initialManifest(std::string id, state::InitialState mode) override {
    KJ_REQUIRE(id != "default", "system tenant requires the internal writer");
    if (mode == state::InitialState::DELETING) initial = {};
    initial.tenantId = id;
    initial.status = mode == state::InitialState::DELETING ? "deleting" : "active";
    initial.revision = 1;
    initial.createdAtUnixMs = initial.updatedAtUnixMs = now;
    initial.writer = namespaces.next.writer;
    initial.computation = storage.randomComputation();
    initial.deletion = "null";
    proposed = storage.encode(initial, namespaces.limits);
    announcement.reset();
    auto result = co_await storage.createRevision({id, 1}, proposed);
    if (!result.created && !result.definitelyRejected) {
      auto error = storageFailure(kj::Exception::Type::FAILED, kj::str("first revision unconfirmed"));
      markWriteOutcomeUnknown(error);
      kj::throwFatalException(kj::mv(error));
    }
    co_return result.created;
  }

  kj::Promise<std::optional<bool>> readInitialManifest(std::string id) override {
    KJ_REQUIRE(initial.tenantId == id && !proposed.empty(), "missing first revision attempt");
    auto read = co_await storage.read({id, 1});
    if (!read) co_return std::nullopt;
    co_return read->bytes == proposed;
  }

  kj::Promise<void> publish(state::ManifestKey key) override {
    KJ_REQUIRE(initial.tenantId == key.tenantId && key.revision == 1 && !proposed.empty(),
        "unexpected initial publication");
    co_await storage.publishCurrent(key);
    co_await storage.checkWriter();
    if (!announcement) announcement = namespaces.position();
    state::Change change;
    change.revisions.emplace(key.tenantId, 1);
    co_await state::appendChange(namespaces.changes, *announcement, std::move(change));
  }

  kj::Promise<void> markDeleting(std::string id) override {
    namespaces.requireResolved();
    KJ_REQUIRE(id != "default", "cannot delete the system tenant");
    if (closed) {
      KJ_REQUIRE(*closed == id, "different tenant deletion");
      co_return;
    }
    auto result = co_await namespaces.tenants.commit(id, [](const state::Manifest& base) -> std::optional<Revision> {
      KJ_REQUIRE(base.revision, "missing tenant during deletion");
      if (base.status == "deleting") return std::nullopt;
      Revision edit{base};
      state::markTenantDeleting(edit.manifest);
      return edit;
    }, closing);
    co_await namespaces.confirm(std::move(result));
    closed = std::move(id);
  }

  kj::Promise<void> remove(const std::string& tenant, const ManifestNamespace& entry, Record::Kind kind) {
    auto record = co_await namespaces.registration(entry.id);
    requireStorage(record && record->tenantId == tenant && record->kind == kind && record->shards == entry.shards,
        "tenant namespace registration missing or inconsistent");
    co_await state::deleteNamespace(namespaces, *record, now);
  }

  kj::Promise<void> deleteNamespaces(std::string id) override {
    namespaces.requireResolved();
    // A release may have become visible before its hint or change. Finish
    // the original publication even if the mapping has already disappeared.
    if (namespaces.pending) {
      auto record = namespaces.pending->record;
      KJ_REQUIRE(record.tenantId == id, "foreign namespace purge");
      co_await state::deleteNamespace(namespaces, record, now);
    }
    auto head = co_await namespaces.tenants.read(id);
    requireStorage(head && head->status == "deleting", "tenant still admitting work");
    for (const auto& [name, db]: head->databases) co_await remove(id, db, Record::DATABASE);
    for (const auto& [worker, value]: head->workers)
      for (const auto& [cls, entry]: value.namespaces) co_await remove(id, entry, Record::CLASS);

    auto latest = co_await namespaces.tenants.read(id);
    requireStorage(latest && latest->status == "deleting" && latest->databases.empty(),
        "tenant database purge incomplete");
    for (const auto& [worker, value]: latest->workers)
      requireStorage(value.namespaces.empty(), "tenant class purge incomplete");
  }

  kj::Promise<void> revisitNamespace(Record record) override {
    co_await state::revisitDeletedNamespace(namespaces, record.tenantId, record.namespaceId, now);
  }
};

}  // namespace coworkerd::control
