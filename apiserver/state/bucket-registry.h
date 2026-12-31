#pragma once

#include "bucket-namespaces.h"
#include "bucket-tenants.h"
#include "deployment-write.h"
#include "tenant-identity.h"

namespace coworkerd::control {

struct TenantRegistrationRequest {
  TenantCreation identity;
  state::ManifestQuotas quotas;
  WorkerLimits defaultLimits;
  std::optional<TenantOutbound> outbound;
  bool privateNetwork = false;
  std::vector<std::string> hostnames;
};

// Only the conditional creator gets a receipt. A caller must never wait
// on another writer's position or present its manifest as a successful POST.
using RegistrationResult = std::variant<PublishedTenant, state::CreatedTenant>;

// One request (including its in-process retries) or one serial maintenance
// pass. A fresh writer takes its own streams. Keep both streams and the
// namespace adapter alive across interruptions.
template <typename Objects>
class BucketRegistry final: public BucketTenants<Objects> {
  using Base = BucketTenants<Objects>;
  using Record = state::NamespaceRegistration;
public:
  BucketRegistry(BucketNamespaces<Objects>& namespaces, state::MarkerStore& markers,
      const state::Bucket& expected, state::MemberFeatures local, uint64_t nowUnixMs)
      : Base(namespaces.io.objects, markers, namespaces, namespaces.tenants, expected, local),
        namespaces(namespaces), storage(namespaces.io.storage), now(nowUnixMs) {
    KJ_REQUIRE(&storage.objects == &namespaces.io.objects && &storage.markers == &markers &&
        local == storage.local && local.role == namespaces.io.role, "inconsistent tenant writer");
  }

  kj::Promise<RegistrationResult> create(TenantRegistrationRequest request) {
    namespaces.requireResolved();
    KJ_REQUIRE(!started, "registration already started");
    started = true;
    fields = std::move(request);
    auto result = co_await fields.identity.start(*this, now);
    if (result.result != state::Creation::CREATED) co_return std::move(result);
    KJ_REQUIRE(receipt.has_value() && receipt->change.has_value() &&
        receipt->manifest.tenantId == result.tenantId && receipt->manifest.revision == 1, "missing first revision receipt");
    co_return std::move(*receipt);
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
        co_await namespaces.retire(*mark, now, keep);
      }
      token = std::move(page.nextToken);
    } while (!token.empty());
  }

private:
  BucketNamespaces<Objects>& namespaces;
  BucketTenantStorage<Objects>& storage;
  const uint64_t now;
  bool started = false;
  TenantRegistrationRequest fields;
  std::optional<PublishedTenant> receipt;
  state::Manifest initial{};
  std::string proposed;
  std::optional<state::ChangeKey> announcement;
  std::optional<Publication> closing;
  std::optional<std::string> closed;

  bool writerHeld() const override { return storage.canWrite(); }

  kj::Promise<void> checkWriter() override { return storage.checkWriter(); }

  kj::Promise<state::Creation> createActive(std::string id) override {
    if (co_await this->deleted(id)) co_return state::Creation::DELETED;
    bool exists = false;
    auto operation = beginDeployment(id, [&](const state::Manifest& base) {
      // Returning an unchanged edit would still repair the winning
      // tenant's pending hostnames. Stop before that work can start.
      if (base.revision) {
        exists = true;
        failConflict("tenant already exists");
      }
      Revision edit{base};
      auto& m = edit.manifest;
      m.status = "active";
      m.revision = 1;
      m.createdAtUnixMs = m.updatedAtUnixMs = now;
      m.deletion = "null";
      fields.identity.initialize(m);
      m.quotas = fields.quotas;
      m.defaultLimits = fields.defaultLimits;
      m.outbound = fields.outbound;
      m.privateNetwork = fields.privateNetwork;
      for (const auto& host: fields.hostnames) {
        auto number = state::freshClaimNumber();
        m.hostnames.emplace(host, state::HostnamePair{number, 0});
        edit.claims.push_back({host, id, std::move(number), 0});
      }
      return edit;
    });
    try {
      receipt.emplace(co_await operation.publish());
    } catch (const kj::Exception&) {
      if (exists) co_return state::Creation::ALREADY_EXISTS;
      throw;
    }
    co_return state::Creation::CREATED;
  }

  // Only closing an interrupted reservation uses the empty first slot.
  // Active registrations above can require the full claim protocol.
  kj::Promise<bool> initialManifest(std::string id, state::InitialState mode) override {
    KJ_REQUIRE(id != "default" && mode == state::InitialState::DELETING, "expected closing reservation");
    initial.tenantId = id;
    initial.status = "deleting";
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
    co_await announce(key);
  }

  kj::Promise<void> announce(state::ManifestKey key) {
    co_await storage.checkWriter();
    if (!announcement) announcement = namespaces.position();
    state::Change change;
    change.revisions.emplace(key.tenantId, key.revision);
    co_await namespaces.changes.publish(*announcement, std::move(change));
  }

  kj::Promise<void> markDeleting(std::string id) override {
    namespaces.requireResolved();
    KJ_REQUIRE(id != "default", "cannot delete the system tenant");
    if (closed) {
      KJ_REQUIRE(*closed == id, "different tenant deletion");
      co_return;
    }
    auto head = co_await namespaces.confirm(namespaces.tenants.commit(id, [](const state::Manifest& base) -> std::optional<Revision> {
      KJ_REQUIRE(base.revision, "missing tenant during deletion");
      if (base.status == "deleting") return std::nullopt;
      Revision edit{base};
      state::markTenantDeleting(edit.manifest);
      return edit;
    }, closing), closing);
    // Another request may have committed the deleting revision and died
    // before announcing it. Make that revision visible to cached readers
    // before the permanent mark removes our last chance to resume it.
    if (!closing) co_await announce({id, head.revision});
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
    // A release may have become visible before its change. Finish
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
