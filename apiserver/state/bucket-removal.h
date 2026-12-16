#pragma once

#include "bucket-writer.h"

namespace coworkerd::control {

// The launcher authorizes the caller and pins the namespace id from the
// selected tenant. Names can be reused after §9 step 5. Never resolve a
// name a second time to resume a deletion. Keep the writer alive through
// all requests and the serial maintenance pass.
template <typename Objects>
class BucketRemoval final {
  using Writer = BucketWriter<Objects>;
  using Names = BucketNamespaces<Objects>;
  using Record = state::NamespaceRegistration;
  using Registry = BucketRegistry<Objects>;

public:
  explicit BucketRemoval(Writer& writer): writer(writer) {}
  KJ_DISALLOW_COPY_AND_MOVE(BucketRemoval);

  kj::Promise<void> removeTenant(std::string id, uint64_t started = Writer::nowUnixMs()) {
    return tenant(std::move(id), started, false);
  }

  kj::Promise<void> removeNamespace(std::string tenant, Record::Kind kind, std::string id,
      uint64_t started = Writer::nowUnixMs()) {
    KJ_REQUIRE(state::validTenantId(tenant) && (tenant != DEFAULT_TENANT || !writer.servesApi()),
        "invalid tenant for namespace removal");
    return request([tenant = std::move(tenant), kind, id = std::move(id), started](Names& names)
        -> kj::Promise<void> {
      auto record = co_await names.registration(id);
      if (!record) co_return;
      requireStorage(record->tenantId == tenant && record->kind == kind, "namespace identity mismatch");
      // The conditional mark checks this id against every winning base.
      // Only the revision removing it after purge returns its quota. The
      // local stop hook and the earlier deletion notice cannot do so.
      co_await state::deleteNamespace(names, *record, started);
    });
  }

  // Each maintenance call handles one candidate. A bare tenant reservation
  // has no deletion authority. A permanent mark still owns late credentials
  // and directory entries even after the last manifest has gone.
  kj::Promise<void> resumeTenant(std::string id) {
    return tenant(std::move(id), Writer::nowUnixMs(), true);
  }

  kj::Promise<void> resumeNamespace(std::string id) {
    return request([this, id = std::move(id), now = Writer::nowUnixMs()](Names& names) -> kj::Promise<void> {
      auto record = co_await names.registration(id);
      if (!record) co_return;
      auto& owner = record->tenantId;
      if (owner == DEFAULT_TENANT && writer.servesApi()) co_return;
      if (co_await writer.storage.deleted(owner)) {
        // An empty unmarked orphan still needs the §6.1 age and reference checks.
        co_await state::revisitDeletedNamespace(names, owner, id, now);
        co_return;
      }
      if (!(co_await names.deleted(id))) {
        auto head = co_await names.tenants.read(owner);
        if (!head) co_return;
        auto entry = mapping(*head, *record);
        if (!entry || (head->status != "deleting" && entry->status != "deleting")) co_return;
      }
      co_await state::deleteNamespace(names, *record, now);
    });
  }

  // Explicit §9 step 6. The store rechecks the exact mark and its age,
  // including if the registration disappeared after a lost DELETE reply.
  kj::Promise<void> retireNamespace(state::NamespaceDeletion mark, uint64_t recheckMs,
      uint64_t partnerWaitMs, uint64_t leaseMs) {
    auto keep = state::namespaceKeepMs(recheckMs, partnerWaitMs, leaseMs);
    return request([this, mark = std::move(mark), keep](Names& names) -> kj::Promise<void> {
      if (writer.servesApi()) {
        auto record = co_await names.registration(mark.namespaceId);
        if (record && record->tenantId == DEFAULT_TENANT) {
          // Only the tool can release this mapping. Let the explicit pass
          // continue to the next id while the tool finishes its deletion.
          auto head = co_await names.tenants.read(DEFAULT_TENANT);
          requireStorage(head.has_value(), "system tenant unavailable during retirement");
          if (mapping(*head, *record)) co_return;
        }
      }
      co_await state::sweepNamespace(names, mark, Writer::nowUnixMs(), keep);
    });
  }

  // One outstanding orphan per maintenance driver. The driver owns the
  // sweep's observations. Keep the binding here before the first await so
  // even cancellation during the mark PUT leaves the id available.
  kj::Promise<bool> runOrphan(std::string id, state::OrphanSweep& sweep, state::OrphanChecks& checks,
      uint64_t ageMs, uint64_t windowMs) {
    KJ_REQUIRE(!pending, "resume the interrupted orphan first");
    pending.emplace(std::move(id), writer.take());
    busy = true;
    KJ_DEFER(busy = false);
    co_await writer.storage.checkWriter();
    bool removed = co_await sweep.run(pending->stream->names, checks, ageMs, windowMs);
    writer.requireReady();
    writer.idle.push_back(kj::mv(pending->stream));
    pending.reset();
    co_return removed;
  }

  std::optional<std::string> pendingNamespace() const {
    if (!pending) return std::nullopt;
    return pending->id;
  }

  kj::Promise<void> resumePending() {
    KJ_REQUIRE(!busy, "orphan purge in progress");
    if (!pending) co_return;
    busy = true;
    KJ_DEFER(busy = false);
    co_await writer.storage.checkWriter();
    auto& names = pending->stream->names;
    auto record = co_await names.registration(pending->id);
    if (record && (co_await names.deleted(pending->id))) {
      // Resume the original announcement position, including a lost
      // reply. Never repeat an unconfirmed mark without the orphan checks.
      co_await state::deleteNamespace(names, *record, Writer::nowUnixMs());
    }
    writer.requireReady();
    // Only a confirmed exact miss can establish retirement. Discard this
    // stream even then: a notice may have been dispatched without a reply.
    pending.reset();
  }

private:
  Writer& writer;
  struct Pending {
    std::string id;
    kj::Own<typename Writer::Stream> stream;
  };
  std::optional<Pending> pending;
  bool busy = false;

  static const ManifestNamespace* mapping(const state::Manifest& head, const Record& record) {
    auto matches = [&](const ManifestNamespace& entry, Record::Kind kind) {
      if (entry.id != record.namespaceId) return false;
      requireStorage(record.kind == kind && entry.shards == record.shards, "inconsistent namespace mapping");
      return true;
    };
    for (const auto& [name, entry]: head.databases)
      if (matches(entry, Record::DATABASE)) return &entry;
    for (const auto& [worker, value]: head.workers)
      for (const auto& [name, entry]: value.namespaces)
        if (matches(entry, Record::CLASS)) return &entry;
    return nullptr;
  }

  kj::Promise<void> tenant(std::string id, uint64_t started, bool resume) {
    KJ_REQUIRE(state::validTenantId(id) && id != DEFAULT_TENANT, "cannot remove this tenant");
    return request([this, id = std::move(id), started, resume](Names& names) -> kj::Promise<void> {
      Registry registry(names, writer.markers, writer.expected, writer.local, started);
      if (resume && !(co_await registry.deleted(id))) {
        auto head = co_await names.tenants.read(id);
        if (!head || head->status != "deleting") co_return;
      }
      co_await state::deleteTenant(registry, id, started);
    });
  }

  // Request streams are independent of the serial orphan binding. Never
  // recycle a failed or cancelled publication, or turn a lost PUT into a
  // definite refusal. Let the caller see the original exception details.
  template <typename Action>
  kj::Promise<void> request(Action action) {
    auto stream = writer.take();
    co_await writer.storage.checkWriter();
    co_await action(stream->names);
    writer.requireReady();
    writer.idle.push_back(kj::mv(stream));
  }
};

}  // namespace coworkerd::control
