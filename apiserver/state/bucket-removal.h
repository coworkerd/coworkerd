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
  using Target = typename Writer::RemovalTarget;
  using Receipt = std::shared_ptr<const PublishedTenant>;

public:
  explicit BucketRemoval(Writer& writer): writer(writer) {}
  KJ_DISALLOW_COPY_AND_MOVE(BucketRemoval);

  kj::Promise<void> removeTenant(std::string id, uint64_t started = Writer::nowUnixMs()) {
    return join({std::move(id), {}, {}}, started).ignoreResult();
  }

  kj::Promise<void> removeNamespace(std::string tenant, Record::Kind kind, std::string id,
      uint64_t started = Writer::nowUnixMs()) {
    return releaseNamespace(std::move(tenant), kind, std::move(id), started).ignoreResult();
  }

  // A retired registration or a permanent tenant deletion can finish
  // cleanup without a release revision. Neither supplies an API receipt.
  kj::Promise<Receipt> releaseNamespace(std::string tenant, Record::Kind kind,
      std::string id, uint64_t started) {
    KJ_REQUIRE(state::validTenantId(tenant) && (tenant != DEFAULT_TENANT || !writer.servesApi()),
        "invalid tenant for namespace removal");
    Target target{std::move(tenant), kind, std::move(id)};
    co_return co_await join(std::move(target), started);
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
        auto entry = Names::mapping(*head, *record);
        if (!entry || (head->status != "deleting" && entry->status != "deleting")) co_return;
      }
      co_await names.removeExact(*record, now);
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
        if (record && (co_await names.toolPending(*record))) co_return;
      }
      co_await names.retire(mark, Writer::nowUnixMs(), keep);
    });
  }

  // One outstanding orphan per maintenance driver. The driver owns the
  // sweep's observations. Keep the binding here before the first write so
  // even cancellation during the mark PUT leaves the id available.
  kj::Promise<bool> runOrphan(std::string id, state::OrphanSweep& sweep, state::OrphanChecks& checks,
      uint64_t ageMs, uint64_t windowMs) {
    KJ_REQUIRE(!busy && !pending, "resume the interrupted orphan first");
    // The release can verify other registrations in the same manifest.
    // Bind only the sweep's own id, before the first writer check.
    KJ_REQUIRE(sweep.namespaceId() == id, "wrong orphan candidate");
    busy = true;
    KJ_DEFER(busy = false);
    pending.emplace(std::move(id), co_await writer.take(Writer::Use::REMOVAL));
    co_await writer.storage.checkWriter();
    bool removed = co_await sweepCandidate(sweep, checks, ageMs, windowMs);
    writer.requireReady();
    writer.recycle(kj::mv(pending->stream));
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
    // A late revision is terminal for that publisher. Re-read the
    // registration, mark and current tenant through a fresh operation.
    if (pending->stream.get() && pending->stream->names.uncertain) pending->stream = nullptr;
    if (!pending->stream.get()) pending->stream = co_await writer.take(Writer::Use::REMOVAL);
    auto& names = pending->stream->names;
    auto record = co_await names.registration(pending->id);
    if (record && (co_await names.deleted(pending->id)) && !(co_await names.toolPending(*record))) {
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

  // Hold the operation independently of the first request. Cancelling
  // the last branch drops the fork and abandons any uncertain stream.
  kj::Promise<Receipt> join(Target target, uint64_t started) {
    writer.requireReady();
    auto& active = writer.removals;
    auto [it, first] = active.try_emplace(std::move(target));
    auto& work = it->second;
    ++work.waiters;
    KJ_DEFER(if (!--work.waiters) active.erase(it));
    if (first) {
      work.result = kj::evalLater([&owner = writer, key = it->first, started]() mutable {
        return perform(owner, std::move(key), started);
      }).fork();
    }
    co_return co_await work.result.addBranch();
  }

  static kj::Promise<Receipt> perform(Writer& owner, Target target, uint64_t started) {
    BucketRemoval operation(owner);
    if (!target.kind) {
      co_await operation.tenant(std::move(target.tenant), started, false);
      co_return nullptr;
    }
    std::optional<PublishedTenant> receipt;
    co_await operation.request([&](Names& names) -> kj::Promise<void> {
      auto record = co_await names.registration(target.id);
      if (!record) co_return;
      requireStorage(record->tenantId == target.tenant && record->kind == *target.kind, "namespace identity mismatch");
      // The conditional mark checks this id against every winning base.
      // Only the revision removing it after purge returns its quota. The
      // local stop hook and the earlier deletion notice cannot do so.
      co_await names.removeExact(*record, started, &receipt);
    });
    if (!receipt) co_return nullptr;
    co_return std::make_shared<const PublishedTenant>(std::move(*receipt));
  }

  struct Pending {
    std::string id;
    kj::Own<typename Writer::Stream> stream;
  };
  std::optional<Pending> pending;
  bool busy = false;

  // Retain the start of this pass through the last asynchronous writer
  // check. A second pass gets a new sample and repeats all evidence.
  struct Window final: state::OrphanChecks {
    state::OrphanChecks& source;
    uint64_t start = 0;
    explicit Window(state::OrphanChecks& source): source(source) {}
    uint64_t monotonicMs() const override { return source.monotonicMs(); }
    uint64_t nowUnixMs() const override { return source.nowUnixMs(); }
    kj::Promise<state::NamespaceBase> current(std::string id) override {
      return source.current(std::move(id));
    }
    kj::Promise<uint64_t> ageMs(std::string id) override {
      start = source.monotonicMs();
      return source.ageMs(std::move(id));
    }
    kj::Promise<bool> dataEmpty(std::string id) override { return source.dataEmpty(std::move(id)); }
    kj::Promise<bool> retainedReferences(std::string id) override {
      return source.retainedReferences(std::move(id));
    }
  };

  kj::Promise<bool> sweepCandidate(state::OrphanSweep& sweep, state::OrphanChecks& checks,
      uint64_t ageMs, uint64_t windowMs) {
    auto& names = pending->stream->names;
    bool deferred = false;
    names.deferSystem = &deferred;
    Window window(checks);
    bool expired = false;
    KJ_DEFER({
      names.deferSystem = nullptr;
      names.io.beforeCreate = {};
    });
    names.io.beforeCreate = [&] {
      auto end = checks.monotonicMs();
      expired = end < window.start || end - window.start > windowMs;
      if (expired) failConflict("orphan observation expired before dispatch");
    };
    for (unsigned pass = 0; pass < 2; ++pass) {
      expired = false;
      try {
        co_return co_await sweep.run(names, window, ageMs, windowMs);
      } catch (const kj::Exception&) {
        if (deferred) co_return false;
        if (!expired) throw;
      }
    }
    co_return false;
  }

  kj::Promise<void> tenant(std::string id, uint64_t started, bool resume) {
    KJ_REQUIRE(writer.servesApi() && state::validTenantId(id) && id != DEFAULT_TENANT, "cannot remove this tenant");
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
    auto stream = co_await writer.take(Writer::Use::REMOVAL);
    co_await writer.storage.checkWriter();
    co_await action(stream->names);
    writer.requireReady();
    writer.recycle(kj::mv(stream));
  }
};

}  // namespace coworkerd::control
