#pragma once

#include "bucket-tenant-storage.h"
#include "deployment-write.h"
#include "state/bucket-marker.h"

#include <kj/debug.h>

#include <utility>

namespace coworkerd::control {

// Take the role from the admitted member, never a client parameter.
// Use the same bucket and writer fence as the manifest store. Check at
// dispatch, including after LIST and between the two retirement DELETEs.
template <typename Objects>
struct NamespaceObjects {
  Objects& objects;
  BucketTenantStorage<Objects>& storage;
  const state::MemberFeatures::Role role;

  // Set only on the serial orphan stream, never on the shared reader.
  std::function<void()> beforeCreate{};

  auto get(std::string name) { return objects.get(std::move(name)); }

  kj::Promise<CreateResult> createOnce(std::string name, std::string bytes) {
    co_await storage.checkWriter();
    auto parsed = state::parseKey(name);
    auto ns = parsed ? std::get_if<state::NamespaceKey>(&*parsed) : nullptr;
    if (ns && ns->deleted) {
      co_await storage.prepareChange(name);
      co_await storage.checkWriter();
    }
    if (beforeCreate) beforeCreate();
    co_return co_await objects.createOnce(std::move(name), std::move(bytes));
  }

  auto listPage(std::string prefix, uint32_t limit, std::string token) {
    return objects.listPage(std::move(prefix), limit, std::move(token));
  }
  auto listMultipartPage(std::string prefix, std::string key, std::string upload) {
    return objects.listMultipartPage(std::move(prefix), std::move(key), std::move(upload));
  }
  kj::Promise<void> abortMultipart(std::string name, std::string upload) {
    co_await storage.checkWriter();
    co_await objects.abortMultipart(std::move(name), std::move(upload));
  }
  kj::Promise<void> removeListed(std::string prefix, std::string name) {
    co_await storage.checkWriter();
    co_await objects.removeListed(std::move(prefix), std::move(name));
  }

  kj::Promise<void> remove(std::string name) {
    auto parsed = state::parseKey(name);
    auto record = parsed ? std::get_if<state::NamespaceKey>(&*parsed) : nullptr;
    KJ_REQUIRE(record != nullptr, "expected a namespace record");
    if (record->deleted) {
      // §9 step 6. Even a successful DELETE of the registration is
      // insufficient. Only a confirmed miss authorizes dropping the mark.
      auto result = co_await get(state::key(state::NamespaceKey{record->namespaceId, false}));
      requireStorage(result.status == 404 && objectErrorCode(result.bytes) == "NoSuchKey",
          "namespace registration retirement unconfirmed");
    }
    co_await storage.checkWriter();
    auto result = co_await objects.remove(std::move(name));
    requireStorage(((result.status == 204 || result.status == 200) && result.bytes.empty()) ||
        (result.status == 404 && objectErrorCode(result.bytes) == "NoSuchKey"), "namespace retirement failed");
  }
};

// Hold one instance across retries of a serial deletion or maintenance
// operation. Independent workers need distinct writer streams. The tenant
// writer also uses this store for registration and §6.1 verification.
template <typename Objects>
class BucketNamespaces final: public state::NamespaceBucket<NamespaceObjects<Objects>> {
  using Base = state::NamespaceBucket<NamespaceObjects<Objects>>;
  using Record = state::NamespaceRegistration;
public:
  // Acknowledge local shutdown only. No remote node acknowledgements.
  using Stop = std::function<kj::Promise<void>(Record)>;

  BucketNamespaces(NamespaceObjects<Objects>& io, state::ClaimStore& claims, state::ChangeStore& changes,
      state::ChangeKey revisions, state::ChangeKey notices, state::ManifestLimits limits,
      const state::ContentGraph& graph, Stop stop)
      : Base(this->io), tenants(io.storage, *this, claims, changes, revisions, limits, graph),
        io(io), limits(limits), changes(changes), next(std::move(notices)), stop(std::move(stop)) {
    KJ_REQUIRE(revisions.writer != next.writer && bool(this->stop),
        "missing independent namespace writer or stop hook");
    KJ_REQUIRE(io.role == state::MemberFeatures::TOOL || io.role == state::MemberFeatures::CONTROL_PLANE,
        "expected a control writer");
    state::key(next);
  }
  KJ_DISALLOW_COPY_AND_MOVE(BucketNamespaces);

  TenantStore tenants;

private:
  template <typename> friend class BucketRegistry;
  template <typename> friend class BucketRemoval;
  template <typename, typename> friend class BucketMaintenance;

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

  bool* deferSystem = nullptr;

public:
  kj::Promise<std::optional<Record>> registration(std::string id) override {
    return preflight(Base::registration(std::move(id)));
  }

  kj::Promise<bool> deleted(std::string id) override {
    return preflight(Base::deleted(std::move(id)));
  }

private:
  // Retrying deleteNamespace starts at the registration and deletion
  // checks, before the tenant writer gets a chance to resolve its PUT.
  template <typename T>
  kj::Promise<T> preflight(kj::Promise<T> read) {
    try {
      co_return co_await read;
    } catch (kj::Exception& error) {
      if (pending) {
        const auto& attempt = (pending->release || pending->marked) ? pending->release : pending->mark;
        if (attempt) {
          const auto& m = attempt->revision.manifest;
          state::markTenantRevisionUnknown(error, {m.tenantId, m.revision});
        }
      }
      throw;
    }
  }

  kj::Promise<bool> toolPending(const Record& record) {
    if (record.tenantId != "default" || io.role == state::MemberFeatures::TOOL) co_return false;
    auto head = co_await tenants.read(record.tenantId);
    requireStorage(head.has_value(), "system tenant unavailable during maintenance");
    co_return mapping(*head, record) != nullptr;
  }

  // A late result is terminal for this operation even when rereading
  // fails. The caller can start a new decision against the current state.
  kj::Promise<state::Manifest> confirm(kj::Promise<CommitResult> write, const std::optional<Publication>& attempt) {
    bool unresolved = attempt.has_value();
    CommitResult result;
    try {
      result = co_await write;
    } catch (kj::Exception& error) {
      // A failed hint after a confirmed PUT is uncertain to the caller
      // too. A failure before dispatch has no attempted key to report.
      if (attempt && (unresolved || attempt->confirmed || isWriteOutcomeUnknown(error))) {
        const auto& m = attempt->revision.manifest;
        state::markTenantRevisionUnknown(error, {m.tenantId, m.revision});
      }
      throw;
    }
    if (auto late = std::get_if<LateRevision>(&result)) {
      uncertain = true;
      try {
        co_await tenants.read(late->key.tenantId);
        failConflict("late deletion revision");
      } catch (kj::Exception& error) {
        state::markTenantRevisionUnknown(error, late->key);
        throw;
      }
    }
    co_return std::get<state::Manifest>(std::move(result));
  }

  void requireResolved() const {
    KJ_REQUIRE(!uncertain, "deletion outcome unknown");
  }

  // Each publisher owns its dispatch guard. The client and fence are shared.
  NamespaceObjects<Objects> io;
  const state::ManifestLimits limits;
  state::ChangeStore& changes;
  state::ChangeKey next;
  Stop stop;
  bool uncertain = false;

  enum class Step { MARK, ANNOUNCED, STOPPED, ABORTED, PURGED };
  struct Purge {
    Record record;
    std::optional<Publication> mark, release;
    std::optional<state::ChangeKey> notice;
    // A completed publication can expire before the next purge step.
    // Retain the receipt, independent of the local stop and purge proof.
    bool marked = false, announced = false;
    Step step = Step::MARK;
  };
  std::optional<Purge> pending;

  state::ChangeKey position() {
    return state::takeChangePosition(next);
  }

  Purge& bind(const Record& record) {
    requireResolved();
    if (!pending) pending.emplace(Purge{record});
    KJ_REQUIRE(pending->record == record, "different namespace purge in progress");
    return *pending;
  }

  static std::optional<Revision> deleting(const state::Manifest& base, const Record& record) {
    KJ_REQUIRE(base.tenantId == record.tenantId, "foreign deletion");
    Revision edit{base};
    auto match = [&](ManifestNamespace& entry) {
      if (entry.id != record.namespaceId) return false;
      KJ_REQUIRE(entry.shards == record.shards, "wrong namespace shard count");
      return true;
    };
    if (record.kind == Record::DATABASE) {
      for (auto& [name, db]: edit.manifest.databases) {
        if (!match(db)) continue;
        // The tenant mark already closes every mapping. Still verify
        // identity before allowing §9 to stop and purge this namespace.
        if (base.status == "deleting" || db.status == "deleting") return std::nullopt;
        db.status = "deleting";
        db.restore.reset();
        db.restoreReceipt.reset();
        db.restoredAtUnixMs.reset();
        return edit;
      }
    } else {
      for (auto& [name, worker]: edit.manifest.workers) {
        for (auto& [cls, entry]: worker.namespaces) {
          if (!match(entry)) continue;
          if (base.status == "deleting" || entry.status == "deleting") return std::nullopt;
          entry.status = "deleting";
          return edit;
        }
      }
    }
    KJ_FAIL_REQUIRE("namespace no longer mapped");
  }

  kj::Promise<void> markDeleting(Record record) override {
    KJ_REQUIRE(record.tenantId != "default" || io.role == state::MemberFeatures::TOOL,
        "only the tool may mark a system namespace");
    auto& work = bind(record);
    if (work.marked) co_return;
    co_await confirm(tenants.commit(record.tenantId,
        [record](const state::Manifest& base) { return deleting(base, record); }, work.mark), work.mark);
    work.marked = true;
  }

  kj::Promise<void> announceDeletion(Record record) override {
    // The tool could have introduced and marked this id since discovery.
    // Recheck after seeing the mark and before any notice, stop or purge.
    if (deferSystem && (co_await toolPending(record))) {
      *deferSystem = true;
      failConflict("tool still owns the system mapping");
    }
    auto& work = bind(record);
    work.step = Step::MARK;
    co_await io.storage.checkWriter();
    if (!work.announced) {
      if (!work.notice) work.notice = position();
      state::Change change;
      change.deletedNamespaces.push_back(record.namespaceId);
      // Confirmation can precede delivery to this coroutine. The hint
      // may already have expired when the cancelled operation resumes.
      if (!changes.locallyConfirmed(*work.notice))
        co_await state::appendChange(changes, *work.notice, std::move(change));
      work.announced = true;
      co_await io.storage.settled(state::key(state::NamespaceKey{record.namespaceId, true}));
    }
    work.step = Step::ANNOUNCED;
  }

  kj::Promise<void> stopServing(Record record) override {
    auto& work = bind(record);
    KJ_REQUIRE(work.step == Step::ANNOUNCED, "deletion not announced");
    co_await stop(std::move(record));
    work.step = Step::STOPPED;
  }

  kj::Promise<void> abortUploads(std::string id) override {
    KJ_REQUIRE(pending.has_value() && pending->record.namespaceId == id && pending->step == Step::STOPPED,
        "namespace still serving");
    co_await Base::abortUploads(std::move(id));
    pending->step = Step::ABORTED;
  }

  kj::Promise<void> purgeData(std::string id) override {
    KJ_REQUIRE(pending.has_value() && pending->record.namespaceId == id && pending->step == Step::ABORTED,
        "namespace uploads not settled");
    co_await Base::purgeData(std::move(id));
    pending->step = Step::PURGED;
  }

  kj::Promise<bool> permanentlyDeleted(std::string id) override {
    requireResolved();
    bool deleted = co_await preflight(io.storage.deleted(id));
    if (deleted && pending && pending->record.tenantId == id && pending->step == Step::PURGED)
      pending.reset();  // §6.3 replaces the release, even with no manifest.
    co_return deleted;
  }

  bool repairRelease = false;
  std::optional<PublishedTenant>* receipt = nullptr;

  kj::Promise<void> removeExact(Record record, uint64_t started,
      std::optional<PublishedTenant>* result = nullptr) {
    repairRelease = true;
    receipt = result;
    KJ_DEFER({
      receipt = nullptr;
      repairRelease = false;
    });
    co_await state::deleteNamespace(*this, std::move(record), started);
  }

  // Retirement removes the last registration from which another writer
  // could identify the tenant. Finish step 5 publication before that.
  kj::Promise<void> retire(state::NamespaceDeletion mark, uint64_t now, uint64_t keep) {
    repairRelease = true;
    KJ_DEFER(repairRelease = false);
    co_await state::sweepNamespace(*this, std::move(mark), now, keep);
  }

  kj::Promise<void> removeFromManifest(Record record) override {
    auto& work = bind(record);
    KJ_REQUIRE(work.step == Step::PURGED, "namespace purge incomplete");
    state::Manifest current{};
    if (record.tenantId == "default" && io.role != state::MemberFeatures::TOOL) {
      // Only the tool can edit a system mapping. The control plane
      // can still finish publication of the tool's verified release.
      auto head = co_await tenants.read(record.tenantId);
      requireStorage(head && !mapping(*head, record), "system namespace still mapped");
      current = std::move(*head);
    } else {
      current = co_await confirm(tenants.removeAfterPurge(record, work.release), work.release);
    }
    state::ChangeKey position{};
    if (repairRelease && !work.release) {
      // Another stream can lose the hint or the change after committing
      // the release. Republish the verified winner without a second edit.
      requireStorage(current.revision && !mapping(current, record), "namespace release unconfirmed");
      state::Change change;
      co_await tenants.publishReceipt(current, change, position);
    }
    if (receipt) {
      // A repaired position belongs to this stream even if the revision
      // was written by another. The namespace-only notice cannot stand in
      // for the revision that returned the name and quota.
      if (work.release) {
        const auto& revisions = work.release->revision.change.revisions;
        position = work.release->changeKey;
        KJ_REQUIRE(work.release->confirmed && work.release->revision.manifest.writer == current.writer &&
            revisions.contains(record.tenantId) && revisions.at(record.tenantId) == current.revision,
            "namespace release publication mismatch");
      }
      KJ_REQUIRE(position.sequence && current.tenantId == record.tenantId && !mapping(current, record),
          "incomplete namespace release");
      receipt->emplace(PublishedTenant{std::move(current), std::move(position)});
    }
    pending.reset();
  }
};

}  // namespace coworkerd::control
