#pragma once

#include "bucket-claims.h"
#include "bucket-registry.h"
#include "route-edit.h"
#include "state/bucket-changes.h"

#include <kj/debug.h>
#include <kj/timer.h>

#include <chrono>
#include <exception>
#include <iostream>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <stdexcept>
#include <utility>
#include <vector>

namespace coworkerd::control {

// One admitted API or tool instance on its event loop. The owner keeps
// the fixed object client and writer exclusion alive until requests drain.
// check() is also the periodic compatibility check. Individual mutations
// recheck REWRITE and the live writer fence immediately before dispatch.
template <typename Objects>
class BucketWriter final {
public:
  using Stop = typename BucketNamespaces<Objects>::Stop;
  struct Options {
    std::string defaultHost;
    state::ManifestLimits limits;
    uint64_t minimumAgeMs, readBudget;
    std::function<bool()> canWrite;
    Stop stopNamespace;
    kj::Timer* timer = nullptr;
    // After each change notice, and after an edit that ended without its own.
    std::function<kj::Promise<void>()> published = {};
    std::function<void()> abandoned = {};
  };

  BucketWriter(Objects& objects, state::Bucket expected, state::MemberFeatures local, Options options)
      : expected(std::move(expected)), local(std::move(local)), options(std::move(options)),
        markers(objects), storage(objects, markers, this->expected, this->local,
            [this] { return !stopped && this->options.canWrite(); },
            this->options.minimumAgeMs, this->options.readBudget, [this] { stop(); }),
        listing(objects, [this] { return storage.checkWriter(); }),
        transport{objects, storage, this->local.role} {
    KJ_REQUIRE(!this->local.memberId.empty() && (this->local.role == state::MemberFeatures::CONTROL_PLANE ||
        this->local.role == state::MemberFeatures::TOOL), "expected an admitted control writer");
    KJ_REQUIRE(this->options.readBudget >= this->options.limits.encodedBytes,
        "manifest read budget below write limit");
    // reader's BucketClaims has already validated the configured default host.
    KJ_REQUIRE(bool(this->options.canWrite) && bool(this->options.stopNamespace), "incomplete control writer");
  }
  KJ_DISALLOW_COPY_AND_MOVE(BucketWriter);

  kj::Promise<void> check() {
    KJ_REQUIRE(!stopped, "control writer stopped");
    co_await storage.checkCompatibility(state::Access::READ);
    KJ_REQUIRE(!stopped, "incompatible control bucket");
    ready = true;
  }

  std::string_view defaultHostname() const { return options.defaultHost; }

  bool servesApi() const { return local.role == state::MemberFeatures::CONTROL_PLANE; }

  // A burst reaches this bound when eight operations are still waiting
  // for the store. Later edits wait for a slot, not a new writer id.
  static constexpr size_t MAX_STREAMS = 8;
  static constexpr size_t MAX_REMOVALS = 3;

  kj::Promise<void> pruneChanges() {
    requireReady();
    KJ_REQUIRE(servesApi(), "only the control plane prunes change entries");
    co_await storage.checkWriter();
    // The restart window is shorter than this retention period.
    // Each DELETE checks writer admission again.
    co_await reader.changes.prune(state::CHANGE_RETENTION_MS);
    // Close the commit-to-notice window left by a dead writer. No TTL
    // can prove a PUT will never land. An absent fact stays pending.
    state::PagedChangeStore repairs(listing, 1000);
    repairs.published = options.published;
    state::ChangeWriter repair(repairs);
    std::exception_ptr failure;
    ListingProgress pages;
    std::string token;
    do {
      auto page = co_await state::pendingPage(transport.objects, std::move(token));
      pages.advance(page.nextToken);
      for (auto& item: page.objects) {
        if (item.lastModifiedUnixMs + 60000 > page.dateUnixMs) continue;
        std::string fact;
        state::Change change;
        try {
          change = state::checkedPendingChange(item.key);
          fact = item.key.substr(state::pendingPrefix().size());
          if (!(co_await state::confirmedChange(transport.objects, fact))) continue;
        } catch (const kj::Exception& error) {
          // An unreadable fact cannot prevent repairs of later intents.
          // Writer admission and notice publication still fail the pass.
          if (!isStorageFailure(error)) throw;
          if (!failure) failure = std::current_exception();
          continue;
        }
        co_await repair.append(std::move(change));
        co_await storage.settled(std::move(fact));
      }
      token = std::move(page.nextToken);
    } while (!token.empty());
    if (failure) std::rethrow_exception(failure);
  }

  bool isStopped() const { return stopped; }

  const std::string& exhaustedCounter() const { return storage.exhaustedCounter; }

  void stop() {
    stopped = true;
    idle.clear();
    notifyAvailable();
  }

  kj::Promise<std::optional<state::Manifest>> read(std::string id) {
    requireReady();
    co_await check();
    auto result = co_await reader.names.tenants.read(std::move(id));
    KJ_REQUIRE(!stopped, "control writer stopped during read");
    co_return std::move(result);
  }

  kj::Promise<bool> activeNamespace(const std::string& tenant, const ManifestNamespace& entry,
      state::NamespaceRegistration::Kind kind) {
    requireReady();
    state::NamespaceReader& names = reader.names;
    auto registered = co_await names.registration(entry.id);
    if (!registered || registered->kind != kind || registered->shards != entry.shards) co_return false;
    auto active = co_await names.confirm(entry.id, tenant, {}, std::move(registered));
    co_return !stopped && active;
  }

  // Second phase of tool init after setup or a read-only check of the
  // original proposal. A node needs an active default at its first read.
  // Ordinary creation continues to reject this reserved id for both roles.
  kj::Promise<void> initializeSystemTenant() {
    KJ_REQUIRE(local.role == state::MemberFeatures::TOOL, "only the tool initializes default");
    auto current = co_await read(DEFAULT_TENANT);
    if (!current) {
      const auto now = nowUnixMs();
      BucketRegistry<Objects> registry(reader.names, markers, expected, local, now);
      KJ_REQUIRE(!(co_await registry.deleted(DEFAULT_TENANT)), "system tenant marked deleted");
      auto registration = co_await registry.registration(DEFAULT_TENANT);
      if (!registration) {
        std::optional<kj::Exception> uncertain;
        try {
          co_await registry.registerOnce({DEFAULT_TENANT, now});
        } catch (const kj::Exception& error) {
          if (!isWriteOutcomeUnknown(error)) throw;
          uncertain.emplace(error.clone());
        }
        // A conflict may be an in-flight create. The exact registration
        // must exist before even a resumed setup can use revision one.
        try {
          registration = co_await registry.registration(DEFAULT_TENANT);
        } catch (kj::Exception& error) {
          if (uncertain) markWriteOutcomeUnknown(error);
          throw;
        }
        if (!registration && uncertain) kj::throwFatalException(kj::mv(*uncertain));
        requireStorage(registration.has_value(), "unconfirmed system tenant registration");
      }
      co_await publish(DEFAULT_TENANT, [&](const state::Manifest& base) -> Revision {
        // No edit, claim repair or notice on behalf of a competing winner.
        if (base.revision) failConflict("system tenant initialized concurrently");
        Revision edit{base};
        edit.manifest.status = "active";
        edit.manifest.createdAtUnixMs = registration->createdUnixMs;
        edit.manifest.updatedAtUnixMs = now;
        edit.manifest.deletion = "null";
        return edit;
      });
      current = co_await read(DEFAULT_TENANT);
    }
    requireStorage(current && current->status == "active", "system tenant not active");
  }

  kj::Promise<RegistrationResult> create(TenantRegistrationRequest request, uint64_t started = nowUnixMs()) {
    auto stream = co_await take();
    std::set<std::string> seen;
    KJ_REQUIRE(request.hostnames.size() <= request.quotas.hostnames &&
        request.hostnames.size() < state::MAX_CHANGE_ITEMS, "hostname quota or publication limit exceeded");
    for (const auto& host: request.hostnames) {
      KJ_REQUIRE(hostnameValid(host) && host != options.defaultHost && seen.insert(host).second,
          "invalid initial hostname");
    }
    if (request.outbound) co_await checkOutbound(*request.outbound);
    RegistrationResult result;
    {
      BucketRegistry<Objects> registry(stream->names, markers, expected, local, started);
      result = co_await registry.create(std::move(request));
    }
    recycle(kj::mv(stream));
    co_return std::move(result);
  }

  // A staged version or database can already exist even though its original
  // publication was interrupted. Validate the request on the winning
  // base and keep the bytes for repair only if that base is unchanged.
  kj::Promise<PublishedTenant> publishOrAnnounce(std::string id, Edit build) {
    std::vector<state::CodeObject> content;
    auto result = co_await publish(id, [&](const state::Manifest& base) -> std::optional<Revision> {
      auto edit = build(base);
      if (edit.manifest != base) return edit;
      content = std::move(edit.content);
      return {};
    });
    if (!result.change) {
      co_await uploadMissing(storage, id, content);
      co_await announceCurrent(result);
    }
    co_return std::move(result);
  }

  // Only replace routes. The active version is unchanged, so there is
  // no trial. Reuse the same conditional publication and no-op notice
  // as a staged version, with no new content.
  kj::Promise<PublishedTenant> replaceRoutes(std::string id, std::string worker, bool pathRouting,
      Edit build, std::optional<state::RouteError>& rejected) {
    requireReady();
    auto role = servesApi() ? state::RouteWriter::API : state::RouteWriter::TOOL;
    std::set<std::string> submitted{std::move(worker)};
    auto checked = co_await prepareRouteEdit(reader.claims, role, id, options.defaultHost,
        pathRouting, std::move(build), std::move(submitted), &rejected);
    co_return co_await publishOrAnnounce(std::move(id), std::move(checked));
  }

  using Trial = std::function<kj::Promise<void>(const state::Manifest&, const state::Manifest&)>;

  // The trial reads immutable content by its tenant keys. Only the exact
  // base it saw may publish the proposal. A proven winner requires a new
  // route check, proposal and trial. Never retry a failed publication.
  kj::Promise<PublishedTenant> activate(std::string id, std::string worker, bool pathRouting,
      Edit build, Trial trial) {
    KJ_REQUIRE(!worker.empty(), "missing activation target");
    return activateBatch(std::move(id), {std::move(worker)}, pathRouting, std::move(build), std::move(trial), 9);
  }

  // Tool batches may contain only staged versions. Even then validate
  // changes to routes and active pointers against the retained Workers.
  kj::Promise<PublishedTenant> activateBatch(std::string id, std::set<std::string> workers,
      bool pathRouting, Edit build, Trial trial, unsigned attempts) {
    requireReady();
    KJ_REQUIRE(bool(build) && bool(trial) && attempts, "missing activation input");
    KJ_REQUIRE(!servesApi() || workers.size() == 1, "only the deployment tool can activate a batch");
    const auto role = servesApi() ? state::RouteWriter::API : state::RouteWriter::TOOL;
    for (unsigned attempt = 0; attempt < attempts; ++attempt) {
      auto checked = co_await prepareRouteEdit(reader.claims, role, id, options.defaultHost,
          pathRouting, std::ref(build), workers);
      auto base = co_await read(id);
      if (!base || base->status != "active") failConflict("activation requires an active tenant");
      auto proposed = checked(*base);
      auto& edit = proposed.manifest;
      KJ_REQUIRE(edit.revision == base->revision && edit.computation == base->computation &&
          edit.outbound == base->outbound, "invalid activation proposal");
      for (const auto& worker: workers) {
        auto target = edit.workers.find(worker);
        KJ_REQUIRE(target != edit.workers.end() && target->second.active.has_value(), "missing activation pointer");
      }
      co_await uploadMissing(storage, id, proposed.content);
      co_await storage.checkWriter();
      co_await trial(*base, edit);
      // TenantStore will verify the new versions at commit. The synchronous
      // edit can be called again after a conflict.
      auto result = co_await publish(id, [&](const state::Manifest& current) -> std::optional<Revision> {
        if (current != *base || edit == current) return {};
        // Hand over the bytes, so that none of them is read back. A second
        // call finds them in the bucket.
        auto content = std::exchange(proposed.content, {});
        auto next = proposed;
        next.content = std::move(content);
        return next;
      });
      if (result.change) co_return result;
      if (result.manifest == *base) {
        co_await announceCurrent(result);
        co_return result;
      }
    }
    failConflict("tenant changed during activation");
  }

  // One request, never an automatic replay. Only a completed operation
  // returns its serial publishers to the pool. On error or cancellation
  // abandon the streams so a later request cannot finish this one's work.
  kj::Promise<PublishedTenant> publish(std::string id, ConditionalEdit edit) {
    auto stream = co_await take();
    PublishedTenant result;
    {
      BucketRegistry<Objects> registry(stream->names, markers, expected, local, nowUnixMs());
      auto operation = registry.beginDeployment(std::move(id), std::move(edit));
      result = co_await operation.publish();
    }
    recycle(kj::mv(stream));
    co_return std::move(result);
  }

private:
  template <typename> friend class CredentialRequests;
  template <typename> friend class BucketRemoval;
  template <typename> friend class RestoreRequests;
  template <typename> friend class WorkerManagement;
  template <typename, typename> friend class InventoryRequests;
  template <typename, typename, typename> friend class MaintenanceDriver;
  const state::Bucket expected;
  const state::MemberFeatures local;
  const Options options;
  bool ready = false, stopped = false;
  state::integration::SetupStore<Objects> markers;
  BucketTenantStorage<Objects> storage;
  state::BucketChanges<Objects> listing;
  NamespaceObjects<Objects> transport;
  state::ManifestContentGraph graph;

  // A slot spans the whole operation, including a suspended orphan purge.
  // Settled streams retain their sequences. Cancelling a request releases
  // its slot but discards its ids: an old PUT may still arrive.
  struct Stream {
    explicit Stream(BucketWriter& owner)
        : changes(owner.listing, 1000), claims(owner.storage, owner.options.defaultHost),
          names(owner.transport, claims, changes, state::newChangeWriter(), state::newChangeWriter(),
              owner.options.limits, owner.graph, owner.options.stopNamespace) {
      claims.bind(names.tenants);
      changes.published = owner.options.published;
    }
    ~Stream() noexcept(false) {
      if (pool) {
        if (removing) --pool->removing;
        --pool->allocated;
        pool->notifyAvailable();
        if (!pool->stopped && pool->options.abandoned) pool->options.abandoned();
      }
    }
    BucketWriter* pool = nullptr;
    bool removing = false;
    state::PagedChangeStore changes;
    state::ChangeWriter confirmations{changes};
    BucketClaims<Objects> claims;
    BucketNamespaces<Objects> names;
  };
  // Reads use the stateless TenantStore::read and list paths. A large list
  // or many simultaneous reads cannot allocate new publication streams.
  Stream reader{*this};
  size_t allocated = 0, removing = 0;
  kj::ForkedPromise<void> available = nullptr;
  kj::Own<kj::PromiseFulfiller<void>> signal;
  std::vector<kj::Own<Stream>> idle;

  // The HTTP handler creates a BucketRemoval per request. Share only
  // explicit requests on this writer, never infer authority from a name.
  struct RemovalTarget {
    std::string tenant;
    std::optional<state::NamespaceRegistration::Kind> kind;  // absent for the whole tenant
    std::string id;
    auto operator<=>(const RemovalTarget&) const = default;
  };
  struct Removal {
    size_t waiters = 0;
    kj::ForkedPromise<std::shared_ptr<const PublishedTenant>> result = nullptr;
  };
  std::map<RemovalTarget, Removal> removals;


  // A new request that found the exact revision may be finishing another
  // writer's work. Recheck after staging. Use our own position and discard
  // the stream if interrupted. No manifest create was attempted here.
  kj::Promise<void> announceCurrent(PublishedTenant& result) {
    auto stream = co_await take();
    const auto& id = result.manifest.tenantId;
    auto current = co_await read(id);
    if (!current || *current != result.manifest) failConflict("tenant changed during publication repair");
    // BucketChanges checks writer admission again on the conditional create.
    state::Change change;
    change.revisions.emplace(id, current->revision);
    result.change = co_await stream->confirmations.append(std::move(change));
    recycle(kj::mv(stream));
  }

  void requireReady() const {
    KJ_REQUIRE(ready && !stopped, "control bucket is not active");
  }

  void notifyAvailable() {
    if (signal.get()) {
      auto wake = kj::mv(signal);
      wake->fulfill();
    }
  }

  void recycle(kj::Own<Stream> stream) {
    if (stopped) return;
    if (std::exchange(stream->removing, false)) --removing;
    idle.push_back(kj::mv(stream));
    notifyAvailable();
  }

  enum class Use { WRITE, REMOVAL };

  kj::Promise<kj::Own<Stream>> take(Use use = Use::WRITE) {
    requireReady();
    const bool removal = use == Use::REMOVAL;
    std::optional<kj::Promise<void>> warning;
    while ((idle.empty() && allocated == MAX_STREAMS) || (removal && removing == MAX_REMOVALS)) {
      // One timer for the entire wait, including wakeups won by another
      // caller. Returning, stopping or cancelling destroys the timer.
      if (options.timer && !warning) {
        warning.emplace(options.timer->afterDelay(10 * kj::SECONDS).then([this, removal] {
          std::cerr << R"([control] {"event":"write-stream-wait","afterMs":10000,"operation":")"
                    << (removal ? "removal" : "write") << R"(","busy":)" << allocated - idle.size()
                    << R"(,"removals":)" << removing << '}' << std::endl;
        }).eagerlyEvaluate(nullptr));
      }
      if (!signal.get()) {
        auto pair = kj::newPromiseAndFulfiller<void>();
        available = pair.promise.fork();
        signal = kj::mv(pair.fulfiller);
      }
      co_await available.addBranch();
      requireReady();
    }
    kj::Own<Stream> stream;
    if (idle.empty()) {
      stream = kj::heap<Stream>(*this);
      stream->pool = this;
      ++allocated;
    } else {
      stream = kj::mv(idle.back());
      idle.pop_back();
    }
    if (removal) {
      stream->removing = true;
      ++removing;
    }
    co_return kj::mv(stream);
  }

public:
  // Only the selected provider's tenant and immutable definition are
  // needed. Another activation can win while fetching the definition.
  // Check that pointer again before using any of its environment names.
  kj::Promise<void> checkOutbound(TenantOutbound policy) {
    auto id = tenantOf(policy.worker);
    auto worker = workerNameOf(policy.worker);
    auto current = [&]() -> kj::Promise<std::optional<ManifestPointer>> {
      auto view = co_await read(id);
      if (!view || view->status != "active") co_return std::nullopt;
      auto entry = view->workers.find(worker);
      if (entry == view->workers.end() || !entry->second.active) co_return std::nullopt;
      auto& pointer = *entry->second.active;
      auto version = entry->second.versions.find(pointer.versionId);
      requireStorage(version != entry->second.versions.end() &&
          version->second.definitionHash == pointer.definitionHash, "missing active policy version");
      co_return pointer;
    };
    // Retain the API's eight tries. A rollout changing the provider on
    // every definition fetch can use all eight without a stable pointer.
    for (unsigned attempt = 0; attempt < 8; ++attempt) {
      auto selected = co_await current();
      if (!selected) co_return;
      state::CodeKey key{id, state::CodeKey::DEFINITION, selected->definitionHash};
      auto object = co_await storage.fetch(key);
      if ((co_await current()) != selected) continue;
      requireStorage(object && object->content.key == key, "missing outbound policy definition");
      VersionDefinition definition;
      try {
        definition = state::readDefinition(object->content);
      } catch (const std::invalid_argument&) {
        failStorage("invalid outbound policy definition");
      }
      requireStorage(definition.workerId == policy.worker && definition.versionId == selected->versionId,
          "mismatched outbound policy definition");
      if (auto name = outboundBindingCollision(policy, definition))
        failConflict("outbound environment key collides with a target binding: " + *name);
      co_return;
    }
    failConflict("outbound policy changed during validation");
  }

  static uint64_t nowUnixMs() {
    using namespace std::chrono;
    return duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count();
  }
};

}  // namespace coworkerd::control
