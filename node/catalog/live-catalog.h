#pragma once

#include "admitted-nodes.h"
#include "availability.h"
#include "bucket-source.h"
#include "change-recovery.h"
#include "deployment-handoff.h"
#include "json.h"
#include "node-binding.h"
#include "resident-assets.h"
#include "resident-secrets.h"
#include "runtime-consumers.h"
#include "worker-source.h"
#include "state/bucket-changes.h"
#include "state/node-bucket.h"
#include "usage-driver.h"
#include "../control-rounds.h"
#include "../invocation-rejection.h"

#include <kj/debug.h>
#include <kj/timer.h>
#include <exception>

namespace coworkerd::catalog {

// Keep the cold burst, negative FIFO and concurrent work bounded even
// when a larger memory budget lets the catalog retain more tenants.
inline CatalogLimits defaultCatalogLimits(uint64_t recheckMs, uint64_t maxResidentBytes = 128ull << 20) {
  constexpr uint64_t windowMs = 1000;
  return {maxResidentBytes, 512, windowMs, 256, windowMs, recheckMs};
}

// The drainer owns one rate window and one history per tenant. Never
// reset its last valid limits on eviction, withdrawal or a failed read.
// Enqueue a change on CONTROL before any call can use the new view.
struct ConsoleQuotas {
  uint64_t totalBufferBytes;
  std::function<void(const std::string&, uint64_t, uint64_t)> enqueue;

  void installed(const state::Manifest& current, const RuntimeTicket& previous) const {
    const auto& next = current.quotas;
    if (next.logBufferBytes > totalBufferBytes) return;
    if (previous) {
      const auto& old = previous->revision->view()->manifest.quotas;
      if (old.logLinesPerSecond == next.logLinesPerSecond && old.logBufferBytes == next.logBufferBytes) return;
    }
    enqueue(current.tenantId, next.logLinesPerSecond, next.logBufferBytes);
  }
};

// The catalog borrows its admission check from the local usage owner.
// Standalone embeddings can supply the same ledger directly. Neither
// path permits a missing or stopped store writer to select file mode.
class LoadAdmission {
public:
  LoadAdmission(TenantAccounting& ledger): allowed([&ledger] { return ledger.admitsLoad(); }) {}
  LoadAdmission(UsageDriver& driver): allowed([&driver] { return driver.admitsLoad(); }) {}
  bool admitsLoad() const { return allowed(); }

private:
  std::function<bool()> allowed;
};

// One per node on the control loop. Supply the same checkedHeads result
// to the catalog and the single change reader before loading default.
// The caller owns the timer and cancels run() before draining on shutdown.
template <typename Objects>
class LiveCatalog final: private CatalogEvents, private kj::TaskSet::ErrorHandler {
public:
  using Prepared = std::variant<RuntimeRequest, Refusal>;
  // Queue runtime work without waiting or reentering the catalog.
  using Updates = std::function<void(std::vector<RuntimeTicket>)>;

  // The node owns the client, revocations, invalidation and accounting.
  // Keep all read adapters on that one client through shutdown, including
  // the discovery walk that continues across polls. No writer capability.
  static kj::Promise<kj::Own<LiveCatalog>> open(Objects& objects, state::Bucket expected,
      state::MemberFeatures local, std::filesystem::path directory, uint64_t readBudget,
      CatalogLimits limits, std::string defaultHost, data::NamespaceRevocations& revoked,
      DeploymentInvalidation& cache, LoadAdmission ledger, Updates updates, ConsoleQuotas quotas,
      const kj::MonotonicClock& clock = kj::systemPreciseMonotonicClock()) {
    auto markers = kj::heap<state::integration::SetupStore<Objects>>(objects);
    auto bucket = kj::heap<state::integration::NodeBucket>(
        *markers, std::move(expected), std::move(local), std::move(directory));
    auto live = co_await openOn(objects, *bucket, readBudget, limits, std::move(defaultHost),
        revoked, cache, ledger, std::move(updates), std::move(quotas), clock);
    co_return live.attach(kj::mv(bucket), kj::mv(markers));
  }

  // Membership and the accounting writer already have this binding.
  // Recheck it before taking change heads and retain its stop state.
  static kj::Promise<kj::Own<LiveCatalog>> open(NodeBinding<Objects>& node, uint64_t readBudget,
      CatalogLimits limits, std::string defaultHost, data::NamespaceRevocations& revoked,
      DeploymentInvalidation& cache, LoadAdmission ledger, Updates updates, ConsoleQuotas quotas,
      const kj::MonotonicClock& clock = kj::systemPreciseMonotonicClock(), CatalogStartup* startup = nullptr,
      StoredFiles* files = nullptr, RecoveryOptions recovery = {}) {
    node.checked();
    return openOn(node.objects, *node.bucket, readBudget, limits, std::move(defaultHost),
        revoked, cache, ledger, std::move(updates), std::move(quotas), clock, startup, files, std::move(recovery));
  }

private:
  static kj::Promise<kj::Own<LiveCatalog>> openOn(Objects& objects, state::integration::NodeBucket& bucket,
      uint64_t readBudget, CatalogLimits limits, std::string defaultHost, data::NamespaceRevocations& revoked,
      DeploymentInvalidation& cache, LoadAdmission ledger, Updates updates, ConsoleQuotas quotas,
      const kj::MonotonicClock& clock, CatalogStartup* startup = nullptr, StoredFiles* files = nullptr,
      RecoveryOptions recovery = {}) {
    auto listing = kj::heap<state::BucketChanges<Objects>>(objects);
    auto changes = kj::heap<state::PagedChangeStore>(*listing, 1000);
    co_await bucket.checkMarker();
    auto journal = std::make_unique<ChangeRecovery<Objects>>(objects);
    listing->onListing = [watch = journal.get()](uint64_t date) { watch->observe(date); };
    auto now = (clock.now() - kj::origin<kj::TimePoint>()) / kj::MILLISECONDS;
    auto heads = co_await journal->open(*changes, std::move(recovery), bucket.checked().clusterId, now);
    bucket.checked();
    if (startup) startup->lastProgress = clock.now();
    auto source = kj::heap<BucketSource<Objects>>(defaultHost, objects, readBudget, clock, files);
    auto live = kj::heap<LiveCatalog>(bucket, *source, limits, std::move(defaultHost),
        *changes, std::move(heads), revoked, cache, ledger, std::move(updates), std::move(quotas));
    if (journal->disk()) source->useRecovery(*journal->disk());
    live->journal = std::move(journal);
    co_await live->start(startup);
    co_return live.attach(kj::mv(source), kj::mv(changes), kj::mv(listing));
  }

public:
  static kj::Promise<state::Cursor> checkedHeads(state::integration::NodeBucket& bucket,
      state::ChangeStore& changes) {
    co_await bucket.checkMarker();
    auto heads = co_await state::startAtHeads(changes);
    bucket.checked();
    co_return heads;
  }

  LiveCatalog(state::integration::NodeBucket& bucket, BucketSource<Objects>& source,
      CatalogLimits limits, std::string defaultHost,
      state::ChangeStore& changes, state::Cursor heads, data::NamespaceRevocations& revoked,
      DeploymentInvalidation& cache, LoadAdmission ledger, Updates updates, ConsoleQuotas quotas)
      : bucket(bucket), source(source), limits(limits), defaultHost(std::move(defaultHost)), cache(cache),
        ledger(ledger), updates(std::move(updates)), quotas(std::move(quotas)), progress(heads),
        catalog(source, limits, this->defaultHost, source.contentGraph(), this),
        binding(source, catalog, revoked), dependencies(catalog),
        availability([this](Tenant selected) { return dependencies.resolve(std::move(selected)); },
            [this] { return catalog.missRetryAfterMs(); }),
        reader(changes, std::move(heads), [this](state::Changes part) { return deliver(std::move(part)); }),
        nodes(bucket.checked(), [this](state::NodeRegistration id) { return this->source.nodeFeatures(std::move(id)); },
            [this] { return running(); }, [this] { invalidBucket(); }) {
    KJ_REQUIRE(bool(this->updates), "missing runtime update queue");
    KJ_REQUIRE(this->quotas.totalBufferBytes >= 4096 && bool(this->quotas.enqueue), "missing log quota queue");
  }
  KJ_DISALLOW_COPY_AND_MOVE(LiveCatalog);

  uint64_t manifestReadBudget() const { return source.manifestReadBudget(); }

  kj::Promise<void> start(CatalogStartup* startup = nullptr) {
    KJ_REQUIRE(!starting, "catalog already started");
    bucket.checked();
    starting = true;
    source.trackStartup(startup);
    KJ_DEFER(source.trackStartup(nullptr));
    co_await catalog.start(reader.applied());
    bucket.checked();
    ready = true;
  }

  // Observe the initial view and every onMembers event before forwarding
  // it to the log. Both data directions resolve the same live registration.
  void observeMembers(const std::string& self, const MembershipView& view) {
    nodes.observe(self, view, tasks);
  }
  void forgetMembers() noexcept { nodes.clear(); }
  std::optional<state::MemberFeatures> admittedNode(const state::NodeRegistration& id) const {
    return nodes.lookup(id);
  }

  TenantAccess& tenants() { return catalog; }
  const ResidentAssets& residentAssets() const { return assets; }

  void publishAsset(std::string host, const Tenant& tenant, ResidentAssets::Selection asset) {
    if (!running() || tenant->manifest.outbound || tenant->manifest.tenantId == DEFAULT_TENANT ||
        !catalog.isCurrent(tenant)) return;
    const auto now = source.monotonicMs();
    if (progress.hostname(host, now)) return;
    auto proof = catalog.pathProof(host);
    auto fallback = catalog.resident(DEFAULT_TENANT);
    if (fallback && proof && proof->valid(now))
      assets.publish(tenant, std::move(fallback), std::move(host), *proof, std::move(asset));
  }
  // Restore must recheck the live reservation even when the tenant is resident.
  CatalogSource& restoreSource() { return source; }
  // The reservation may have been published since the source preview.
  // The owner must still match its exact operation before taking a grant.
  kj::Promise<Lookup> restoreBase(std::string id, uint64_t minimum) {
    return catalog.trialBase(std::move(id), minimum);
  }
  NamespaceDispatch& dispatch() { return binding.dispatch; }
  RuntimeConsumers& consumers() { return runtime; }
  const ResidentSecrets& currentSecrets() const { return secrets; }

  // Only a successful authenticated open can make a value current.
  // Never promote a trial's private edit into the installed view.
  OpenSecret trackSecrets(OpenSecret open, std::string trial = {}) {
    return [this, open = std::move(open), trial = std::move(trial)](
        const state::SecretIdentity& identity, const state::SealedSecret& sealed) {
      auto value = open(identity, sealed);
      if (value && identity.tenantId != trial) {
        auto ticket = runtime.current(identity.tenantId);
        if (ticket) secrets.opened(ticket->revision->view()->manifest, identity, sealed, *value);
      }
      return value;
    };
  }
  const DeploymentProgress& deployment() const { return progress; }

  // Snapshot on CONTROL. In-flight first loads count as pending in
  // progress, but contribute no Workers or revisions until publication.
  // The digest identifies the installed manifest revisions, in id order.
  // Neither this digest nor the local plan version acknowledges a writer.
  std::optional<ProgressSummary> deploymentReport(size_t bytesUsed) const {
    if (!running() || bytesUsed >= NODE_SUMMARY_MAX_BYTES) return std::nullopt;
    uint64_t workers = 0;
    std::string revisions;
    for (const auto& id: catalog.loadedIds()) {
      auto ticket = runtime.current(id);
      if (!ticket) continue;
      const auto& manifest = ticket->revision->view()->manifest;
      workers += manifest.workers.size();
      revisions += id + ":" + std::to_string(manifest.revision) + "\n";
    }
    // Pending rows already have a byte bound. Give them priority over
    // writer positions and optional statistics within the same budget.
    return deploymentSummary(progress, SIZE_MAX, bytesUsed, {workers, deploymentSha256(revisions)});
  }

  const Availability& health() const { return availability; }
  bool watchConnected() const { return running() && watchLastError.empty(); }
  // On CONTROL without loading or touching any tenant. The deployment
  // probe reports poll health without walking the resident set.
  std::string statusFields(bool full = true) const {
    std::string out = "\"watchConnected\":";
    out += watchConnected() ? "true" : "false";
    out += ",\"watchLastError\":" + json::quote(watchLastError) +
        ",\"pollFailures\":" + std::to_string(pollFailures);
    if (!full) return out;
    out += ",\"manifestCache\":";
    out += journal && journal->disk() ? journal->disk()->json() : "{\"enabled\":false}";

    const auto usage = catalog.usage();
    out += ",\"tenantCacheMaxBytes\":" + std::to_string(limits.maxResidentBytes) +
        ",\"tenantCacheBytes\":" + std::to_string(usage.residentBytes) +
        ",\"tenantCachePinnedBytes\":" + std::to_string(usage.pinnedBytes) +
        ",\"tenantCacheResidentCount\":" + std::to_string(usage.residentCount) +
        ",\"tenantCachePinnedCount\":" + std::to_string(usage.pinnedCount) +
        ",\"tenantCacheEvictions\":" + std::to_string(usage.evictions) +
        ",\"tenantCacheRefusals\":" + std::to_string(usage.refusals);

    // Keep the existing node status limit of 256 active versions.
    // A withdrawn slot may still have pins. Only installed views have
    // a current publication in both indexes. Never open a secret here.
    constexpr size_t activeLimit = 256;
    std::string pointers = "{", details = "{";
    size_t active = 0;
    out += ",\"residentTenants\":[";
    auto append = [&](const std::string& id) {
      if (out.back() != '[') out += ',';
      out += json::quote(id);
    };
    if (running()) {
      for (const auto& id: catalog.loadedIds()) {
        auto ticket = runtime.current(id);
        if (!ticket) continue;
        append(id);
        if (active > activeLimit) continue;
        const auto& revision = *ticket->revision;
        for (const auto& [name, worker]: revision.view()->manifest.workers) {
          if (!worker.active) continue;
          if (++active > activeLimit) break;
          const auto& selected = *worker.active;
          const auto* version = revision.version(name, selected.versionId);
          KJ_ASSERT(version != nullptr);
          auto prefix = (active == 1 ? "" : ",") + json::quote(workerFullId(id, name)) + ":";
          pointers += prefix + activePointerJson(selected.versionId, selected.definitionHash);
          details += prefix + versionStatusJson(*version);
        }
      }
    }
    // A failed recheck can leave its last verified resident in service.
    out += "],\"failedRefreshes\":[";
    for (const auto& id: availability.failedRefreshes()) append(id);
    out += "],\"activeVersions\":" + pointers + "},\"activeVersionDetails\":" + details +
        "},\"activeVersionsTruncated\":";
    out += active > activeLimit ? "true" : "false";
    return out;
  }

  void invalidBucket() {
    bucket.stop();
    if (availability.status() != AvailabilityStatus::STOPPED) {
      ++pollFailures;
      watchLastError = "incompatible bucket";
      availability.pollFinished(PollOutcome::INVALID_BUCKET);
      // A peer registration or a term check can stop this node while
      // the driver is sleeping or awaiting a different bucket request.
      if (driverStop.get() && driverStop->isWaiting()) {
        driverStop->reject(KJ_EXCEPTION(FAILED, "incompatible bucket"));
      }
    }
  }

  // False for good once any marker check, the driver's own included, found
  // the bucket changed or incompatible.
  bool running() const { return ready && !stopped(); }

  // Where completed marker checks and change polls note their start. Call
  // it before the first poll. The driver's polls end once a leaving node has
  // handed over its shards.
  void noteRounds(std::shared_ptr<ControlRounds> value) {
    rounds = std::move(value);
    if (!rounds) return;
    rounds->renewCatalog = [this] { return renewals.wrap(renewRounds()); };
    rounds->announced = [this](ControlRounds::Start listed, const ControlRounds::Counts& counts) {
      announced(listed, counts);
    };
  }
  std::shared_ptr<ControlRounds> controlRounds() const { return rounds; }

  // At the start, and for each new registration of the data plane. Never by
  // the clock: nobody changes the marker of a bucket that is in use.
  // A late success cannot undo a stop observed by another check.
  kj::Promise<void> checkMarker() {
    KJ_REQUIRE(running(), "catalog stopped");
    try {
      co_await bucket.checkMarker();
    } catch (...) {
      if (bucket.stopped()) invalidBucket();
      throw;
    }
    KJ_REQUIRE(running(), "catalog stopped");
  }

  // The caller defers a tick that overlaps a poll. A successful tick
  // says nothing about either an outstanding or a failed resident load.
  kj::Promise<void> poll(uint32_t maxEntries, bool discover, bool recheck) {
    KJ_REQUIRE(running() && !polling, "catalog poll unavailable");
    polling = true;
    auto done = kj::newPromiseAndFulfiller<void>();
    polled = done.promise.fork();
    KJ_DEFER({ polling = false; done.fulfiller->fulfill(); });
    batch = progress.batchVersion();
    // The writers may be walked over several polls. The first one of a
    // walk began before every later page of it.
    if (rounds && !walk) {
      walk = rounds->begin(ControlRounds::CHANGES);
      walkCounts = counted;
    }
    KJ_DEFER({
      if (rounds && reader.reach().missed) rounds->missedChange();
      if (reader.reach().ended) walk.reset();
    });
    try {
      auto now = source.monotonicMs();
      auto recovered = [this](state::Changes part) { return deliver(std::move(part), true); };
      if (journal && discover && journal->due(now) && !continuing) {
        try {
          co_await journal->inspect(now, recovered);
          inspectionFailure = {};
        } catch (const kj::Exception& error) {
          // Keep consuming ordinary notices on independent streams.
          // The failed inspection cannot certify a round or a checkpoint.
          if (!isStorageFailure(error)) throw;
          inspectionFailure = std::current_exception();
        }
      }
      std::exception_ptr failure;
      try {
        KJ_DEFER(if (discover) continuing = !reader.reach().ended);
        co_await reader.poll(maxEntries, discover, recheck, journal && journal->reliable() && !journal->due(now));
      } catch (const kj::Exception& error) {
        if (!isStorageFailure(error)) throw;
        failure = std::current_exception();
      }
      if (journal && discover) co_await journal->afterDiscovery(source.monotonicMs(), recovered);
      if (failure) std::rethrow_exception(failure);
      if (inspectionFailure) std::rethrow_exception(inspectionFailure);
      if (journal && reader.reach().complete) co_await journal->completed(reader.applied());
      if (running()) {
        watchLastError.clear();
        availability.pollFinished(PollOutcome::OK);
        if (walk && reader.reach().complete) {
          rounds->applied(*walk);
          readCounts = walkCounts;
        }
      }
    } catch (...) {
      if (running()) {
        watchLastError = "change poll failed";
        ++pollFailures;
        availability.pollFinished(PollOutcome::FAILED);
        if (recheck) verifyResidents = true;
      }
      throw;
    }
  }

  // Now, and to the end of the notices, however far the timer is away and
  // however many pages they take.
  kj::Promise<void> renewRounds() {
    const auto asked = rounds->begin(ControlRounds::CHANGES);
    while (!rounds->since(asked)) {
      if (polling) {
        co_await polled.addBranch();
        continue;
      }
      const bool whole = !walk;  // this poll begins a walk
      co_await poll(1000, true, false);
      if (whole && !walk) co_return;  // to its end, or a notice was missing
    }
  }

  // The control planes count the notices they publish in their registrations,
  // which every node lists with the members. A changed count wakes the
  // reader early. The independent discovery tick also finds short-lived
  // writers. Keep the resident check for older, mixed-writer buckets.
  void announced(ControlRounds::Start listed, const ControlRounds::Counts& counts) {
    if (counts) {
      std::map<std::string, uint64_t> abandoned;
      for (auto& [id, count]: *counts) abandoned.emplace(id, count.abandoned);
      if (abandoned != planes && !(journal && journal->reliable())) verifyResidents = true;
      planes = std::move(abandoned);
    }
    counted = counts;
    if (!unread()) rounds->applied(listed);
    if ((unread() || verifyResidents) && wake) (*wake)->fulfill();
  }
  bool unread() const {
    return !counted || counted != readCounts || walk || !watchLastError.empty() || rounds->missing() ||
        reader.pending().has_value();
  }

  kj::Promise<void> recheckDue() {
    co_await catalog.recheckDue();
  }

  // One control-loop timer. Each tick rechecks the marker even during a
  // long change read. Discovery keeps its cursor across ticks. A blocked
  // poll cannot defer resident verification or consume a full recheck.
  kj::Promise<void> run(kj::Timer& timer, uint32_t intervalMs, uint32_t maxEntries,
      kj::Promise<void> released = kj::NEVER_DONE) {
    KJ_REQUIRE(running() && !driving && intervalMs && maxEntries, "invalid catalog driver");
    driving = true;
    auto stop = kj::newPromiseAndFulfiller<void>();
    driverStop = kj::mv(stop.fulfiller);
    KJ_DEFER(assets.forget(DEFAULT_TENANT); ready = false; driverStop = nullptr);
    // A leaving node polls until its shards are handed over: their release
    // relies on fresh rounds. Keep the registration for
    // admitted work and partner RPCs until shutdown cancels run(). An
    // incompatible bucket still stops us.
    auto updates = drive(timer, intervalMs, maxEntries).exclusiveJoin(kj::mv(released));
    co_await updates.then([]() -> kj::Promise<void> { return kj::NEVER_DONE; })
        .exclusiveJoin(kj::mv(stop.promise));
  }

  // Use at the accepting loop before selecting an asset or dispatching
  // directly. Forward the prepared request itself through subsequent waits.
  kj::Promise<Prepared> prepare(std::string authority, std::string path) {
    if (running()) {
      auto checked = progress.hostname(runtimeHostname(authority), source.monotonicMs());
      if (checked && std::holds_alternative<Tenant>(*checked))
        catalog.noteRequest(std::get<Tenant>(*checked)->manifest.tenantId);
      auto selection = co_await selectRuntimeRoute(std::move(authority), std::move(path), defaultHost,
          std::move(checked), [this](std::string host, std::string path) {
        return catalog.route(std::move(host), std::move(path));
      });
      auto prepared = co_await prepareRuntimeRequest<Refusal>(runtime, std::move(selection),
          [this](Lookup selected) { return availability.prepare(std::move(selected)); });
      // A concurrent term check can fence the node during either lookup.
      // Even a route miss must not certify absence after that point.
      if (running()) co_return prepared;
    }
    auto unavailable = co_await availability.prepare(LookupError::STORAGE_UNAVAILABLE);
    co_return std::get<Refusal>(std::move(unavailable));
  }

  // The prospective source has the base revision and computation but
  // different contents. Only that base and its verified provider can
  // authorize a trial on a ready quarantine slot.
  bool trialCurrent(const PendingPlacement& placement) const {
    const auto& pair = placement.request().views();
    auto matches = [&](const Tenant& selected) {
      const auto& base = selected->manifest;
      auto ticket = runtime.current(base.tenantId);
      if (!ticket || !progress.trialReady(base.tenantId, base.revision)) return false;
      const auto& installed = ticket->revision->view()->manifest;
      return installed.revision == base.revision && installed.computation == base.computation;
    };
    return running() && matches(pair.source) &&
        (!pair.outbound || *pair.outbound == pair.source || matches(*pair.outbound));
  }

  // Another wait after trial preparation needs another section 5 read.
  // A writer can stop after committing without delivering a change.
  kj::Promise<bool> verifyTrial(const PendingPlacement& placement) {
    if (!trialCurrent(placement)) co_return false;
    const auto& base = placement.request().views().source->manifest;
    auto fresh = co_await source.read(base.tenantId);
    co_return fresh && fresh->tenantId == base.tenantId && fresh->status == "active" &&
        fresh->revision == base.revision && fresh->computation == base.computation && trialCurrent(placement);
  }

  // An activation can include several new Workers. Use the entire edit
  // for binding resolution, including the prospective limits. It never
  // enters the resident index, progress records or dependency graph.
  kj::Promise<std::variant<ReceivedWorker, Refusal>> trial(VersionPin target,
      state::Manifest edit, WorkerLimits limits, OpenSecret open, TrialDiagnostic* diagnostic = nullptr) {
    TrialDiagnostic local;
    auto& failure = diagnostic ? *diagnostic : local;
    failure = {};
    auto stale = [] { return Refusal{503, "STORAGE_UNAVAILABLE", "Cannot verify trial base", true, {}}; };
    auto invalid = [] { return Refusal{503, "WORKER_INVALID", "Cannot prepare trial Worker", false, {}}; };
    auto mismatch = [&](const char* kind) {
      failure.kind = kind;
      return Refusal{400, "INVALID_TRIAL", "Trial view mismatch", false, {}};
    };
    if (!running()) co_return stale();
    auto id = tenantOf(target.workerId);
    auto name = workerNameOf(target.workerId);
    if (!workerFullName(target.workerId) || edit.tenantId != id) co_return invalid();
    auto it = edit.workers.find(name);
    if (it == edit.workers.end() || !it->second.active || it->second.active->versionId != target.versionId ||
        it->second.active->definitionHash != target.definitionHash) {
      failure.kind = "version-mismatch";
      co_return invalid();
    }
    try {
      auto lookup = co_await catalog.trialBase(id, edit.revision, &failure);
      if (auto error = std::get_if<LookupError>(&lookup)) {
        if (!failure.kind) {
          switch (*error) {
            case LookupError::MISS_LIMIT: failure.kind = "miss-limit"; break;
            case LookupError::CACHE_FULL: failure.kind = "cache-full"; break;
            case LookupError::NOT_FOUND: failure.kind = "base-not-found"; break;
            case LookupError::STORAGE_UNAVAILABLE: failure.kind = "base-unavailable"; break;
          }
        }
        co_return stale();
      }
      const auto& selected = std::get<Tenant>(lookup);
      auto base = runtime.current(id);
      // A change of hostname proofs can replace the catalog view while
      // the runtime keeps the index for the same revision and computation.
      if (!base || runtime.retain(selected) != base->revision) {
        failure.kind = "base-replaced";
        co_return stale();
      }
      const auto revision = edit.revision;
      const auto& manifest = selected->manifest;
      if (revision != manifest.revision) co_return mismatch("revision-mismatch");
      if (edit.computation != manifest.computation) co_return mismatch("computation-mismatch");
      // Private validation can finish while a change notice rechecks the
      // installed revision. Remember that exact check, never a later retry.
      // No placement or binding is allowed until it succeeds.
      std::optional<DeploymentProgress::TrialRefresh> refresh;
      auto current = [&] {
        if (!running()) failure.kind = "stopped";
        else if (!catalog.isCurrent(selected)) failure.kind = "base-replaced";
        else if (!progress.mayPrepareTrial(id, revision, refresh)) failure.kind = "base-not-ready";
        else return true;
        return false;
      };
      if (!current()) co_return stale();
      auto view = co_await source.trialView(base->revision, std::move(edit), target, current);
      if (!view) co_return mismatch("version-mismatch");
      if (!current()) co_return stale();

      Dependencies trialDependencies(catalog);
      Availability trialPolicy([&](Tenant caller) { return trialDependencies.resolve(std::move(caller)); },
          [this] { return catalog.missRetryAfterMs(); });
      RuntimeTrial candidate{base->revision, {view, name}};
      auto prepared = co_await prepareRuntimeTrial<Refusal>(runtime, source, std::move(candidate),
          [&](Lookup caller) { return trialPolicy.prepare(std::move(caller)); },
          [&](const Tenant&) { return current(); }, &failure);
      if (!prepared || !current()) co_return stale();
      if (auto error = std::get_if<Refusal>(&*prepared)) co_return std::move(*error);
      if (refresh) {
        // The caller's original trial timer covers this wait and the fresh
        // read. A changed view, failed check or another refresh ends the trial.
        auto verified = [&] {
          return current() && progress.trialReady(id, revision) && runtime.current(id) == base;
        };
        if (!(co_await refresh->verified) || !verified()) {
          failure.kind = "base-not-ready";
          co_return stale();
        }
        auto fresh = co_await source.read(id);
        if (!fresh || *fresh != manifest || !verified()) {
          failure.kind = "base-replaced";
          co_return stale();
        }
      }
      auto& request = std::get<RuntimeRequest>(*prepared);
      auto& provider = request.views().outbound;
      if (provider && *provider != view && !catalog.isCurrent(*provider)) co_return stale();
      auto placement = PendingPlacement::admit(catalog, request);
      if (!placement) co_return stale();
      auto execution = runtime.bind(request, limits, trackSecrets(std::move(open), id));
      if (execution.source.workers.at(target.workerId).pin != target) {
        failure.kind = "version-mismatch";
        co_return invalid();
      }
      co_return ReceivedWorker{WorkerSource::take(std::move(execution), target), std::move(placement)};
    } catch (const kj::Exception& error) {
      if (!failure.kind) failure = TrialDiagnostic::exception(error);
      if (isStorageFailure(error)) co_return stale();
    } catch (const std::exception&) {
      if (!failure.kind) failure.kind = "exception";
    }
    co_return invalid();
  }

  // An ordinary call from a policy Worker is the first use of the
  // provider as a caller. Resolve its own dependency now, using the
  // already selected revision and service bytes. Never follow this
  // edge just to invoke the policy itself.
  kj::Promise<std::variant<std::shared_ptr<const WorkerSource>, Refusal>> bindPolicy(
      std::shared_ptr<const WorkerSource> child, WorkerLimits limits, OpenSecret open) {
    auto unavailable = [] { return Refusal{503, "STORAGE_UNAVAILABLE", "Cannot verify binding policy", true, {}}; };
    if (!running() || !child || !child->needsPolicy()) co_return unavailable();
    auto prepared = co_await availability.prepare(child->tenant());
    if (!running()) co_return unavailable();
    if (auto error = std::get_if<Refusal>(&prepared)) co_return std::move(*error);
    auto& pair = std::get<RequestTenants>(prepared);
    if (pair.source != child->tenant() || !pair.outbound) co_return unavailable();
    try {
      auto target = runtime.retain(*pair.outbound);
      auto name = workerNameOf(pair.source->manifest.outbound->worker);
      co_return child->withPolicy(bindRuntime(std::move(target), name, limits, trackSecrets(std::move(open))));
    } catch (const kj::Exception&) {
      // Do not expose diagnostics from opening a provider's secrets.
    } catch (const std::exception&) {}
    co_return Refusal{503, "WORKER_INVALID", "Cannot prepare binding policy", false, {}};
  }

  // Peers bring an exact lock table, never an authority to select a
  // route or the sender's limits and secret values.
  kj::Promise<std::variant<ReceivedWorker, Refusal>> receive(
      std::string worker, SharedVersionPins pins, WorkerLimits limits, OpenSecret open) {
    auto unavailable = [] { return Refusal{503, "STORAGE_UNAVAILABLE", "Cannot verify request state", true, {}}; };
    auto missing = [] { return Refusal{409, "VERSION_UNAVAILABLE", "Cannot load pinned Worker", false, {}}; };
    if (!running()) co_return unavailable();
    if (!workerFullName(worker) || !pins || !pins->contains(worker)) co_return missing();

    auto lookup = co_await catalog.byId(tenantOf(worker));
    if (!running()) co_return unavailable();
    if (auto error = std::get_if<LookupError>(&lookup); error && *error == LookupError::NOT_FOUND)
      co_return missing();
    auto selected = std::get_if<Tenant>(&lookup);
    auto index = selected ? runtime.retain(*selected) : nullptr;
    auto prepared = co_await availability.prepare(std::move(lookup));
    if (!running()) co_return unavailable();
    if (auto error = std::get_if<Refusal>(&prepared)) co_return std::move(*error);

    auto& views = std::get<RequestTenants>(prepared);
    auto available = [&] {
      return running() && runtime.current(views.source->manifest.tenantId) &&
          (!views.outbound || runtime.current((*views.outbound)->manifest.tenantId));
    };
    if (!available()) co_return unavailable();
    try {
      RuntimeRequest request(runtime, {views.source, workerNameOf(worker), pins}, views, index);
      auto placement = PendingPlacement::admit(catalog, request);
      if (!placement) co_return unavailable();
      auto read = co_await source.prefetch(index, worker, pins, available);
      if (!available()) co_return unavailable();
      auto execution = runtime.bind(request, limits, trackSecrets(std::move(open)), read);
      co_return ReceivedWorker{WorkerSource::take(std::move(execution), pins->at(worker)), std::move(placement)};
    } catch (const kj::Exception&) {
      // Never return a storage diagnostic or a secret opening failure.
    } catch (const std::exception&) {}
    co_return available() ? missing() : unavailable();
  }

  // The native actor mark can outlive its event. Resolve the exact
  // installed version without searching unrelated live invocations.
  std::optional<RuntimeRequest> actorRequest(const std::string& worker, const std::string& version) {
    if (!running() || !workerFullName(worker)) return {};
    // A recheck can change hostname proofs without changing the
    // immutable runtime index. Check the fresh slot.
    auto id = tenantOf(worker);
    auto view = catalog.resident(id);
    auto ticket = runtime.current(id);
    if (!view || !ticket || runtime.retain(view) != ticket->revision) return {};
    auto name = workerNameOf(worker);
    auto it = view->manifest.workers.find(name);
    if (it == view->manifest.workers.end() || !it->second.active ||
        it->second.active->versionId != version) return {};
    auto definition = ticket->revision->version(name, version);
    if (!definition || std::none_of(it->second.namespaces.begin(), it->second.namespaces.end(),
        [&](const auto& ns) { return ns.second.status == "active" && definition->declares(ns.first); })) return {};
    auto pair = dependencies.resident(view);
    if (!pair) return {};
    return RuntimeRequest(runtime, {view, name}, std::move(*pair));
  }

  kj::Promise<void> drain() {
    if (!tasks.isEmpty()) co_await tasks.onEmpty();
  }

  // Send with refusal.status and the supplied response headers. The
  // request may have waited after selection, even across a window reset.
  std::string refusalBody(const Refusal& refusal, double deadline, kj::HttpHeaders& headers) const {
    if (refusal.retryAfterSeconds) {
      auto ms = catalog.missRetryAfterMs();
      auto seconds = std::max<uint64_t>(1, ms / 1000 + (ms % 1000 != 0));
      headers.addPtr("Retry-After", kj::str(seconds));
    }
    InvocationRejection error{refusal.status, refusal.code, refusal.reason};
    error.notExecuted = !refusal.dispatched;
    error.retryable = refusal.retryable;
    return invocationRefusalBody(error, deadline, cleanReason(error.reason));
  }

private:
  state::integration::NodeBucket& bucket;
  BucketSource<Objects>& source;
  CatalogLimits limits;
  std::string defaultHost;
  DeploymentInvalidation& cache;
  LoadAdmission ledger;
  Updates updates;
  ConsoleQuotas quotas;
  DeploymentProgress progress;
  TenantCatalog catalog;
  ResidentAssets assets{bucket, defaultHost};
  typename BucketSource<Objects>::NamespaceBinding binding;
  Dependencies dependencies;
  Availability availability;
  RuntimeConsumers runtime;
  ResidentSecrets secrets;
  std::unique_ptr<ChangeRecovery<Objects>> journal;
  // Keep the failure across partial discovery pages until the next inspection.
  std::exception_ptr inspectionFailure;
  bool continuing = false;
  state::ChangeReader reader;
  AdmittedNodes nodes;
  std::map<std::string, RefreshTicket> assigned;
  uint64_t batch = 0;
  uint64_t pollFailures = 0;
  std::string watchLastError;
  bool starting = false, ready = false, polling = false;
  bool driving = false, checkingResidents = false;
  std::shared_ptr<ControlRounds> rounds;
  std::optional<ControlRounds::Start> walk;
  // Of the newest listing, of the one before the current walk, and of the one before the last complete walk.
  ControlRounds::Counts counted, walkCounts, readCounts;
  std::map<std::string, uint64_t> planes;  // what each has abandoned
  bool verifyResidents = false;  // not more often than by the clock
  std::shared_ptr<kj::Own<kj::PromiseFulfiller<void>>> wake;
  kj::ForkedPromise<void> polled = kj::Promise<void>(kj::READY_NOW).fork();
  kj::Own<kj::PromiseFulfiller<void>> driverStop;
  kj::TaskSet tasks{*this};
  kj::Canceler renewals;  // the rounds can outlive this

  kj::Promise<void> drive(kj::Timer& timer, uint32_t intervalMs, uint32_t maxEntries) {
    kj::TaskSet background(*this);
    if (journal) intervalMs = std::min<uint64_t>(intervalMs, ChangeRecovery<Objects>::INTERVAL_MS);
    auto last = source.monotonicMs();
    auto lastRetry = last;
    while (running()) {
      auto news = kj::newPromiseAndFulfiller<void>();
      wake = std::make_shared<kj::Own<kj::PromiseFulfiller<void>>>(kj::mv(news.fulfiller));
      co_await timer.afterDelay(intervalMs * kj::MILLISECONDS).exclusiveJoin(kj::mv(news.promise));
      if (!running()) break;
      auto now = source.monotonicMs();
      // A protected writer leaves enough evidence for targeted repair,
      // even when its entire lifetime fell between two member listings.
      bool legacy = !journal || !journal->reliable();
      bool due = legacy && now - last >= limits.recheckMs && (verifyResidents || !counted);
      // Delivery fences the resident before the asynchronous refresh.
      // Its notice may already be consumed when that read fails.
      if (!due && now - lastRetry >= limits.recheckMs &&
          (!availability.failedRefreshes().empty() || catalog.unavailable())) {
        lastRetry = now;
        tasks.add(catalog.retryFailed(availability.failedRefreshes()));
      }
      if (due) verifyResidents = false;
      if (!unread() && !due && !(journal && journal->due(now))) continue;
      if (!polling) {
        if (due) lastRetry = last = now;
        background.add(poll(maxEntries, true, due));
      } else if (due && !checkingResidents) {
        background.add(checkResidents());
      }
    }
  }

  kj::Promise<void> checkResidents() {
    checkingResidents = true;
    KJ_DEFER(checkingResidents = false);
    co_await catalog.recheckDue();
  }

  // Startup loads default before ready. Once the driver exits even
  // already-issued loads lose permission to install a view.
  bool stopped() const {
    return bucket.stopped() || (driving && !ready) || availability.status() == AvailabilityStatus::STOPPED;
  }
  bool admitsLoad() const override { return !stopped() && ledger.admitsLoad(); }

  kj::Promise<void> deliver(state::Changes part, bool recovered = false) {
    KJ_REQUIRE(running(), "catalog stopped during poll");
    // Everything below up to the first wait runs in this turn, before the
    // node can report these changes as applied.
    part.routine = part.recheckLoaded && !recovered && !reader.reach().missed;
    part.recovered = recovered;
    auto disk = journal && journal->disk() ? journal->disk()->invalidate(part) : kj::Promise<void>(kj::READY_NOW);
    if (part.recheckLoaded && !part.routine) binding.dispatch.forgetKept();
    if (binding.dispatch.onTenantChange) {
      for (const auto& entry: part.entries) {
        for (const auto& [id, revision]: entry.revisions) binding.dispatch.onTenantChange(id);
      }
    }
    auto tickets = deliverChanges(progress, binding.dispatch, cache, batch, part);
    if (tickets) {
      batch = progress.batchVersion();
      for (auto& ticket: *tickets) assigned.insert_or_assign(ticket.tenant, ticket);
    }
    // refresh fences the catalog synchronously before its first wait.
    // Do that even when another cache stalled and this writer must retry.
    // Subsequent verification is reported by the individual ID loads.
    tasks.add(catalog.refresh(std::move(part)));
    co_await disk;
    KJ_REQUIRE(tickets.has_value(), "incomplete catalog invalidation");
    co_return;
  }

  void taskFailed(kj::Exception&& error) override {
    // No aggregate failure can identify a failed tenant or undo a
    // successful sibling refresh. The effective outcomes arrive below.
    KJ_LOG(WARNING, "catalog refresh failed", error);
  }

  uint64_t loading(const std::string& id) override {
    auto item = assigned.extract(id);
    if (!item.empty() && progress.pending(item.mapped())) return item.mapped().serial;
    return progress.begin(id).serial;
  }

  bool checking(uint64_t serial, const state::Manifest& manifest) override {
    return progress.track({manifest.tenantId, serial}, manifest);
  }

  void observed(const state::Claim& claim) override { progress.observe(claim); }
  void observed(const state::Manifest& manifest) override { progress.observe(manifest); }
  void forgotten(const std::string& host) override { progress.forgotten(host); }

  void withdrawn(const std::string& id) override {
    assets.forget(id);
    progress.withdraw(id);
    secrets.forget(id);
    runtime.evict(id);
  }

  void retired(const std::string& id, bool deleted) override {
    assets.forget(id);
    assigned.erase(id);
    auto ticket = progress.lastResidentRead(id);
    progress.evict(id);
    secrets.forget(id);
    if (!ticket) return;
    availability.refreshFinished(*ticket, RefreshOutcome::RETIRED);
    if (deleted) {
      auto work = runtime.deleted(id, dependencies.dependents(id));
      if (!work.empty()) updates(std::move(work));
    } else {
      runtime.evict(id);
    }
    dependencies.evicted(id);
  }

  Tenant accept(uint64_t serial, Tenant candidate, uint64_t checkedAt) override {
    RefreshTicket ticket{candidate->manifest.tenantId, serial};
    if (!progress.pending(ticket) || stopped()) return {};
    const auto next = checkedAt > UINT64_MAX - limits.recheckMs ? UINT64_MAX : checkedAt + limits.recheckMs;
    DeploymentProgress::Deadlines due;
    for (auto& proof: candidate->verified) due.emplace(proof.hostname, next);
    if (!progress.finish(ticket, std::move(candidate), {}, due)) {
      if (progress.resident(ticket.tenant)) availability.refreshFinished(ticket, RefreshOutcome::FAILED);
      return {};
    }
    return progress.current(ticket.tenant, checkedAt);
  }

  void installed(uint64_t serial, const Tenant& view) override {
    const auto& id = view->manifest.tenantId;
    assets.forget(id);
    auto callers = dependencies.dependents(id);
    auto previous = runtime.current(id);
    auto work = runtime.publish(view, callers);
    if (!work.empty()) {
      quotas.installed(view->manifest, previous);
      if (previous) secrets.replaced(previous->revision->view()->manifest, view->manifest);
    }
    availability.refreshFinished({id, serial}, RefreshOutcome::VERIFIED);
    if (!work.empty()) updates(std::move(work));
    if (!callers.empty()) {
      // A provider hit may be replaced before this continuation runs.
      tasks.add(kj::evalLater([this, view]() -> kj::Promise<void> {
        if (running() && catalog.isCurrent(view)) co_await dependencies.refresh(view->manifest.tenantId);
      }));
    }
  }

  void failedRead(uint64_t serial, const std::string& id) override {
    RefreshTicket ticket{id, serial};
    if (!progress.pending(ticket)) return;
    progress.finish(ticket, nullptr);
    if (progress.resident(id)) availability.refreshFinished(ticket, RefreshOutcome::FAILED);
  }
};

}  // namespace coworkerd::catalog
