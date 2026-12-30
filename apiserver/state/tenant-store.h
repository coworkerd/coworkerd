#pragma once

#include "state/change-list.h"
#include "state/hostname-claims.h"
#include "state/manifest.h"
#include "state/namespaces.h"
#include "state/tenant-ids.h"

#include <kj/async.h>

#include <cstdint>
#include <functional>
#include <memory>
#include <map>
#include <optional>
#include <string>
#include <variant>
#include <vector>

// docs/bucket-format.md §§2–6, 7.1, 9, 13. Read a single tenant per request.
// Administration lists tenant ids by page. No global index or mirror.
namespace coworkerd::control {

struct TenantPage {
  std::vector<std::string> tenantIds;
  std::string continuation;
};
struct Revision {
  state::Manifest manifest;
  std::vector<state::CodeObject> content;
  // For each new mapping, use a distinct, syntactically valid placeholder
  // id here and in the manifest. TenantStore draws the actual id and
  // records the creation time. Do not register a placeholder.
  std::vector<state::NamespaceRegistration> registrations;
  std::vector<state::Claim> claims;
  state::Change change;
};
using Edit = std::function<Revision(const state::Manifest&)>;
// nullopt accepts the current base without any publication. Returning a
// Revision still requests a write, even if its manifest equals the base.
using ConditionalEdit = std::function<std::optional<Revision>(const state::Manifest&)>;
struct StoredCode {
  state::CodeObject content;
  uint64_t ageMs;  // store clock, from the very read that supplied content
};
struct StoredManifest {
  state::Manifest manifest;
  std::string bytes, etag;
};
struct CreatedRevision {
  bool created;
  std::string etag;
  // A bare false can follow a lost PUT reply and a read-back of
  // different bytes. Set only for a direct rejection because the key
  // exists, with no earlier unresolved PUT in that call. Never set both
  // flags. Even a direct rejection cannot settle a pending retry.
  bool definitelyRejected = false;
};
struct Publication {
  Revision revision;
  state::ChangeKey changeKey;
  std::string bytes;  // exact create body, including revision.manifest.computation
  // Relative to the base revision, including reused objects not uploaded
  // by this request. Own the bytes and ids needed for step 3 across awaits.
  std::vector<state::NamespaceRegistration> addedRegistrations;
  bool confirmed = false;
  // In process only. Keep the correction's own proposal and publication
  // position across interruptions without replacing the original attempt.
  struct Correction;
  std::shared_ptr<Correction> correction;
  // The failed edit can be retired once its correction has published or
  // a newer revision has already removed, replaced or retired the mapping.
  bool correctionSettled = false;
  // Stable across rotation of the change list while a PUT is unresolved.
  std::string originalWriter;
};
struct LateRevision {
  // Outcome uncertain. The caller must read the current tenant state
  // again before deciding how to proceed. Never recompute this edit.
  state::ManifestKey key;
};
using CommitResult = std::variant<state::Manifest, LateRevision>;
struct MaintenanceEntry {
  state::Key key;
  uint64_t ageMs;  // measured on the store clock
};
struct MaintenancePage {
  std::vector<MaintenanceEntry> entries;
  std::string continuation;
};

class TenantStorage {
public:
  // read() gets the full configured manifest read
  // budget (default 8 MiB) per object. An exact fit is valid. Only if
  // that object exceeds the limit, stop and attach this detail with
  // an empty payload. Never forward it from another operation or attach
  // it to transport or decoding failures. This says nothing about which
  // revision is latest, or whether a conditional create succeeded.
  static constexpr kj::Exception::DetailTypeId OVERSIZED_CANDIDATE_DETAIL = 0x636f776b2d63616eull;

  virtual ~TenantStorage() = default;
  // The control loop retains the last refused counter for administrator status.
  std::string exhaustedCounter;
  // The same per-object bound used by read(). The tenant mark and
  // subsequent purge releases must fit it even if the write limit fell.
  virtual uint64_t manifestReadBudget() const = 0;
  // Refuse incompatible rewrites and multiple writers without reliable
  // conditional creation. Fakes may change features between attempts.
  virtual kj::Promise<void> checkWriter() = 0;
  virtual state::ComputationId randomComputation() = 0;
  virtual kj::Promise<bool> registered(std::string tenantId) = 0;
  virtual kj::Promise<bool> deleted(std::string tenantId) = 0;
  virtual kj::Promise<std::optional<StoredManifest>> read(state::ManifestKey) = 0;
  // Start strictly after this revision (zero for the entire directory).
  // Continue with the returned token when the listing spans pages.
  virtual kj::Promise<ObjectListingPage> listRevisions(std::string tenantId, uint64_t after,
      std::string continuation) = 0;
  virtual kj::Promise<TenantPage> list(std::string continuation, uint32_t limit) = 0;
  // One configured minimum age for both commit preparation and sweeping of
  // registrations. Missing age metadata fails fetch.
  virtual uint64_t sweepAgeMs() const = 0;
  // Read the store age of this exact key, including new registrations.
  // Only absence gives nullopt. Missing clock evidence fails the operation.
  virtual kj::Promise<std::optional<uint64_t>> ageMs(state::Key) = 0;
  // Bound elapsed local time during preparation, never the age of an object.
  virtual uint64_t monotonicMs() const = 0;
  // The caller has checked the writer. Commit checks it again.
  virtual kj::Promise<void> upload(state::CodeObject) = 0;
  // The length of every definition, directory, module and file of a tenant, by key.
  virtual kj::Promise<std::map<std::string, uint64_t>> contentLengths(std::string tenantId) = 0;
  virtual kj::Promise<std::optional<StoredCode>> fetch(state::CodeKey) = 0;
  // Validate quotas and return the complete deterministic encoding, writer
  // identity included. Check the actual stored bytes after an ambiguous PUT.
  // The default uses the same complete manifest and typed quota errors as the tool.
  virtual std::string encode(const state::Manifest&, state::ManifestLimits) const;
  // A storage failure without isWriteOutcomeUnknown means this call
  // could not commit. Mark ambiguous dispatches, including a lost reply.
  // Such a failure on a retry cannot settle an earlier dispatch.
  virtual kj::Promise<void> settled(std::string fact) { return kj::READY_NOW; }
  virtual kj::Promise<CreatedRevision> createRevision(state::ManifestKey, std::string bytes) = 0;
};

// Checks the writer once, lists the tenant's content once and uploads what is
// missing or has another length.
kj::Promise<void> uploadMissing(TenantStorage&, const std::string& tenantId, const std::vector<state::CodeObject>&);

// T8M adds these operations to the store reads used by T8. The request
// path needs no maintenance implementation or reporting callbacks.
class TenantMaintenanceStorage {
public:
  virtual ~TenantMaintenanceStorage() = default;
  virtual uint64_t sweepWindowMs() const = 0;
  virtual kj::Promise<MaintenancePage> scan(std::string tenantId, std::string continuation, uint32_t limit) = 0;
  // Separate liveness tests. Resolve the latest manifest by §5 and walk
  // its complete content graph. Check registrations across all retained
  // revisions and check the data prefix separately. Fail on uncertainty.
  virtual kj::Promise<bool> latestReferences(state::CodeKey) = 0;
  virtual kj::Promise<bool> retainedReferences(std::string namespaceId) = 0;
  virtual kj::Promise<bool> dataEmpty(std::string namespaceId) = 0;
  virtual void reportMissing(std::string tenantId, std::string worker, std::string version,
      state::CodeKey missing) = 0;
  virtual void reportDeleted(std::string tenantId, std::string namespaceId) = 0;
  // The object exists but is old and outside the latest content graph.
  // Pass its tenant, kind and digest together, with the observed store age.
  // Reporting never schedules a delete, even when a report is retried.
  virtual void reportUnreferenced(state::CodeKey key, uint64_t ageMs) = 0;
  // Only a numbered manifest revision can be pruned. No content DELETE
  // is allowed. One request, including on a lost answer.
  virtual kj::Promise<void> removeRevision(std::string tenantId, uint64_t revision) = 0;
};

class TenantStore {
public:
  TenantStore(TenantStorage&, state::NamespaceStore&, state::ClaimStore&, state::ChangeStore&,
      state::ChangeKey nextChange, state::ManifestLimits, const state::ContentGraph&);
  ~TenantStore();
  // Check registration and deletion. List from the start, read the
  // largest revision and repeat from there until the listing after
  // a read finds no successor. Check the deleted mark again
  // after the final listing, even if empty. Only a proven miss is absent.
  kj::Promise<std::optional<state::Manifest>> read(std::string tenantId);

  // Check every namespace's tenant and verify the full content graph.
  // Compare with the base revision. Upload what the bucket lacks. Before
  // dispatch, replace new registrations older than half the sweep age with
  // fresh random ids throughout the proposal (§6.1).
  // Revalidate preparation if half the age elapses before dispatch.
  // Each new namespace id belongs to one proposed revision. Read the base
  // before registering it. If a different base still requires introduction,
  // allocate a fresh id even when the previous registration is young.
  //
  // An Edit may mark namespaces deleting, but never release them or
  // announce their deletion. Only a new restore needs a live source.
  // Preserve an existing reservation's intent and destination.
  //
  // Draw 128 fresh bits per computation, including after a proven conflict.
  // The caller retains attempt for one logical edit across awaits. Preserve
  // the exact bytes from dispatch. Resolve an uncertain create by reading
  // back all bytes or resending those bytes. If a retry finds the revision
  // taken, read it back. The first create may have succeeded. Absence or an
  // inconclusive read leaves the attempt unresolved. Never change ids or
  // rerun Edit on an unresolved attempt.
  // After a successful create or read-back (even of different bytes),
  // list strictly after the attempted revision, including revision 1,
  // to the end or the second successor. Then check the permanent tenant
  // deletion mark. If present, fail without further publication.
  // Two successors mean LateRevision (outcome uncertain). The caller
  // must read the current state again. Do not rerun Edit, delete the
  // revision or proceed to step 3. With at most one successor, our bytes
  // confirm the edit. Only then do different bytes prove a conflict that
  // allows recomputation against a fresh read.
  //
  // Record confirmation before step 3. Resume only unfinished work in this
  // process. Recheck every added registration. For a missing, mismatched or
  // marked registration, remove only the
  // mapping still naming that id in a fresh revision and fail the request.
  // Recheck the id and deletion state on each attempt. Preserve concurrent
  // changes. If deletion is underway, leave the mapping to §9 step 5,
  // which releases the name and quota after purge. An uncertain read
  // permits neither removal nor success. After verification, finish the
  // claims and append the change entry before reporting
  // success.
  // Compute edits without side effects. The input may contain pending
  // hostname pairs. Tenant deletion withdraws them directly. Otherwise
  // repair them and recompute the edit from a fresh read.
  // The change list cannot deduplicate arbitrary edits.
  kj::Promise<CommitResult> commit(std::string tenantId, ConditionalEdit, std::optional<Publication>& attempt);
  // For NamespaceStore::removeFromManifest only after §9 step 4 has
  // purged data and aborted unfinished uploads. The caller owns that
  // proof. A deletion mark alone is insufficient. Release just this id
  // while the entry or its tenant is deleting. Keep attempt for retries
  // of this release only.
  kj::Promise<CommitResult> removeAfterPurge(state::NamespaceRegistration completed,
      std::optional<Publication>& attempt);
  kj::Promise<TenantPage> list(std::string continuation, uint32_t limit);

private:
  // A live restore receipt can outlast the writer that committed it.
  // Publish it through this writer's sequence without another edit.
  friend class BucketRestore;
  template <typename> friend class BucketNamespaces;
  kj::Promise<void> publishReceipt(const state::Manifest&, state::Change&, state::ChangeKey&);
  // §6.2 is also called from the ordinary writer's repair pass. Only
  // its exact pair operation may bypass that pass, never a general Edit.
  template <typename> friend class BucketClaims;
  struct PairChange {
    std::optional<state::Claim> before, after;
  };
  kj::Promise<std::variant<bool, LateRevision>> changePair(
      const PairChange&, std::optional<Publication>& attempt);
  state::ChangeStore& claimLog(TenantStorage&, state::ClaimStore&) const;
  struct State;
  std::unique_ptr<State> state;
};

class RevisionPrune;

// Implemented in tenant-maintenance.c++ (T8M) with its own private state.
// Neither module needs to link the other in order to test its operations.
class TenantMaintenance {
public:
  TenantMaintenance(TenantStorage&, TenantMaintenanceStorage&, state::NamespaceStore&,
      const state::ContentGraph&);
  ~TenantMaintenance();
  // Keep at least the latest two. Remove all older revisions, including
  // late creates below the retained range, one at a time in ascending order.
  // Confirm the preceding one is gone before the next delete. No unordered
  // batch and no writer-side cleanup after failed confirmation.
  kj::Promise<void> prune(std::string tenantId, uint64_t keep);
  // One listing page and at most limit removals. True ends the pass.
  kj::Promise<bool> prunePage(RevisionPrune&, uint32_t limit);
  // Report missing objects by version and invalid registration references
  // each round. Report old unreferenced content without deleting it (§6.1).
  // Observe the orphan registration first, then read the tenant's current
  // revision. Wait for a revision strictly later than that reading. A
  // permanent tenant deletion mark substitutes for this advancement even
  // without a manifest. In both cases check age (older than sweepAgeMs),
  // empty data prefix and no retained reference, in order.
  // Measure from the start of the age check using monotonicMs. If outside
  // sweepWindowMs restart this candidate. Send the mark once and follow §9.
  // A driver can isolate the publication stream for each candidate while
  // keeping the observations of other registrations in this job.
  using OrphanRunner = std::function<kj::Promise<bool>(std::string, state::OrphanSweep&,
      state::OrphanChecks&, uint64_t ageMs, uint64_t windowMs)>;
  kj::Promise<std::string> sweep(std::string tenantId, std::string continuation, uint32_t limit,
      OrphanRunner run = {});
  // Release the pass graph and guard independently of orphan evidence.
  void endSweep(const std::string& tenantId);
  size_t openSweeps() const;
  // A driver can admit one registration from the same listing at a
  // time, keeping a slow page from consuming the whole step budget.
  kj::Promise<void> sweepRegistration(std::string tenantId, std::string namespaceId, OrphanRunner);
  // Reconciliation never owns more ids than the observation table.
  // Retry one exact read per step. False means another read is due.
  bool noteInterruption(const std::string& namespaceId);
  std::vector<std::string> interruptedOrphans() const;
  kj::Promise<bool> reconcileOrphan(std::string namespaceId);

private:
  struct State;
  std::unique_ptr<State> state;
};

}  // namespace coworkerd::control
