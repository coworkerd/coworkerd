#pragma once

#include "uploader.h"

#include <algorithm>
#include <functional>
#include <map>
#include <optional>

namespace coworkerd::data {

// One such record per verified plan and sweep. Its cut chain stays
// immutable across pages, even as the selected merged cover advances.
struct PruningProgress {
  std::optional<bool> validChain;
  size_t cutComparisons = 0;
  // Seed once from the same complete listing as cutChain. Keep this
  // separate from the witnesses that rotate with each victim page.
  // A changed validator aborts the pass with a storage error and leaves
  // the original evidence here for the caller's report.
  std::optional<ListedObject> ownerCut;
  bool ownerCutChanged = false;
  // Store one line per candidate term, even if the capture contains
  // more terms than fit in memory. A snapshot fences every candidate
  // strictly below it, so round its term up to the next candidate.
  std::map<Term, uint64_t> snapshotEnds;
  uint64_t aboveLast = UINT64_MAX;
  void startPage(const ReplacementFiles& candidates) {
    snapshotEnds.clear();
    aboveLast = UINT64_MAX;
    for (const auto& ref : candidates) snapshotEnds.try_emplace(ref.file.term, UINT64_MAX);
  }
  void noteBoundary(const File& file) {
    if (file.kind != File::SNAPSHOT) return;
    auto at = snapshotEnds.lower_bound(file.term);
    auto& end = at == snapshotEnds.end() ? aboveLast : at->second;
    end = std::min(end, file.end);
  }
  void finishPage() {
    uint64_t limit = aboveLast;
    for (auto i = snapshotEnds.rbegin(); i != snapshotEnds.rend(); ++i) {
      limit = std::min(limit, i->second);
      i->second = limit;
    }
  }
  uint64_t snapshotLimit(Term term) const {
    auto at = snapshotEnds.upper_bound(term);
    return at == snapshotEnds.end() ? aboveLast : at->second;
  }

  // Seed from the same captured scan, keeping versions for the page's
  // witnesses. Carry forward overlapping entries, including a disengaged
  // value deferring that name. Even at zero retention a known version
  // change invalidates the proof.
  std::map<std::string, std::optional<ListedObject>> versions;
};

// One database and one continuous ownership. The uploader owns these dependencies
// and awaits one pruning operation before reusing the page cursor.
struct PruningContext {
  Database db;
  Term term;
  uint64_t retentionMs;
  UploadStore& store;
  UploadSource& source;
  const ReadRules& rules;
  bool& paused;  // set before requesting deletion, including an unresolved attempt
  bool& deleted;  // latched when the immutable facet mark is confirmed
  PruningProgress* progress = nullptr;  // omit for a single independent page
};

// For each victim page seed a fresh carry with the same verified chain
// and answered cut. Feed all captured merges and snapshots through
// ReplacementFiles::forPage, including those not selected for replay.
// A direct publication can instead supply its single cover. Require timed
// evidence for the entire range even at zero retention. Without progress
// an off-chain deletion needs the owner's cut listed in this same page.
// Discard progress on failure or completion of this sweep.
kj::Promise<void> pruneUploads(PruningContext, std::vector<ListedObject> page, CoverageState& carry);
// A single small log exceeded the page budget. Replay the same captured
// covers and their versions into each scoped query. With null progress
// only check capacity, without probes or deletes. A logical subrange is
// never used as an object name.
// False requests a narrower slice. I/O failures reject the entire pass.
using ReplayCovers = std::function<kj::Promise<bool>(CoverageState&, std::span<const ListedFile>)>;
kj::Promise<void> pruneWideLog(PruningContext, ListedFile, const CoverageState& boundaries, ReplayCovers);

// The caller serializes opening and deletion, drains admitted work and
// keeps unresolved requests closed through eviction and partner changes
// within one uninterrupted ownership. A new owner resolves them anew.
kj::Promise<void> removeFacet(PruningContext);
// A boundary can exclude a request from opening. Only the exact
// permanent mark authorizes removal of that request (§2.1).
kj::Promise<void> removeMarkedFacetIntent(PruningContext, FacetIntentKey);

// firstTerm is the term in which this process most recently acquired
// the shard. A partner change preserves it. Loss, release or restart
// ends that ownership, even if the same process acquires the shard again.
// Keep a slot per numbered database outside the evictable opener. Drop
// the decision on ownership loss. The resolver also rejects reuse of a
// leftover decision from before firstTerm.
struct FacetOwnership {
  Term firstTerm;
  std::optional<FacetIntentKey>& deletion;
};

// The opener has no uploader yet. List exact, ungrouped keys with their
// full prefixes. Each marker operation is one conditional create or probe.
class FacetOpenStore {
public:
  virtual ~FacetOpenStore() = default;
  // Synchronous access only. No slot reference is kept across a wait.
  virtual FacetOwnership facetOwnership(const Database&) = 0;
  virtual kj::Promise<ObjectListingPage> listFacetIntents(Database, std::string continuation) = 0;
  virtual kj::Promise<bool> facetDeleted(FacetKey) = 0;
  virtual kj::Promise<ObjectListingPage> list(Database, std::string continuation) = 0;
  virtual kj::Promise<CreateResult> markFacetIntent(FacetIntentKey) = 0;
  virtual kj::Promise<bool> facetIntentPresent(FacetIntentKey) = 0;
  virtual kj::Promise<CreateResult> markFacetDeleted(FacetKey) = 0;
  virtual bool leaseValid(Term) const = 0;
  virtual kj::Promise<bool> latest(Term) = 0;
  // As OpenStore::serves(). The cut that follows asks latest() itself.
  virtual kj::Promise<bool> serves(Term term) { return latest(term); }
};

// Call before choosing the first cut, including a cold size lookup (§2.1).
// A failure or DELETED keeps the number closed. MAY_CHOOSE_CUT still
// requires the normal verified open and answered cut before admission.
// Once a cut is sent, keep that decision and the exact name on retries.
enum class FacetOpening { MAY_CHOOSE_CUT, DELETED };
kj::Promise<FacetOpening> resolveFacetBeforeCut(FacetOpenStore&, Database, Term);

}  // namespace coworkerd::data
