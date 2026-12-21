#include "upload-pruning.h"

#include <kj/debug.h>

#include <algorithm>
#include <string_view>

namespace coworkerd::data {
namespace {

void checkLease(const PruningContext& s) {
  KJ_REQUIRE(s.source.leaseValid(s.term), "upload lease lost");
}

void checkWrite(const PruningContext& s) {
  KJ_REQUIRE(!s.paused && !s.deleted && s.source.cutAnswered(s.db, s.term), "inactive upload directory");
  checkLease(s);
}

bool validLinks(const std::vector<File>& chain, PruningProgress& progress) {
  const File* higher = nullptr;
  for (const auto& cut : chain) {
    ++progress.cutComparisons;
    if (cut.kind != File::CUT || (cut.previousCut && *cut.previousCut >= cut.term)) return false;
    if (higher && (higher->previousCut != cut.term || higher->start <= cut.start)) return false;
    higher = &cut;
  }
  return true;
}

bool prepare(const PruningContext& s, CoverageState& carry, PruningProgress& progress) {
  if (carry.retentionMs != s.retentionMs) {
    carry.retentionMs = s.retentionMs;
    carry.cursor.reset();
  }
  if (!progress.validChain) {
    progress.validChain = validLinks(carry.cutChain, progress);
    // Direct publications and unscoped callers supply the evidence
    // here. For reduced pages the uploader already fed the full stream.
    if (progress.snapshotEnds.empty()) {
      progress.startPage(carry.replacements);
      if (carry.snapshot) {
        progress.snapshotEnds.try_emplace(carry.snapshot->file.term, UINT64_MAX);
        progress.noteBoundary(carry.snapshot->file);
      }
      for (const auto& ref : carry.replacements) progress.noteBoundary(ref.file);
      progress.finishPage();
    }
  }
  return *progress.validChain;
}

bool permitted(const File& old, const File& cover, bool outsideChain,
    Term owner, const CoverageState& carry, PruningProgress& progress) {
  const auto& chain = carry.cutChain;
  auto position = [&](Term term) {
    return std::lower_bound(chain.begin(), chain.end(), term, [&](const File& cut, Term t) {
      ++progress.cutComparisons;
      return cut.term > t;
    });
  };
  if (old.term > owner || cover.term > owner) return false;
  if (outsideChain) {
    if (old.kind != File::CUT || cover.kind != File::CUT || old.term >= cover.term ||
        !carry.ownCut || carry.ownCut->file != cover || chain.empty() || chain.front() != cover) return false;
    // A late create can restore the missing link and its predecessors.
    // As in the reader, starts decrease strictly along the chain. An
    // earlier ancestor must leave a position for the missing link too.
    auto missing = chain.back().previousCut;
    auto start = chain.back().start;
    if (missing && old.term <= *missing && old.start < start) {
      if (old.term == *missing || start - old.start >= 2) return false;
    }
    auto linked = position(old.term);
    return linked == chain.end() || linked->term != old.term;
  }
  if (old.kind != File::SMALL_LOG && (cover.start > old.start || cover.end < old.end)) return false;
  // The lowest higher cut also has the earliest boundary. A late file on
  // the wrong side of that line cannot replace any committed page.
  auto at = position(cover.term);
  if (at != chain.begin() && std::prev(at)->start <= cover.end) return false;
  if (cover.end > progress.snapshotLimit(cover.term)) return false;
  switch (old.kind) {
    case File::SMALL_LOG:
      return cover.kind == File::MERGED_LOG || cover.kind == File::SNAPSHOT;
    case File::MERGED_LOG:
    case File::CUT:
      return cover.kind == File::SNAPSHOT;
    case File::SNAPSHOT:
      return cover.kind == File::SNAPSHOT && cover.end > old.end;
  }
  return false;
}

std::string_view validator(std::string_view tag) {
  // ListObjectsV2 returns an unquoted tag here. HEAD retains the quotes.
  if (tag.size() >= 2 && tag.front() == '"' && tag.back() == '"') return tag.substr(1, tag.size() - 2);
  return tag.starts_with("W/") ? std::string_view{} : tag;
}

bool sameVersion(const ListedObject& listed, const ListedObject& head) {
  // HTTP Last-Modified has whole seconds. Never round the listing when
  // computing age, even if this particular HEAD has lost precision.
  auto ms = listed.lastModifiedUnixMs;
  return !validator(listed.etag).empty() && validator(head.etag) == validator(listed.etag) &&
      head.lastModifiedUnixMs && (head.lastModifiedUnixMs == ms || head.lastModifiedUnixMs == ms - ms % 1000);
}

bool aged(const ListedObject& entry, uint64_t period) {
  return entry.lastModifiedUnixMs && entry.pageDateUnixMs >= entry.lastModifiedUnixMs &&
      entry.pageDateUnixMs - entry.lastModifiedUnixMs >= period;
}

enum class Evidence { PRESENT, DEFER, RESELECT };

kj::Promise<Evidence> confirmed(const PruningContext& s, PruningProgress& progress,
    ListedFile witness, bool outsideChain, CoverageState& carry) {
  FileKey replacement{s.db, witness.file};
  const auto name = key(replacement);
  const bool clockKnown = witness.lastModifiedUnixMs && witness.pageDateUnixMs >= witness.lastModifiedUnixMs;
  if (outsideChain) {
    const auto& listed = progress.ownerCut;
    if (!listed || listed->key != name || validator(listed->etag).empty()) co_return Evidence::DEFER;
    auto present = co_await s.store.probe(replacement);
    if (!present || present->key != name) co_return Evidence::DEFER;
    if (validator(present->etag) != validator(listed->etag)) {
      // The chain was proved against the captured cut. Reading this one
      // name again cannot establish the chain for a different version.
      progress.validChain = false;
      progress.ownerCutChanged = true;
      failStorage("owner cut validator changed during pruning: " + name);
    }
    co_return Evidence::PRESENT;
  }

  auto [entry, first] = progress.versions.try_emplace(name);
  auto& version = entry->second;
  bool changed = false;
  auto adopt = [&] {
    // A fresh clock can change both the age decision and the
    // contributing intervals. Rebuild the planner's index before
    // continuing from this victim. Ignore harmless Date advances
    // when the same object was already old enough.
    auto update = [&](ListedFile& ref) {
      if (ref.file == replacement.file) {
        ref.lastModifiedUnixMs = version->lastModifiedUnixMs;
        ref.pageDateUnixMs = version->pageDateUnixMs;
      }
    };
    changed = !clockKnown || witness.lastModifiedUnixMs != version->lastModifiedUnixMs;
    // A reduced query discarded alternatives based on the original
    // clocks. Only a new sweep can choose from the full set again.
    if (changed && carry.collectionPeak()) {
      version.reset();
      changed = false;
      return;
    }
    if (changed) {
      carry.cursor.reset();
      for (auto& ref : carry.replacements) update(ref);
    }
    for (auto slot : {&carry.snapshot, &carry.merged}) if (*slot) update(**slot);
  };
  auto refresh = [&]() -> kj::Promise<void> {
    version.reset();
    auto item = co_await s.store.replacement(replacement);
    if (item && item->key == name && item->lastModifiedUnixMs &&
        item->pageDateUnixMs >= item->lastModifiedUnixMs &&
        !validator(item->etag).empty()) {
      version = std::move(item);
      adopt();
    }
  };
  if (first || (version && !aged(*version, 0))) co_await refresh();
  else if (version && !clockKnown) adopt();
  if (changed) co_return Evidence::RESELECT;
  if (!version || !aged(*version, s.retentionMs)) co_return Evidence::DEFER;
  auto present = co_await s.store.probe(replacement);
  if (!present || present->key != name) {
    version.reset();
    co_return Evidence::DEFER;
  }
  // HEAD cannot distinguish two equal validators within one second.
  // At the expiry edge even a 1 ms shift might matter. Require a fresh
  // exact listing for that deletion unless the whole second is old enough.
  const auto floor = version->lastModifiedUnixMs - version->lastModifiedUnixMs % 1000;
  bool ambiguous = present->lastModifiedUnixMs == floor &&
      version->pageDateUnixMs - floor - s.retentionMs < 999;
  const bool same = sameVersion(*version, *present);
  if (!same && !s.retentionMs) {
    // A zero period still requires a verified replacement. Leave this
    // name deferred for the sweep and collect its new version next time.
    version.reset();
    co_return Evidence::DEFER;
  }
  if (ambiguous || !same) {
    // A different object cannot inherit this one's age. A second change
    // during the exact listing defers the name rather than looping.
    co_await refresh();
    if (!version || !sameVersion(*version, *present)) {
      version.reset();
      co_return Evidence::DEFER;
    }
  }
  if (changed) co_return Evidence::RESELECT;
  co_return aged(*version, s.retentionMs) ? Evidence::PRESENT : Evidence::DEFER;
}

// Validate the entire proof before any I/O. Ordered intervals must extend
// the inclusive prefix without gaps. Only small logs can combine covers.
kj::Promise<Evidence> checkProof(const PruningContext& s, PruningProgress& progress,
    Covered& pair, CoverageState& carry) {
  if (pair.range == Retention::KEPT) co_return Evidence::DEFER;
  const auto& old = pair.obsolete;
  auto& proof = pair.contributors;
  if (proof.empty() || (old.kind != File::SMALL_LOG && proof.size() != 1)) co_return Evidence::DEFER;
  std::sort(proof.begin(), proof.end(), [](const auto& a, const auto& b) {
    if (a.file.start != b.file.start) return a.file.start < b.file.start;
    return a.file.end < b.file.end;
  });
  uint64_t through = old.start - 1;
  for (const auto& witness : proof) {
    const auto& file = witness.file;
    if (!permitted(old, file, pair.outsideChain, s.term, carry, progress)) co_return Evidence::DEFER;
    if (old.kind == File::SMALL_LOG) {
      if (through < old.end && file.start > through + 1) co_return Evidence::DEFER;
      through = std::max(through, file.end);
    }
  }
  if (old.kind == File::SMALL_LOG && through < old.end) co_return Evidence::DEFER;
  for (const auto& witness : proof) {
    auto result = co_await confirmed(s, progress, witness, pair.outsideChain, carry);
    if (result != Evidence::PRESENT) co_return result;
  }
  // An unknown range may have prompted a refresh. Only a new
  // whole-range decision can authorize deletion, never the endpoint.
  co_return pair.range == Retention::EXPIRED ? Evidence::PRESENT : Evidence::DEFER;
}

template <class Store, class Key, class Create, class Probe>
kj::Promise<void> ensureMarker(Store& store, Key marker, Create create, Probe probe) {
  bool uncertain = false;
  try {
    auto result = co_await (store.*create)(marker);
    if (result.created) co_return;
  } catch (const kj::Exception& error) {
    if (!isWriteOutcomeUnknown(error)) throw;
    uncertain = true;
  }
  try {
    bool confirmed = co_await (store.*probe)(marker);
    requireStorage(confirmed, "facet marker not confirmed");
  } catch (kj::Exception& error) {
    // A negative or failed probe can precede the delayed PUT.
    if (uncertain) markWriteOutcomeUnknown(error);
    throw;
  }
}

// The deleting owner and a successor finishing an unresolved request
// use exactly the same write order. Neither needs a cut on this number.
template <class Store, class Authority>
kj::Promise<void> sealFacet(Store& store, Authority& authority, const Database& db, Term term) {
  KJ_REQUIRE(authority.leaseValid(term), "facet lease lost");
  co_await ensureMarker(store, FacetIntentKey{db, term}, &Store::markFacetIntent, &Store::facetIntentPresent);
  bool current = co_await authority.latest(term);
  KJ_REQUIRE(current && authority.leaseValid(term), "facet owner is no longer current");
  co_await ensureMarker(store, FacetKey{db, true}, &Store::markFacetDeleted, &Store::facetDeleted);
}

}  // namespace

kj::Promise<FacetOpening> resolveFacetBeforeCut(FacetOpenStore& store, Database db, Term term) {
  KJ_REQUIRE(db.number, "expected a numbered facet");
  const auto prefix = facetIntentPrefix(db);
  auto check = [&] { KJ_REQUIRE(store.leaseValid(term), "facet lease lost"); };
  auto deletion = [&]() -> std::optional<FacetIntentKey>& {
    auto [firstTerm, slot] = store.facetOwnership(db);
    KJ_REQUIRE(validTerm(firstTerm) && firstTerm <= term,
        "invalid start of shard ownership");
    KJ_REQUIRE(!slot || (slot->database == db && slot->term <= term), "unrelated deletion decision");
    // A different owner can have admitted writes while we were away.
    // Only decisions from this uninterrupted ownership still bind us.
    if (slot && slot->term < firstTerm) slot.reset();
    return slot;
  };
  check();
  // A previous attempt can still create its request after an empty
  // probe. A newly visible older cut cannot reverse that decision.
  if (deletion()) {
    if (!(co_await store.facetDeleted({db, true}))) {
      co_await sealFacet(store, store, db, term);
    }
    check();
    co_return FacetOpening::DELETED;
  }
  // A higher boundary excludes all requests below it. Retaining only
  // the greatest request therefore suffices, across any number of pages.
  std::optional<Term> requested;
  ListingProgress requests;
  std::string token;
  do {
    auto page = co_await store.listFacetIntents(db, token);
    check();
    requests.advance(page.nextToken);
    requireStorage(page.commonPrefixes.empty(), "grouped facet requests");
    for (const auto& item : page.objects) {
      requireStorage(item.key.starts_with(prefix), "unexpected facet request prefix");
      auto parsed = parseKey(item.key);
      auto request = parsed ? std::get_if<FacetIntentKey>(&*parsed) : nullptr;
      if (!request) continue;
      requireStorage(request->database == db, "unexpected facet request");
      KJ_REQUIRE(request->term <= term, "later facet owner");
      if (!requested || *requested < request->term) requested = request->term;
    }
    token = std::move(page.nextToken);
  } while (!token.empty());
  bool deleted = co_await store.facetDeleted({db, true});
  check();
  if (deleted) co_return FacetOpening::DELETED;

  if (requested) {
    // Only a boundary already in this directory counts. A snapshot
    // survives removal of the cut it covered. Never propose a new cut
    // and then use that proposal to exclude the request being decided.
    const auto directory = databasePrefix(db);
    ListingProgress files;
    bool excluded = false;
    do {
      auto page = co_await store.list(db, token);
      check();
      files.advance(page.nextToken);
      requireStorage(page.commonPrefixes.empty(), "grouped facet directory");
      for (const auto& item : page.objects) {
        requireStorage(item.key.starts_with(directory), "unexpected facet directory");
        auto file = parseFileName(std::string_view(item.key).substr(directory.size()));
        if (!file) continue;
        KJ_REQUIRE(file->term <= term, "later facet owner");
        if ((file->kind == File::CUT || file->kind == File::SNAPSHOT) &&
            file->term > *requested) excluded = true;
      }
      token = std::move(page.nextToken);
    } while (!token.empty());
    if (!excluded) {
      deletion() = FacetIntentKey{db, term};
      co_await sealFacet(store, store, db, term);
      check();
      co_return FacetOpening::DELETED;
    }
  }
  bool current = co_await store.latest(term);
  check();
  KJ_REQUIRE(current, "facet owner is no longer current");
  co_return FacetOpening::MAY_CHOOSE_CUT;
}

kj::Promise<void> removeMarkedFacetIntent(PruningContext s, FacetIntentKey intent) {
  KJ_REQUIRE(s.db.number && s.db == intent.database && intent.term <= s.term,
      "request outside this facet or term");
  checkLease(s);
  if (!(co_await s.store.facetDeleted({s.db, true}))) co_return;
  bool current = co_await s.source.latest(s.term);
  KJ_REQUIRE(current, "facet owner is no longer current");
  checkLease(s);
  co_await s.store.removeFacetIntent(intent);
}

kj::Promise<void> removeFacet(PruningContext s) {
  KJ_REQUIRE(s.db.number != 0, "cannot delete the object's own database");
  s.paused = true;
  if (!s.deleted) co_await sealFacet(s.store, s.source, s.db, s.term);
  s.deleted = true;

  // The immutable mark covers even unknown names. The registration and
  // mark are outside this exact database prefix and survive every sweep.
  const auto prefix = databasePrefix(s.db);
  std::string token;
  ListingProgress listing;
  do {
    checkLease(s);
    auto page = co_await s.store.list(s.db, token);
    listing.advance(page.nextToken);
    for (auto& item : page.objects) {
      requireStorage(item.key.starts_with(prefix), "object outside deleted facet");
      bool current = co_await s.source.latest(s.term);
      KJ_REQUIRE(current, "facet owner is no longer current");
      checkLease(s);
      co_await s.store.removeFacetObject(s.db, std::move(item.key));
    }
    token = std::move(page.nextToken);
  } while (!token.empty());
}

// Proofs can exceed the planning budget in aggregate. Report each slice
// under the original file name, never a synthetic subrange.
static void reportProof(const PruningContext& s, File victim, const Covered& proof) {
  auto& mode = s.source.cleanup;
  if (!mode.recordOnly || !mode.prune) return;
  for (const auto& cover : proof.contributors) mode.prune({s.db, victim}, &cover.file);
}

static kj::Promise<void> removeCovered(const PruningContext& s, FileKey victim) {
  checkWrite(s);
  auto& mode = s.source.cleanup;
  if (mode.recordOnly) {
    s.store.previewRemoval(victim.file);
    if (mode.prune) {
      mode.prune(victim, nullptr);
      mode.reported->files.insert(fileName(victim.file));
    }
    co_return;
  }
  co_await s.store.remove(victim);
}

kj::Promise<void> pruneWideLog(PruningContext s, ListedFile victim, const CoverageState& boundaries,
    ReplayCovers replay) {
  checkWrite(s);
  KJ_REQUIRE(victim.file.kind == File::SMALL_LOG, "only small logs can combine covers");
  if (s.source.cleanup.reportedFile(victim.file)) co_return;
  CoverageState::Slices parts(victim);
  while (!parts.page().empty()) {
    const auto page = parts.page();
    CoverageState carry = boundaries;
    carry.retentionMs = s.retentionMs;
    std::vector<Covered> proofs;
    bool fits = co_await replay(carry, page);
    if (fits) {
      try {
        proofs = s.rules.coveredFiles(page, s.term, carry);
      } catch (const std::length_error&) {
        fits = false;
      }
    }
    if (!fits) {
      if (page.front().file.start == page.front().file.end)
        kj::throwFatalException(storageFailure(kj::Exception::Type::OVERLOADED,
            kj::str("upload evidence exceeds single-position capacity")));
      parts.split();
      continue;
    }
    if (s.progress) {
      if (!prepare(s, carry, *s.progress) || proofs.size() != 1 ||
          proofs.front().obsolete != page.front().file) co_return;
      // A refreshed or missing witness defers this whole file. Never
      // keep an earlier slice while switching to a new capture.
      auto evidence = co_await checkProof(s, *s.progress, proofs.front(), carry);
      if (evidence != Evidence::PRESENT) co_return;
      reportProof(s, victim.file, proofs.front());
    }
    parts.accept(proofs);
  }
  auto decision = parts.finish();
  if (!s.progress || decision.range != Retention::EXPIRED || decision.obsolete != victim.file) co_return;
  if (!(co_await s.source.latest(s.term))) co_return;
  co_await removeCovered(s, {s.db, victim.file});
}

kj::Promise<void> pruneUploads(PruningContext s, std::vector<ListedObject> page, CoverageState& carry) {
  checkWrite(s);
  PruningProgress single;
  auto& progress = s.progress ? *s.progress : single;
  if (!prepare(s, carry, progress)) co_return;
  std::vector<ListedFile> names;
  for (const auto& item : page) {
    auto parsed = parseKey(item.key);
    auto file = parsed ? std::get_if<FileKey>(&*parsed) : nullptr;
    if (!file || file->database != s.db) continue;
    names.push_back({file->file, item.lastModifiedUnixMs, item.pageDateUnixMs});
    if (!s.progress && carry.ownCut && file->file == carry.ownCut->file) single.ownerCut = item;
    if (file->file.kind == File::SNAPSHOT || file->file.kind == File::MERGED_LOG) {
      auto it = progress.versions.find(item.key);
      if (it != progress.versions.end() && it->second &&
          (it->second->lastModifiedUnixMs != item.lastModifiedUnixMs ||
           validator(it->second->etag) != validator(item.etag))) {
        progress.versions.erase(it);  // require an exact listing before reuse
      } else if (it == progress.versions.end() && item.lastModifiedUnixMs && item.pageDateUnixMs &&
          !validator(item.etag).empty()) {
        progress.versions.emplace(item.key, item);
      }
    }
  }
  std::span<const ListedFile> remaining = names;
  size_t reselections = 0;
  for (;;) {
    auto candidates = s.rules.coveredFiles(remaining, s.term, carry);
    KJ_REQUIRE(candidates.size() <= remaining.size(), "too many pruning candidates");
    bool restart = false;
    for (auto& pair : candidates) {
      if (s.source.cleanup.reportedFile(pair.obsolete)) continue;
      auto evidence = co_await checkProof(s, progress, pair, carry);
      if (evidence == Evidence::DEFER) continue;
      if (evidence == Evidence::RESELECT) {
        // Never replay a DELETE. Retry from this victim in directory
        // order, at most once per listed replacement under churning I/O.
        if (++reselections > carry.replacements.size() +
            carry.snapshot.has_value() + carry.merged.has_value()) co_return;
        auto it = std::find_if(remaining.begin(), remaining.end(),
            [&](auto& entry) { return entry.file == pair.obsolete; });
        KJ_REQUIRE(it != remaining.end(), "unknown pruning candidate");
        remaining = remaining.subspan(it - remaining.begin());
        restart = true;
        break;
      }
      if (!(co_await s.source.latest(s.term))) co_return;
      reportProof(s, pair.obsolete, pair);
      co_await removeCovered(s, {s.db, pair.obsolete});
    }
    if (!restart) co_return;
  }
}

}  // namespace coworkerd::data
