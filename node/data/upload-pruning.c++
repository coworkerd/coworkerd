#include "upload-pruning.h"

#include <kj/debug.h>

#include <algorithm>
#include <string_view>

namespace coworkerd::data {
namespace {

void checkLease(const PruningContext& s) {
  KJ_REQUIRE(s.source.leaseValid(s.term), "upload lease lost");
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

bool aged(const ListedFile& entry, uint64_t period) {
  return entry.lastModifiedUnixMs && entry.pageDateUnixMs >= entry.lastModifiedUnixMs &&
      entry.pageDateUnixMs - entry.lastModifiedUnixMs >= period;
}

// Ordered intervals must extend the inclusive prefix without gaps. Only small
// logs can combine covers. Each one counts under the listing's own clock.
bool proved(const PruningContext& s, PruningProgress& progress, Covered& pair, const CoverageState& carry) {
  if (pair.range != Retention::EXPIRED) return false;
  const auto& old = pair.obsolete;
  auto& proof = pair.contributors;
  if (proof.empty() || (old.kind != File::SMALL_LOG && proof.size() != 1)) return false;
  std::sort(proof.begin(), proof.end(), [](const auto& a, const auto& b) {
    if (a.file.start != b.file.start) return a.file.start < b.file.start;
    return a.file.end < b.file.end;
  });
  uint64_t through = old.start - 1;
  for (const auto& witness : proof) {
    const auto& file = witness.file;
    if (file == old || !permitted(old, file, pair.outsideChain, s.term, carry, progress)) return false;
    if (!pair.outsideChain && !aged(witness, s.retentionMs)) return false;
    if (old.kind == File::SMALL_LOG) {
      if (through < old.end && file.start > through + 1) return false;
      through = std::max(through, file.end);
    }
  }
  return old.kind != File::SMALL_LOG || through >= old.end;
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
  bool current = co_await store.serves(term);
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

kj::Promise<bool> coveredWideLog(PruningContext s, ListedFile victim, const CoverageState& boundaries,
    ReplayCovers replay) {
  KJ_REQUIRE(victim.file.kind == File::SMALL_LOG, "only small logs can combine covers");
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
    if (s.progress && (!prepare(s, carry, *s.progress) || proofs.size() != 1 ||
        proofs.front().obsolete != page.front().file || !proved(s, *s.progress, proofs.front(), carry))) {
      co_return false;
    }
    parts.accept(proofs);
  }
  auto decision = parts.finish();
  co_return s.progress && decision.range == Retention::EXPIRED && decision.obsolete == victim.file;
}

std::vector<File> coveredVictims(const PruningContext& s, std::span<const ListedFile> page, CoverageState& carry) {
  PruningProgress single;
  auto& progress = s.progress ? *s.progress : single;
  if (!prepare(s, carry, progress)) return {};
  auto candidates = s.rules.coveredFiles(page, s.term, carry);
  KJ_REQUIRE(candidates.size() <= page.size(), "too many pruning candidates");
  std::vector<File> result;
  for (auto& pair : candidates) {
    if (proved(s, progress, pair, carry)) result.push_back(pair.obsolete);
  }
  return result;
}

}  // namespace coworkerd::data
