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

bool permitted(const Covered& pair, Term owner, const CoverageState& carry, PruningProgress& progress) {
  const auto& old = pair.obsolete;
  const auto& cover = pair.replacement.file;
  const auto& chain = carry.cutChain;
  auto position = [&](Term term) {
    return std::lower_bound(chain.begin(), chain.end(), term, [&](const File& cut, Term t) {
      ++progress.cutComparisons;
      return cut.term > t;
    });
  };
  if (old.term > owner || cover.term > owner) return false;
  if (pair.outsideChain) {
    if (old.kind != File::CUT || cover.kind != File::CUT || old.term >= cover.term ||
        !carry.ownCut || carry.ownCut->file != cover || chain.empty() || chain.front() != cover) return false;
    // Replayed creates can restore the missing link AND its predecessors
    // between pages. Absence from this plan proves nothing below that gap.
    auto missing = chain.back().previousCut;
    if (missing && old.term <= *missing) return false;
    auto linked = position(old.term);
    return linked == chain.end() || linked->term != old.term;
  }
  if (cover.start > old.start || cover.end < old.end) return false;
  // The lowest higher cut also has the earliest boundary. A late file on
  // the wrong side of that line cannot replace any committed page.
  auto at = position(cover.term);
  if (at != chain.begin() && std::prev(at)->start <= cover.end) return false;
  if (carry.snapshot && carry.snapshot->file.term > cover.term &&
      carry.snapshot->file.end < cover.end) return false;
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

kj::Promise<bool> confirmed(const PruningContext& s, PruningProgress& progress,
    const Covered& pair, CoverageState& carry) {
  FileKey replacement{s.db, pair.replacement.file};
  const auto name = key(replacement);
  if (!s.retentionMs || pair.outsideChain) {
    auto present = co_await s.store.probe(replacement);
    co_return present && present->key == name;
  }

  auto [entry, first] = progress.versions.try_emplace(name);
  auto& version = entry->second;
  auto refresh = [&]() -> kj::Promise<void> {
    version.reset();
    auto item = co_await s.store.replacement(replacement);
    if (item && item->key == name && item->lastModifiedUnixMs && item->pageDateUnixMs &&
        !validator(item->etag).empty()) {
      version = std::move(item);
      for (auto slot : {&carry.snapshot, &carry.merged}) {
        if (*slot && (*slot)->file == replacement.file) {
          (*slot)->lastModifiedUnixMs = version->lastModifiedUnixMs;
          (*slot)->pageDateUnixMs = version->pageDateUnixMs;
        }
      }
    }
  };
  if (first) co_await refresh();
  if (!version || !aged(*version, s.retentionMs)) co_return false;
  auto present = co_await s.store.probe(replacement);
  if (!present || present->key != name) {
    version.reset();
    co_return false;
  }
  if (!sameVersion(*version, *present)) {
    // A different object cannot inherit this one's age. A second change
    // during the exact listing defers the name rather than looping.
    co_await refresh();
    if (!version || !sameVersion(*version, *present)) {
      version.reset();
      co_return false;
    }
  }
  co_return aged(*version, s.retentionMs);
}

template <class Key, class Create, class Probe>
kj::Promise<void> ensureMarker(const PruningContext& s, Key marker, Create create, Probe probe) {
  checkLease(s);
  bool uncertain = false;
  try {
    auto result = co_await (s.store.*create)(marker);
    if (result.created) co_return;
  } catch (const kj::Exception& error) {
    if (!isWriteOutcomeUnknown(error)) throw;
    uncertain = true;
  }
  try {
    bool confirmed = co_await (s.store.*probe)(marker);
    requireStorage(confirmed, "facet marker not confirmed");
  } catch (kj::Exception& error) {
    // A negative or failed probe can precede the delayed PUT.
    if (uncertain) markWriteOutcomeUnknown(error);
    throw;
  }
}

}  // namespace

kj::Promise<void> removeExcludedFacetIntent(PruningContext s, FacetIntentKey intent, File boundary) {
  KJ_REQUIRE(s.db.number && s.db == intent.database && boundary.term > intent.term &&
      boundary.term <= s.term && (boundary.kind == File::CUT || boundary.kind == File::SNAPSHOT),
      "missing higher-term deletion boundary");
  checkLease(s);
  FileKey proof{s.db, boundary};
  auto present = co_await s.store.probe(proof);
  requireStorage(present && present->key == key(proof), "facet boundary not confirmed");
  bool current = co_await s.source.latest(s.term);
  KJ_REQUIRE(current, "facet owner is no longer current");
  checkLease(s);
  co_await s.store.removeFacetIntent(intent);
}

kj::Promise<void> removeFacet(PruningContext s) {
  KJ_REQUIRE(s.db.number != 0, "cannot delete the object's own database");
  s.paused = true;
  if (!s.deleted) {
    co_await ensureMarker(s, FacetIntentKey{s.db, s.term},
        &UploadStore::markFacetIntent, &UploadStore::facetIntentPresent);
    bool current = co_await s.source.latest(s.term);
    KJ_REQUIRE(current, "facet owner is no longer current");
    co_await ensureMarker(s, FacetKey{s.db, true},
        &UploadStore::markFacetDeleted, &UploadStore::facetDeleted);
  }
  s.deleted = true;

  // The immutable mark covers even unknown names. The registration and
  // mark are outside this exact database prefix and survive every sweep.
  const auto prefix = databasePrefix(s.db);
  std::string token;
  do {
    checkLease(s);
    auto page = co_await s.store.list(s.db, token);
    requireStorage(page.nextToken.empty() || page.nextToken != token, "listing did not advance");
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

kj::Promise<void> pruneUploads(PruningContext s, std::vector<ListedObject> page, CoverageState& carry) {
  checkWrite(s);
  PruningProgress single;
  auto& progress = s.progress ? *s.progress : single;
  if (!progress.validChain) progress.validChain = validLinks(carry.cutChain, progress);
  if (!*progress.validChain) co_return;
  std::vector<ListedFile> names;
  for (const auto& item : page) {
    auto parsed = parseKey(item.key);
    auto file = parsed ? std::get_if<FileKey>(&*parsed) : nullptr;
    if (!file || file->database != s.db) continue;
    names.push_back({file->file, item.lastModifiedUnixMs, item.pageDateUnixMs});
    if (s.retentionMs && (file->file.kind == File::SNAPSHOT || file->file.kind == File::MERGED_LOG)) {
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
  auto candidates = s.rules.coveredFiles(names, s.term, carry);
  KJ_REQUIRE(candidates.size() <= names.size(), "too many pruning candidates");

  for (const auto& pair : candidates) {
    if (!permitted(pair, s.term, carry, progress)) continue;
    if (!(co_await confirmed(s, progress, pair, carry))) continue;
    if (!(co_await s.source.latest(s.term))) co_return;
    FileKey old{s.db, pair.obsolete};
    checkWrite(s);
    co_await s.store.remove(old);
  }
}

}  // namespace coworkerd::data
