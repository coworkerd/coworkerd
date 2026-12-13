#include "upload-pruning.h"

#include <kj/debug.h>

#include <map>

namespace coworkerd::data {
namespace {

void checkLease(const PruningContext& s) {
  KJ_REQUIRE(s.source.leaseValid(s.term), "upload lease lost");
}

void checkWrite(const PruningContext& s) {
  KJ_REQUIRE(!s.deleted && s.source.cutAnswered(s.db, s.term), "inactive upload directory");
  checkLease(s);
}

// Only the complete plan can supply negative membership evidence. In
// particular a cut that reappears at a previously missing link belongs
// to the chain. A distinct name of a linked term is not safe to remove.
bool outside(const std::vector<File>& chain, const File& old, const File& own) {
  if (chain.empty() || chain.front() != own) return false;
  const File* higher = nullptr;
  for (const auto& cut : chain) {
    if (cut.kind != File::CUT || cut.term == old.term || cut.previousCut == old.term) return false;
    if (higher && (higher->previousCut != cut.term || higher->term <= cut.term)) return false;
    higher = &cut;
  }
  return true;
}

bool permitted(const Covered& pair, Term owner, const CoverageState& carry) {
  const auto& old = pair.obsolete;
  const auto& cover = pair.replacement.file;
  if (pair.outsideChain) {
    return old.kind == File::CUT && cover.kind == File::CUT && old.term < cover.term &&
        cover.term <= owner && carry.ownCut && carry.ownCut->file == cover &&
        outside(carry.cutChain, old, cover);
  }
  if (old.term > owner || cover.term > owner || cover.start > old.start || cover.end < old.end)
    return false;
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

}  // namespace

kj::Promise<void> removeFacet(PruningContext s) {
  KJ_REQUIRE(s.db.number != 0, "cannot delete the object's own database");
  FacetKey mark{s.db, true};
  checkLease(s);
  CreateResult result;
  try {
    result = co_await s.store.markFacetDeleted(mark);
  } catch (const kj::Exception& error) {
    if (!isWriteOutcomeUnknown(error)) throw;
  }
  if (!result.created) {
    bool confirmed = co_await s.store.facetDeleted(mark);
    requireStorage(confirmed, "facet deletion mark not confirmed");
  }
  s.deleted = true;

  // The immutable mark covers even unknown names. The registration and
  // mark are outside this exact database prefix and survive every sweep.
  const auto prefix = databasePrefix(s.db);
  std::string token;
  do {
    auto page = co_await s.store.list(s.db, token);
    for (auto& item : page.objects) {
      requireStorage(item.key.starts_with(prefix) && item.key.size() > prefix.size(),
          "object outside deleted facet");
      bool current = co_await s.source.latest(s.term);
      KJ_REQUIRE(current, "facet owner is no longer current");
      checkLease(s);
      co_await s.store.removeFacetObject(s.db, std::move(item.key));
    }
    requireStorage(page.nextToken.empty() || page.nextToken != token, "listing did not advance");
    token = std::move(page.nextToken);
  } while (!token.empty());
}

kj::Promise<void> pruneUploads(PruningContext s, std::vector<ListedObject> page, CoverageState& carry) {
  checkWrite(s);
  std::vector<ListedFile> names;
  const auto prefix = databasePrefix(s.db);
  for (const auto& item : page) {
    if (!item.key.starts_with(prefix)) continue;
    auto relative = std::string_view(item.key).substr(prefix.size());
    if (auto file = parseFileName(relative))
      names.push_back({*file, item.lastModifiedUnixMs, item.pageDateUnixMs});
  }
  auto candidates = s.rules.coveredFiles(names, s.term, carry);
  KJ_REQUIRE(candidates.size() <= names.size(), "too many pruning candidates");

  // Synthetic merge pages have no dates. A snapshot can sort after all
  // its victims. Look up each missing cover once and carry its listing
  // timestamps to later pages. The victim's age and HEAD Date never count.
  std::map<std::string, std::optional<ListedFile>> lookedUp;
  for (const auto& pair : candidates) {
    if (!permitted(pair, s.term, carry)) continue;
    auto evidence = pair.replacement;
    FileKey replacement{s.db, evidence.file};
    if (s.retentionMs && !pair.outsideChain) {
      if (!evidence.lastModifiedUnixMs || !evidence.pageDateUnixMs) {
        const auto name = key(replacement);
        auto [it, fresh] = lookedUp.try_emplace(name);
        if (fresh) {
          auto item = co_await s.store.replacement(replacement);
          if (item && item->key == name && item->lastModifiedUnixMs && item->pageDateUnixMs)
            it->second = ListedFile{evidence.file, item->lastModifiedUnixMs, item->pageDateUnixMs};
          for (auto slot : {&carry.snapshot, &carry.merged}) {
            if (it->second && *slot && (*slot)->file == evidence.file) *slot = it->second;
          }
        }
        if (!it->second) continue;
        evidence = *it->second;
      }
      auto start = evidence.lastModifiedUnixMs, now = evidence.pageDateUnixMs;
      if (now < start || now - start < s.retentionMs) continue;
    }
    auto present = co_await s.store.probe(replacement);
    if (!present || present->key != key(replacement)) continue;
    if (!(co_await s.source.latest(s.term))) co_return;
    FileKey old{s.db, pair.obsolete};
    checkWrite(s);
    co_await s.store.remove(old);
  }
}

}  // namespace coworkerd::data
