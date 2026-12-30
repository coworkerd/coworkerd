#pragma once

#include "change-list.h"
#include "manifest.h"
#include "tenant-objects.h"

#include <kj/debug.h>

namespace coworkerd::state {

// Readers that don't know the feature can still use the normal change
// stream. REWRITE must understand it, including on the deployment tool.
inline constexpr char RECOVERY_FEATURE[] = "change-recovery";
inline constexpr uint64_t CHANGE_RETENTION_MS = 60 * 60 * 1000;
inline constexpr uint64_t RECOVERY_WINDOW_MS = 50 * 60 * 1000;
inline std::string pendingPrefix() { return changesPrefix() + "pending/"; }

// The suffix is the exact immutable object about to be created. Writers
// racing for one revision share the same obligation, whoever wins it.
// A marker alone proves neither a revision nor a deletion.
inline std::optional<Change> pendingChange(std::string_view name) {
  auto prefix = pendingPrefix();
  if (!name.starts_with(prefix)) return {};
  auto parsed = parseKey(name.substr(prefix.size()));
  if (!parsed) return {};
  Change change;
  if (auto m = std::get_if<ManifestKey>(&*parsed); m && m->revision) {
    change.revisions[m->tenantId] = m->revision;
  } else if (auto h = std::get_if<HostnameKey>(&*parsed); h && h->sequence) {
    change.claimedHostnames.push_back(h->hostname);
  } else if (auto ns = std::get_if<NamespaceKey>(&*parsed); ns && ns->deleted) {
    change.deletedNamespaces.push_back(ns->namespaceId);
  } else return {};
  return change;
}

// The immutable revision may already be gone. In particular, a writer
// resuming deletion can remove the directory after another writer died
// between committing "deleting" and sending its notice. A permanent
// deletion mark is conclusive even after that directory disappears.
template <typename Objects>
kj::Promise<bool> confirmedChange(Objects& objects, const std::string& fact) {
  if (co_await objects.headObject(fact)) co_return true;
  auto parsed = parseKey(fact);
  if (auto manifest = parsed ? std::get_if<ManifestKey>(&*parsed) : nullptr) {
    auto deleted = co_await readTenantRecord(objects, TenantIdKey{manifest->tenantId, true}, decodeTenantDeletion);
    if (deleted) co_return true;
    // A later revision covers a predecessor already reclaimed by GC.
    auto prefix = manifestsPrefix(manifest->tenantId);
    ListingProgress progress;
    auto factAfter = fact;
    std::string token;
    do {
      auto page = co_await objects.listPage(prefix, 1000, std::move(token), {}, std::exchange(factAfter, {}));
      progress.advance(page.nextToken);
      auto next = latestManifestRevision(manifest->tenantId, page.objects);
      if (next && *next > manifest->revision) co_return true;
      token = std::move(page.nextToken);
    } while (!token.empty());
  }
  co_return false;
}

template <typename Objects>
kj::Promise<ObjectListingPage> pendingPage(Objects& objects, std::string token) {
  auto page = co_await objects.listPage(pendingPrefix(), 1000, std::move(token));
  requireStorage(page.commonPrefixes.empty() && page.objects.size() <= 1000, "invalid pending change page");
  co_return std::move(page);
}

// Decode inside each item's error boundary so a damaged key cannot
// prevent the recovery of unrelated facts on the same page.
inline Change checkedPendingChange(std::string_view name) {
  auto change = pendingChange(name);
  requireStorage(change.has_value(), "unknown pending change");
  return std::move(*change);
}

}  // namespace coworkerd::state
