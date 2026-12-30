#include "tenant-store.h"
#include "tenant-identity.h"

#include "object-store.h"

#include <kj/debug.h>

#include <algorithm>
#include <chrono>
#include <map>
#include <set>
#include <utility>

namespace coworkerd::control {
std::string TenantStorage::encode(const state::Manifest& m, state::ManifestLimits limits) const {
  return encodeTenantWrite(m, limits);
}

namespace {
using namespace state;

kj::Promise<std::optional<StoredManifest>> fact(TenantStorage& storage, const std::string& id, uint64_t revision) {
  ManifestKey key{id, revision};
  auto value = co_await storage.read(key);
  if (value) {
    KJ_REQUIRE(value->manifest.tenantId == id && value->manifest.revision == revision, "manifest identity mismatch");
  }
  co_return value;
}

// A request lists only this sequence. Continue through empty pages and
// ignore names that do not belong to this manifest directory.
template <typename Visit>
kj::Promise<void> revisions(TenantStorage& storage, const std::string& id, uint64_t after, Visit visit) {
  ListingProgress progress;
  std::string cursor;
  do {
    auto page = co_await storage.listRevisions(id, after, cursor);
    progress.advance(page.nextToken);
    for (auto& object: page.objects) {
      auto parsed = parseKey(object.key);
      if (!parsed) continue;
      auto key = std::get_if<ManifestKey>(&*parsed);
      if (key && key->tenantId == id && key->revision > after &&
          !visit(key->revision)) co_return;
    }
    cursor = std::move(page.nextToken);
  } while (!cursor.empty());
}

bool oversized(const kj::Exception& error) {
  return error.getDetail(TenantStorage::OVERSIZED_CANDIDATE_DETAIL) != kj::none;
}

struct Head {
  bool deleted;
  std::optional<StoredManifest> revision;
};

kj::Promise<Head> latest(TenantStorage& storage, const std::string& id) {
  uint64_t after = 0;
  for (;;) {
    std::optional<StoredManifest> head;
    std::optional<kj::Exception> sizeError;
    if (after) {
      try {
        head = co_await fact(storage, id, after);
      } catch (const kj::Exception& error) {
        if (!oversized(error)) throw;
        sizeError.emplace(error.clone());
      }
    }
    // A pruned position may have been recreated, even with oversized
    // bytes. Only the listing after this GET can establish its position.
    // Pruning can remove the selected revision between LIST and GET.
    // Relist from the start, but never retreat to a late, lower revision.
    const bool missing = after && !head && !sizeError;
    uint64_t largest = after;
    co_await revisions(storage, id, missing ? 0 : after, [&](uint64_t n) {
      largest = std::max(largest, n);
      return true;
    });
    if (largest == after) {
      if (co_await storage.deleted(id)) co_return Head{true};
      KJ_REQUIRE(!missing, "listed manifest disappeared without a successor");
      if (sizeError) kj::throwFatalException(kj::mv(*sizeError));
      co_return Head{false, std::move(head)};
    }
    after = largest;
  }
}

enum class Outcome { CONFIRMED, CONFLICT, ABSENT, LATE };

// An unanswered create may have committed even if its number has since
// been reused. Decide from the position before interpreting the bytes.
kj::Promise<Outcome> resolve(TenantStorage& storage, const Publication& attempt, bool created) {
  const auto& m = attempt.revision.manifest;
  std::optional<StoredManifest> winner;
  uint64_t first = 0;
  bool retained = true;
  bool deleted;
  try {
    if (!created) winner = co_await fact(storage, m.tenantId, m.revision);
    co_await revisions(storage, m.tenantId, m.revision, [&](uint64_t n) {
      if (!first) first = n;
      retained = n == first;
      return retained;
    });
    // A permanent mark can explain an empty directory after a late PUT.
    deleted = co_await storage.deleted(m.tenantId);
  } catch (kj::Exception& error) {
    markWriteOutcomeUnknown(error);
    throw;
  }
  KJ_REQUIRE(!deleted, "tenant deleted during confirmation");
  if (!retained) co_return Outcome::LATE;
  if (created) co_return Outcome::CONFIRMED;
  if (!winner) co_return Outcome::ABSENT;
  if (winner->bytes == attempt.bytes) co_return Outcome::CONFIRMED;
  co_return Outcome::CONFLICT;
}

kj::Promise<Outcome> create(TenantStorage& storage, const ManifestKey& key,
    std::optional<Publication>& attempt, bool retry) {
  std::optional<kj::Exception> lost;
  CreatedRevision result{};
  try {
    result = co_await storage.createRevision(key, attempt->bytes);
  } catch (const kj::Exception& error) {
    // A known first refusal leaves nothing to confirm or resume. On a
    // retry the same refusal says nothing about the original request.
    if (!retry && !isWriteOutcomeUnknown(error)) {
      if (isWriteConflict(error)) co_return Outcome::CONFLICT;
      if (isStorageFailure(error)) {
        attempt.reset();
        throw;
      }
    }
    lost.emplace(error.clone());
  }
  if (result.created && result.definitelyRejected) {
    auto error = storageFailure(kj::Exception::Type::FAILED, kj::str("inconsistent create outcome"));
    markWriteOutcomeUnknown(error);
    kj::throwFatalException(kj::mv(error));
  }
  // Only direct evidence about the first PUT can skip the position
  // check. The conflict path checks deletion before the next edit.
  if (result.definitelyRejected && !retry) co_return Outcome::CONFLICT;
  auto resolved = co_await resolve(storage, *attempt, result.created);
  if (resolved == Outcome::ABSENT) {
    if (!lost) lost.emplace(KJ_EXCEPTION(FAILED, "cannot resolve manifest create"));
    markWriteOutcomeUnknown(*lost);
    kj::throwFatalException(kj::mv(*lost));
  }
  co_return resolved;
}

using Registration = NamespaceRegistration;
using Namespaces = std::map<std::string, std::pair<Registration::Kind, uint32_t>>;

Namespaces namespacesOf(const Manifest& manifest) {
  Namespaces result;
  auto add = [&](const auto& entries, Registration::Kind kind) {
    for (auto& [name, ns]: entries) {
      KJ_REQUIRE(result.try_emplace(ns.id, kind, ns.shards).second, "duplicate namespace");
    }
  };
  add(manifest.databases, Registration::DATABASE);
  for (auto& [name, worker]: manifest.workers) add(worker.namespaces, Registration::CLASS);
  return result;
}

uint64_t nowUnixMs() {
  using namespace std::chrono;
  return duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count();
}

void replaceNamespace(Manifest& manifest, const std::string& oldId, const std::string& replacement) {
  for (auto& [name, db]: manifest.databases) {
    if (db.id == oldId) db.id = replacement;
  }
  for (auto& [workerName, worker]: manifest.workers) {
    for (auto& [name, ns]: worker.namespaces) {
      if (ns.id == oldId) ns.id = replacement;
    }
  }
}

bool matches(const Registration& a, const Registration& b) {
  return a.namespaceId == b.namespaceId && a.tenantId == b.tenantId && a.kind == b.kind &&
      a.shards == b.shards && a.createdUnixMs == b.createdUnixMs;
}

// The mark may itself retire between reading the registration and
// checking deletion. Its absence only helps if the same record remains.
kj::Promise<bool> stillLive(NamespaceReader& store, const Registration& observed) {
  if (co_await store.deleted(observed.namespaceId)) co_return false;
  auto current = co_await store.registration(observed.namespaceId);
  co_return current && matches(*current, observed);
}

kj::Promise<void> replaceRegistration(NamespaceStore& store, Manifest& manifest, Registration& entry) {
  Registration fresh{store.randomId(), entry.tenantId, entry.kind, entry.shards, nowUnixMs()};
  KJ_REQUIRE(fresh.namespaceId != entry.namespaceId && !(co_await store.deleted(fresh.namespaceId)) &&
      (co_await store.registerOnce(fresh)),
      "replacement namespace id already in use");
  replaceNamespace(manifest, entry.namespaceId, fresh.namespaceId);
  entry = std::move(fresh);
}

// An ordinary edit cannot perform §9 step 5. Retain a deleting mapping
// at its name until the purge owner explicitly releases that id. A class
// rename may move an active id, but never one being deleted.
void checkTransition(const Manifest& base, const Revision& edit) {
  const auto& next = edit.manifest;
  for (auto& [name, db]: base.databases) {
    auto it = next.databases.find(name);
    KJ_REQUIRE(it != next.databases.end() && it->second.id == db.id &&
        it->second.createdRevision == db.createdRevision, "database removal requires purge");
    const auto& replacement = it->second;
    if (db.status == "deleting") {
      KJ_REQUIRE(replacement == db, "cannot change a deleting database");
    }
    if (replacement.status == "restoring") {
      KJ_REQUIRE(db.status == "restoring" && replacement.restore == db.restore,
          "changed restore reservation");
    }
    if (replacement.status == "active") {
      const auto& expected = db.status == "restoring" ? db.restore : db.restoreReceipt;
      KJ_REQUIRE(replacement.restoreReceipt == expected, "missing or changed restore receipt");
      KJ_REQUIRE(db.status == "restoring" || replacement.restoredAtUnixMs == db.restoredAtUnixMs,
          "changed restore time");
    }
  }
  for (const auto& [name, db]: next.databases) {
    KJ_REQUIRE(!db.restoreReceipt || base.databases.contains(name), "receipt without a reservation");
  }
  for (auto& [worker, value]: base.workers) {
    if (value.namespaces.empty()) continue;
    auto it = next.workers.find(worker);
    KJ_REQUIRE(it != next.workers.end(), "class removal requires purge");
    std::map<std::string, std::string> byId;
    for (auto& [name, entry]: it->second.namespaces) byId.emplace(entry.id, name);
    for (auto& [name, entry]: value.namespaces) {
      auto renamed = byId.find(entry.id);
      KJ_REQUIRE(renamed != byId.end(), "class removal requires purge");
      const auto& replacement = it->second.namespaces.at(renamed->second);
      KJ_REQUIRE(replacement.createdRevision == entry.createdRevision, "changed class creation revision");
      if (entry.status == "deleting" || replacement.status == "deleting") {
        KJ_REQUIRE(renamed->second == name && replacement.status == "deleting",
            "cannot move or reactivate a deleting class");
      }
    }
  }
  if (next.status != "deleting") return;
  KJ_REQUIRE(next.tenantId != "default", "cannot delete the system tenant");
  KJ_REQUIRE(edit.registrations.empty() && edit.content.empty() && edit.claims.empty(), "tenant deleting");
  if (!base.revision) {
    KJ_REQUIRE(next.databases.empty() && next.workers.empty() && next.hostnames.empty(),
        "nonempty tombstone");
    return;
  }
  // During tenant deletion only progress, release of hostnames and
  // transition of existing mappings to deleting may accompany the mark.
  auto allowed = base;
  allowed.status = "deleting";
  allowed.hostnames.clear();
  allowed.deletion = next.deletion;
  allowed.updatedAtUnixMs = next.updatedAtUnixMs;
  for (auto& [name, db]: allowed.databases) {
    if (next.databases.at(name).status == "deleting") {
      db.status = "deleting";
      db.restore.reset();
      db.restoreReceipt.reset();
      db.restoredAtUnixMs.reset();
    }
  }
  for (auto& [name, worker]: allowed.workers) {
    for (auto& [cls, entry]: worker.namespaces) {
      auto it = next.workers.find(name);
      if (it != next.workers.end() && it->second.namespaces.contains(cls) &&
          it->second.namespaces.at(cls).status == "deleting") entry.status = "deleting";
    }
  }
  KJ_REQUIRE(allowed == next, "ordinary work is closed on a deleting tenant");
}

enum class Preparation { FRESH, RECHECK, RETRY };

kj::Promise<void> registerNew(TenantStorage& storage, NamespaceStore& store, const Manifest& base,
    Revision& edit, Preparation mode) {
  auto existing = namespacesOf(base);
  auto wanted = namespacesOf(edit.manifest);
  for (auto& [id, spec]: existing) {
    if (auto it = wanted.find(id); it != wanted.end()) {
      KJ_REQUIRE(it->second == spec, "cannot change namespace kind or shard count");
      auto found = co_await store.registration(id);
      KJ_REQUIRE(found.has_value() && found->tenantId == base.tenantId && found->namespaceId == id &&
          found->kind == spec.first && found->shards == spec.second, "invalid existing namespace registration");
      wanted.erase(it);
    }
  }
  for (auto& [name, db]: edit.manifest.databases) {
    if (!db.restore) continue;
    // A reservation survives expiry of its source. Only introducing it
    // depends on a live source, never carrying it into a later revision.
    auto prior = base.databases.find(name);
    if (prior != base.databases.end() && prior->second.id == db.id && prior->second.restore == db.restore) {
      continue;
    }
    const auto& source = db.restore->sourceNamespaceId;
    auto found = co_await store.registration(source);
    KJ_REQUIRE(found.has_value() && found->namespaceId == source && found->tenantId == base.tenantId &&
        found->kind == Registration::DATABASE && source != db.id && (co_await stillLive(store, *found)),
        "invalid restore source");
  }
  for (auto& entry: edit.registrations) {
    auto it = wanted.find(entry.namespaceId);
    KJ_REQUIRE(entry.tenantId == base.tenantId && it != wanted.end() &&
        it->second.first == entry.kind && it->second.second == entry.shards, "unexpected registration");
    wanted.erase(it);
  }
  KJ_REQUIRE(wanted.empty(), "missing namespace registration");
  for (auto& entry: edit.registrations) {
    if (mode == Preparation::FRESH) {
      // Edit supplies placeholders, never registration identities. Even
      // on the same base an earlier preparation may have been cancelled
      // with its PUT outstanding, or after both records were retired.
      co_await replaceRegistration(store, edit.manifest, entry);
    } else {
      auto found = co_await store.registration(entry.namespaceId);
      KJ_REQUIRE(found.has_value() && matches(*found, entry), "invalid pending registration");
    }
    for (;;) {
      auto age = co_await storage.ageMs(NamespaceKey{entry.namespaceId, false});
      KJ_REQUIRE(age.has_value(), "new registration missing");
      if (*age <= storage.sweepAgeMs() / 2) break;
      // An earlier PUT might still publish this exact id. It is neither
      // safe to replace it nor to treat a missing revision as a loss.
      KJ_REQUIRE(mode != Preparation::RETRY, "uncertain create with an expired registration");
      co_await replaceRegistration(store, edit.manifest, entry);
    }
    KJ_REQUIRE(co_await stillLive(store, entry), "new namespace unavailable");
  }
}

// Have the content of this edit in the bucket. Nothing deletes content
// objects (§6.1), so what the base refers to is there, and so is what an
// earlier attempt uploaded. Only the versions that this edit adds are
// checked, and only what the bucket lacks is sent.
kj::Promise<void> stage(TenantStorage& storage, const ContentGraph& graph,
    const Manifest& base, const Revision& edit, ManifestLimits limits) {
  const auto& id = edit.manifest.tenantId;
  std::map<std::string, const CodeObject*> sent;
  for (auto& object: edit.content) {
    KJ_REQUIRE(object.key.tenantId == id && verifyContent(object), "invalid tenant upload");
    sent.emplace(key(object.key), &object);
  }
  std::set<std::string> inherited, added;
  for (auto& [name, worker]: edit.manifest.workers) {
    auto before = base.workers.find(name);
    for (auto& [label, version]: worker.versions) {
      bool same = false;
      if (before != base.workers.end()) {
        auto it = before->second.versions.find(label);
        same = it != before->second.versions.end() && it->second.definitionHash == version.definitionHash;
      }
      (same ? inherited : added).insert(version.definitionHash);
    }
  }
  std::erase_if(inherited, [&](const auto& hash) { return added.contains(hash); });

  // An edit can name content that an earlier upload left in the bucket.
  std::map<std::string, CodeObject> stored;
  std::set<std::string> seen;
  std::vector<CodeKey> pending;
  for (auto& root: graph.references(edit.manifest)) if (!inherited.contains(root.hash)) pending.push_back(std::move(root));
  while (!pending.empty()) {
    auto ref = std::move(pending.back());
    pending.pop_back();
    auto name = key(ref);
    KJ_REQUIRE(ref.tenantId == id, "foreign content reference");
    if (!seen.insert(name).second) continue;
    auto it = sent.find(name);
    const CodeObject* object = it == sent.end() ? nullptr : it->second;
    if (!object) {
      auto found = co_await storage.fetch(ref);
      KJ_REQUIRE(found.has_value() && found->content.key == ref && verifyContent(found->content),
          "missing or corrupt tenant content");
      object = &stored.emplace(name, std::move(found->content)).first->second;
    }
    for (auto& child: graph.references(*object)) pending.push_back(std::move(child));
  }

  // Checking each hash does not establish consistency between objects.
  // Validate lengths (including aliases), main modules, asset flags and
  // definition identities against the same bytes.
  auto fetch = [&](const CodeKey& ref) -> std::optional<CodeObject> {
    auto name = key(ref);
    if (auto it = sent.find(name); it != sent.end()) return *it->second;
    if (auto it = stored.find(name); it != stored.end()) return it->second;
    return std::nullopt;
  };
  if (auto error = validateContent(edit.manifest, limits, fetch, inherited)) {
    reportTenantLimit(*error, edit.manifest, limits);
    KJ_FAIL_REQUIRE("invalid tenant content graph or manifest");
  }
  checkDeletionSize(edit.manifest, limits);
  co_await uploadMissing(storage, id, edit.content);
}

kj::Promise<std::set<std::string>> invalidRegistrations(NamespaceStore& store, const Publication& proposal) {
  std::set<std::string> invalid;
  for (auto& entry: proposal.addedRegistrations) {
    auto found = co_await store.registration(entry.namespaceId);
    // A failed read propagates. Only a definite miss, mismatch or
    // permanent mark warrants withdrawing this exact id.
    if (!found || !matches(*found, entry) || !(co_await stillLive(store, entry))) {
      invalid.insert(entry.namespaceId);
    }
  }
  co_return invalid;
}

// This is a conditional edit of the latest revision, including after a
// conflict. Releasing a deleting mapping belongs to §9 step 5, after purge.
std::optional<Revision> withdrawInvalid(const Manifest& base, const std::set<std::string>& invalid) {
  KJ_REQUIRE(base.status != "deleting", "tenant deletion underway");
  Revision repair{base};
  auto remove = [&](const auto& mapping) {
    const auto& entry = mapping.second;
    return invalid.contains(entry.id) && entry.status != "deleting";
  };
  auto count = std::erase_if(repair.manifest.databases, remove);
  for (auto& [name, worker]: repair.manifest.workers) count += std::erase_if(worker.namespaces, remove);
  if (!count) return std::nullopt;
  return repair;
}

// For the purge owner alone. Match by id on every fresh computation.
// Another release may have completed and the name may already be reused.
Revision releasePurged(const Manifest& base, const Registration& completed) {
  Revision edit{base};
  auto remove = [&](const auto& mapping) {
    const auto& entry = mapping.second;
    if (entry.id != completed.namespaceId) return false;
    // A tenant mark stops every contained namespace at §9 step 1.
    KJ_REQUIRE((base.status == "deleting" || entry.status == "deleting") &&
        entry.shards == completed.shards, "namespace not deleting");
    return true;
  };
  if (completed.kind == Registration::DATABASE) {
    std::erase_if(edit.manifest.databases, remove);
  } else {
    for (auto& [name, worker]: edit.manifest.workers) std::erase_if(worker.namespaces, remove);
  }
  return edit;
}

bool matches(const Claim& a, const Claim& b) {
  return a.tenantId == b.tenantId && a.hostname == b.hostname && a.number == b.number && a.sequence == b.sequence;
}

// Determine k before committing. It is unsafe to look it up for the first
// time afterwards, even if an intervening winner has already released.
kj::Promise<bool> prepareClaims(ClaimStore& store, const Manifest& base, Revision& edit) {
  auto& pairs = edit.manifest.hostnames;
  auto additions = pairs;
  for (auto& [host, pair]: pairs) {
    KJ_REQUIRE(!store.isDefaultHostname(host), "default hostname cannot be claimed");
  }
  for (auto& claim: edit.claims) {
    auto it = additions.find(claim.hostname);
    KJ_REQUIRE(it != additions.end() && claim.tenantId == base.tenantId && !claim.number.empty(),
        "claim does not match a pair");
    auto old = base.hostnames.find(claim.hostname);
    auto last = co_await store.largest(claim.hostname);
    if (old != base.hostnames.end()) {
      // An explicit add can race a successful add by the same tenant.
      // An unrelated edit still cannot replace either field of a pair.
      KJ_REQUIRE(it->second == old->second || (it->second.sequence == 0 && claim.sequence == 0 &&
          claim.number == it->second.number), "invalid duplicate add");
      KJ_REQUIRE(last.has_value() && ownsHostname(*last, base), "hostname no longer held");
      auto owner = co_await store.current(base.tenantId);
      KJ_REQUIRE(owner.has_value() && ownsHostname(*last, *owner), "hostname no longer held");
      if (owner->revision != base.revision) co_return false;
      claim = *last;
      pairs.at(claim.hostname) = old->second;
    } else {
      KJ_REQUIRE(claim.number == it->second.number, "claim number mismatch");
      claim.sequence = 1;
      if (last) {
        auto owner = co_await store.current(last->tenantId);
        if (owner && ownsHostname(*last, *owner)) {
          if (last->tenantId != base.tenantId) failConflict("hostname taken");
          co_return false;  // Read the winning manifest and preserve its pair.
        }
        if (last->sequence >= state::MAX_COUNTER) {
          store.sequenceExhausted();
          KJ_FAIL_REQUIRE("hostname sequence exhausted");
        }
        KJ_REQUIRE(last->number != claim.number, "invalid next claim");
        claim.sequence = last->sequence + 1;
      }
      pairs.at(claim.hostname).sequence = claim.sequence;
    }
    additions.erase(it);
  }
  for (auto& [host, pair]: additions) {
    auto it = base.hostnames.find(host);
    KJ_REQUIRE(it != base.hostnames.end() && it->second == pair, "missing or replaced claim");
  }
  co_return true;
}

kj::Promise<bool> finishClaim(ClaimStore& store, const Claim& claim) {
  bool created = false;
  std::optional<kj::Exception> lost;
  try {
    created = co_await store.createOnce(claim);
  } catch (const kj::Exception& error) {
    lost.emplace(error.clone());
  }
  if (!created) {
    auto winner = co_await store.readClaim(claim.hostname, claim.sequence);
    if (!winner || winner->sequence != claim.sequence || winner->hostname != claim.hostname) {
      if (lost) kj::throwFatalException(kj::mv(*lost));
      KJ_FAIL_REQUIRE("cannot resolve claim");
    }
    if (!matches(*winner, claim)) {
      // A helper may already have installed a different number at the
      // next sequence. Never remove that new pair, even on a retry.
      while (!(co_await store.removePair(claim))) {
        auto current = co_await store.current(claim.tenantId);
        if (!current || !ownsHostname(claim, *current) ||
            current->hostnames.at(claim.hostname).sequence != claim.sequence) break;
      }
      co_return false;
    }
  }
  // A historical success need no longer be the current claim.
  auto last = co_await store.largest(claim.hostname);
  if (!last || !matches(*last, claim)) co_return false;
  auto owner = co_await store.current(claim.tenantId);
  if (!owner || !ownsHostname(claim, *owner)) co_return false;
  co_await store.publishHints(claim);
  co_return true;
}
}  // namespace

kj::Promise<void> uploadMissing(TenantStorage& storage, const std::string& id, const std::vector<CodeObject>& content) {
  if (content.empty()) co_return;
  // Before the first one is sent.
  for (auto& object: content)
    KJ_REQUIRE(object.key.tenantId == id && verifyContent(object), "invalid deployment content");
  co_await storage.checkWriter();
  auto present = co_await storage.contentLengths(id);
  std::vector<const CodeObject*> missing;
  for (auto& object: content) {
    auto it = present.find(key(object.key));
    if (it == present.end() || it->second != object.bytes.size()) missing.push_back(&object);
  }
  // Many small requests at once, each as soon as an earlier one is done.
  size_t next = 0;
  auto lane = [&]() -> kj::Promise<void> {
    while (next < missing.size()) co_await storage.upload(*missing[next++]);
  };
  kj::Vector<kj::Promise<void>> lanes;
  for (size_t i = 0; i < std::min<size_t>(missing.size(), 32); ++i) lanes.add(lane());
  co_await kj::joinPromisesFailFast(lanes.releaseAsArray());
}

// An interrupted correction is itself a conditional publication. Its
// identity and change position live exactly as long as the failed edit.
struct Publication::Correction {
  std::set<std::string> invalid;
  std::optional<Publication> attempt;
};

struct TenantStore::State {
  TenantStorage& storage;
  state::NamespaceStore& namespaces;
  state::ClaimStore& claims;
  state::ChangeStore& changes;
  state::ChangeKey next;
  state::ManifestLimits limits;
  const state::ContentGraph& graph;
  const std::string originalWriter = next.writer;

  // An edit, a §6.1 correction, a completed §9 purge or a §6.2 hostname repair.
  using Operation = std::variant<ConditionalEdit, std::set<std::string>, state::NamespaceRegistration, PairChange>;
  kj::Promise<std::optional<CommitResult>> write(const std::string& id, Operation operation,
      std::optional<Publication>& attempt);

  kj::Promise<void> publish(const state::Manifest& manifest, state::Change& change, state::ChangeKey& position) {
    // Dispatch can confirm before its fork delivers the result. The
    // publication still owns this position after a writer rotation.
    if (changes.locallyConfirmed(position)) co_return;
    co_await storage.checkWriter();
    // Bind the payload and its position together, only once the final
    // revision is known. A retry may find an even newer revision.
    if (!position.sequence) {
      change.revisions = {{manifest.tenantId, manifest.revision}};
      position = state::takeChangePosition(next);
    }
    co_await state::appendChange(changes, position, change);
    for (const auto& [id, revision]: change.revisions)
      co_await storage.settled(state::key(state::ManifestKey{id, revision}));
  }
};

TenantStore::TenantStore(TenantStorage& storage, state::NamespaceStore& namespaces,
    state::ClaimStore& claims, state::ChangeStore& changes, state::ChangeKey next, state::ManifestLimits limits,
    const state::ContentGraph& graph)
    : state(std::make_unique<State>(storage, namespaces, claims, changes, std::move(next), limits, graph)) {
  state::key(state->next);
}
TenantStore::~TenantStore() = default;

kj::Promise<void> TenantStore::publishReceipt(const state::Manifest& manifest,
    state::Change& change, state::ChangeKey& position) {
  co_await state->storage.checkWriter();
  co_await state->publish(manifest, change, position);
}

state::ChangeStore& TenantStore::claimLog(TenantStorage& storage, state::ClaimStore& claims) const {
  KJ_REQUIRE(&state->storage == &storage && &state->claims == &claims, "different hostname store");
  return state->changes;
}

kj::Promise<std::optional<state::Manifest>> TenantStore::read(std::string id) {
  KJ_REQUIRE(state::validTenantId(id), "invalid tenant id");
  auto& storage = state->storage;
  if (co_await storage.deleted(id)) co_return std::nullopt;
  if (!(co_await storage.registered(id))) co_return std::nullopt;
  auto head = co_await latest(storage, id);
  if (!head.revision) co_return std::nullopt;
  co_return std::move(head.revision->manifest);
}

kj::Promise<std::optional<CommitResult>> TenantStore::State::write(const std::string& id, Operation operation,
    std::optional<Publication>& attempt) {
  auto& s = *this;
  KJ_REQUIRE(state::validTenantId(id), "invalid tenant id");
  for (;;) {
    co_await s.storage.checkWriter();
    bool registered = co_await s.storage.registered(id);
    bool deleted = co_await s.storage.deleted(id);
    KJ_REQUIRE(registered && !deleted, "no live tenant");

    bool retry = attempt.has_value();
    if (retry) {
      auto& m = attempt->revision.manifest;
      KJ_REQUIRE(m.tenantId == id && attempt->originalWriter == s.originalWriter &&
          m.revision && !attempt->bytes.empty(), "wrong publication context");
      if (attempt->confirmed) break;
      state::ManifestKey key{id, m.revision};
      auto outcome = co_await resolve(s.storage, *attempt, false);
      if (outcome == Outcome::LATE) co_return LateRevision{key};
      if (outcome == Outcome::CONFIRMED) {
        attempt->confirmed = true;
        break;
      }
      if (outcome == Outcome::CONFLICT) {
        attempt.reset();
        continue;
      }
    }

    auto head = co_await latest(s.storage, id);
    KJ_REQUIRE(!head.deleted, "tenant deleted during read");
    state::Manifest base{};
    base.tenantId = id;
    if (head.revision) base = std::move(head.revision->manifest);
    KJ_REQUIRE(!base.readOnly, "cannot rewrite a manifest with unknown fields");
    std::optional<Publication> prepared;
    if (attempt) {
      // A miss is not a new edit. Retry the exact proposal only on its
      // original base. A delayed PUT may have landed during the listing.
      auto revision = attempt->revision.manifest.revision;
      if (base.revision >= revision) {
        // A delayed PUT may have landed during the base read. This
        // second read-back needs the same position and deletion checks.
        auto outcome = co_await resolve(s.storage, *attempt, false);
        if (outcome == Outcome::CONFIRMED) {
          attempt->confirmed = true;
          break;
        }
        if (outcome != Outcome::CONFLICT) co_return LateRevision{state::ManifestKey{id, revision}};
        attempt.reset();
        continue;
      }
      if (base.revision != revision - 1) {
        co_return LateRevision{state::ManifestKey{id, revision}};
      }
    } else {
      Revision proposal;
      if (auto edit = std::get_if<ConditionalEdit>(&operation)) {
        // The tenant mark withdraws every pair in the conditional write.
        // Repairing a losing claim first could require a larger revision
        // than the reserved mark. Ordinary edits still reload after repair.
        auto edited = (*edit)(base);
        if (!edited || edited->manifest.status != "deleting") {
          bool reload = false;
          for (auto& [host, pair]: base.hostnames) {
            KJ_REQUIRE(pair.sequence > 0, "missing original claim sequence");
            auto claim = co_await s.claims.readClaim(host, pair.sequence);
            state::Claim expected{host, id, pair.number, pair.sequence};
            if (claim && matches(*claim, expected)) continue;
            auto result = co_await state::repairHostname(s.claims, id, host);
            KJ_REQUIRE(result != state::ClaimResult::PENDING, "unresolved hostname");
            reload = true;
          }
          if (reload) continue;
        }
        if (!edited) co_return CommitResult{std::move(base)};
        proposal = std::move(*edited);
        checkTransition(base, proposal);
      } else if (auto pair = std::get_if<PairChange>(&operation)) {
        // Repair must not re-enter repairHostname. A conflict starts at
        // the new base and compares the entire original pair again.
        const auto& name = pair->before ? pair->before->hostname : pair->after->hostname;
        if (!base.revision || base.status != "active" ||
            (pair->before ? !ownsHostname(*pair->before, base) : base.hostnames.contains(name)))
          co_return CommitResult{std::move(base)};
        proposal.manifest = base;
        if (pair->after) {
          proposal.manifest.hostnames[name] = {pair->after->number, pair->after->sequence};
        } else {
          proposal.manifest.hostnames.erase(name);
        }
        checkTransition(base, proposal);
      } else if (auto invalid = std::get_if<std::set<std::string>>(&operation)) {
        auto repair = withdrawInvalid(base, *invalid);
        if (!repair) co_return CommitResult{std::move(base)};
        proposal = std::move(*repair);
      } else {
        const auto& completed = std::get<state::NamespaceRegistration>(operation);
        proposal = releasePurged(base, completed);
        if (proposal.manifest == base) co_return CommitResult{std::move(base)};
        auto found = co_await s.namespaces.registration(completed.namespaceId);
        KJ_REQUIRE(found.has_value() && matches(*found, completed) &&
            (co_await s.namespaces.deleted(completed.namespaceId)), "missing namespace deletion evidence");
      }
      auto& next = proposal.manifest;
      KJ_REQUIRE(next.tenantId == id, "invalid tenant revision");
      // Reserve the tenant mark and enough room to mark and release
      // every namespace, even if none has started closing yet.
      uint64_t reserve = 0;
      if (next.status != "deleting") {
        reserve = 1 + 2 * next.databases.size();
        for (const auto& [name, worker]: next.workers) reserve += 2 * worker.namespaces.size();
      }
      if (base.revision >= state::MAX_COUNTER || reserve >= state::MAX_COUNTER - base.revision) {
        s.storage.exhaustedCounter = "tenant manifest revision exhausted";
        KJ_FAIL_REQUIRE("tenant manifest revision exhausted");
      }
      KJ_REQUIRE(base.status != "deleting" || next.status == "deleting", "cannot revive a deleting tenant");
      KJ_REQUIRE(proposal.change.deletedNamespaces.empty(), "namespace deletion belongs to the purge flow");
      if (!std::holds_alternative<PairChange>(operation) && !(co_await prepareClaims(s.claims, base, proposal)))
        continue;
      if (!proposal.claims.empty() && proposal.content.empty() && proposal.registrations.empty() && next == base) {
        // publishHints announces the verified claim as in §6.2 step 6.
        for (auto& claim: proposal.claims) co_await s.claims.publishHints(claim);
        co_return CommitResult{std::move(base)};
      }
      next.revision = base.revision + 1;
      next.writer = s.next.writer;
      next.computation = s.storage.randomComputation();
      prepared.emplace(Publication{std::move(proposal), {s.next.writer, 0}});
      prepared->originalWriter = s.originalWriter;
    }

    auto& pending = retry ? *attempt : *prepared;
    auto& proposal = pending.revision;
    state::ManifestKey key{id, proposal.manifest.revision};
    auto age = s.storage.sweepAgeMs();
    KJ_REQUIRE(age > 0, "invalid sweep age");
    auto mode = retry ? Preparation::RETRY : Preparation::FRESH;
    for (;;) {
      auto start = s.storage.monotonicMs();
      // After purge the owner can only remove the verified id. Even
      // in an active tenant this shrinks the manifest without adding
      // versions or routes. Encoding still reserves the tenant mark.
      auto readBudget = s.storage.manifestReadBudget();
      auto attemptLimits = std::holds_alternative<Registration>(operation)
          ? state::ManifestLimits{readBudget}
          : tenantWriteLimits(base, proposal.manifest, s.limits, readBudget);
      co_await stage(s.storage, s.graph, base, proposal, attemptLimits);
      co_await registerNew(s.storage, s.namespaces, base, proposal, mode);
      if (!retry) {
        pending.addedRegistrations = proposal.registrations;
        pending.bytes = s.storage.encode(proposal.manifest, attemptLimits);
      }
      deleted = co_await s.storage.deleted(id);
      KJ_REQUIRE(!deleted, "tenant deleted during preparation");
      if (s.storage.monotonicMs() - start < age / 2 + age % 2) break;
      if (!retry) mode = Preparation::RECHECK;
    }
    // Only the conditional create can commit this edit. A cancellation
    // before dispatch must not let a retry adopt someone else's bytes.
    // A previous uncertain PUT, however, survives even failed preparation.
    if (prepared) attempt = std::move(prepared);
    auto outcome = co_await create(s.storage, key, attempt, retry);
    if (outcome == Outcome::LATE) co_return LateRevision{key};
    if (outcome == Outcome::CONFIRMED) {
      attempt->confirmed = true;
      break;
    }
    attempt.reset();
  }

  co_return std::nullopt;
}

kj::Promise<CommitResult> TenantStore::commit(std::string id, ConditionalEdit edit, std::optional<Publication>& attempt) {
  auto& s = *state;
  if (auto done = co_await s.write(id, std::move(edit), attempt)) co_return std::move(*done);

  auto& proposal = attempt->revision;
  auto& change = proposal.change;
  auto& position = attempt->changeKey;
  if (!position.sequence) {
    auto& correction = attempt->correction;
    if (!correction) {
      auto invalid = co_await invalidRegistrations(s.namespaces, *attempt);
      if (!invalid.empty()) {
        correction = std::make_shared<Publication::Correction>();
        correction->invalid = std::move(invalid);
      }
    }
    if (correction) {
      // Resume the same proposal, including publication after confirmation.
      // Never announce the intermediate state or claim its hostnames.
      auto& repair = correction->attempt;
      if (auto done = co_await s.write(id, correction->invalid, repair)) {
        if (std::holds_alternative<LateRevision>(*done)) co_return std::move(*done);
        attempt->correctionSettled = true;
        KJ_FAIL_REQUIRE("invalid mapping replaced or awaiting purge");
      }
      co_await s.publish(repair->revision.manifest, repair->revision.change, repair->changeKey);
      attempt->correctionSettled = true;
      KJ_FAIL_REQUIRE("new namespace unavailable after commit");
    }
    change.claimedHostnames.clear();
    for (auto& claim: proposal.claims) {
      if (co_await finishClaim(s.claims, claim)) change.claimedHostnames.push_back(claim.hostname);
    }
  }
  if (change.claimedHostnames.size() != proposal.claims.size()) {
    auto repaired = co_await read(id);
    if (repaired) co_await s.publish(*repaired, change, position);
    failConflict("hostname taken");
  }
  co_await s.publish(proposal.manifest, change, position);
  co_return proposal.manifest;
}

kj::Promise<std::variant<bool, LateRevision>> TenantStore::changePair(
    const PairChange& pair, std::optional<Publication>& attempt) {
  const auto& id = pair.before ? pair.before->tenantId : pair.after->tenantId;
  if (auto done = co_await state->write(id, pair, attempt)) {
    if (auto late = std::get_if<LateRevision>(&*done)) co_return *late;
    co_return false;
  }
  // A new pair still needs the immutable claim. publishHints finishes
  // that publication only after the winner is known. A withdrawal is final.
  if (!pair.after) {
    co_await state->publish(attempt->revision.manifest, attempt->revision.change, attempt->changeKey);
  }
  co_return true;
}

kj::Promise<CommitResult> TenantStore::removeAfterPurge(state::NamespaceRegistration completed,
    std::optional<Publication>& attempt) {
  auto& s = *state;
  if (auto done = co_await s.write(completed.tenantId, completed, attempt)) co_return std::move(*done);
  co_await s.publish(attempt->revision.manifest, attempt->revision.change, attempt->changeKey);
  co_return attempt->revision.manifest;
}

kj::Promise<TenantPage> TenantStore::list(std::string continuation, uint32_t limit) {
  KJ_REQUIRE(limit > 0, "empty page size");
  // The caller owns the scan across administrative page requests.
  ListingProgress progress;
  if (!continuation.empty()) progress.advance(continuation);
  auto page = co_await state->storage.list(continuation, limit);
  progress.advance(page.continuation);
  KJ_REQUIRE(page.tenantIds.size() <= limit, "oversized tenant page");
  TenantPage result{{}, std::move(page.continuation)};
  for (auto& id: page.tenantIds) {
    if (state::validTenantId(id) && !(co_await state->storage.deleted(id))) {
      result.tenantIds.push_back(std::move(id));
    }
  }
  co_return result;
}

}  // namespace coworkerd::control
