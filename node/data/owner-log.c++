#include "owner-log.h"
#include "owner-recovery.h"
#include "upload-workers.h"

#include <kj/debug.h>

#include <algorithm>
#include <bit>
#include <deque>
#include <iterator>
#include <list>
#include <map>
#include <mutex>
#include <tuple>
#include <stdexcept>
#include <string_view>
#include <utility>

namespace coworkerd::data {
namespace {

uint32_t bigEndian(const char* p) {
  auto b = reinterpret_cast<const unsigned char*>(p);
  return (uint32_t(b[0]) << 24) | (uint32_t(b[1]) << 16) | (uint32_t(b[2]) << 8) | b[3];
}

constexpr size_t FRAME_HEADER = 24;

// Keep the original frames for replication. Only the last image of a page
// that survives the final SQLite commit marker contributes to the checksum.
struct Changes {
  uint32_t count;
  std::map<uint32_t, uint64_t> pages;
};

Changes changes(const CommitFrames& payload, const ltx::Sidecar& cache, const ltx::Checksums& sums) {
  auto size = payload.pageSize;
  if (!std::has_single_bit(size) || size < 512 || size > 65536 ||
      (cache.pageSize != 0 && cache.pageSize != size)) {
    throw std::invalid_argument("invalid SQLite page size");
  }
  const size_t stride = FRAME_HEADER + size;
  std::string_view frames = payload.frames;
  if (frames.empty() || frames.size() % stride != 0) {
    throw std::invalid_argument("incomplete SQLite frames");
  }

  const auto count = bigEndian(frames.data() + frames.size() - stride + 4);
  const auto lockPage = 0x40000000u / size + 1;
  Changes result{count, {}};
  while (!frames.empty()) {
    auto frame = frames.substr(frames.size() - stride);
    auto page = bigEndian(frame.data());
    auto marker = bigEndian(frame.data() + 4);
    if (page == 0 || page == lockPage || (marker != 0) != (frames.size() == payload.frames.size())) {
      throw std::invalid_argument("expected one SQLite commit");
    }
    if (page <= count && !result.pages.contains(page)) {
      result.pages[page] = sums.pageChecksum(page, frame.substr(FRAME_HEADER));
    }
    frames.remove_suffix(stride);
  }
  // Check growth before resizing. An implausible final marker must not
  // allocate a database-sized buffer, or produce an incomplete first log.
  for (uint64_t n = cache.checksums.size() + 1; n <= count; ++n) {
    if (n != lockPage && !result.pages.contains(n)) {
      throw std::invalid_argument("missing new SQLite page");
    }
  }
  return result;
}

uint64_t postChecksum(const ltx::Sidecar& cache, uint64_t checksum, const Changes& delta,
    const ltx::Checksums& sums) {
  auto& byPage = cache.checksums;
  for (size_t i = delta.count; i < byPage.size(); ++i) {
    if (i != 0x40000000u / cache.pageSize) checksum = sums.replacePage(checksum, byPage[i], 0);
  }
  for (auto [page, value] : delta.pages) {
    auto old = page > byPage.size() ? 0 : byPage[page - 1];
    checksum = sums.replacePage(checksum, old, value);
  }
  return checksum;
}

ltx::Sidecar recover(const RecoveredDatabase& db, Term term, ltx::Sidecar cache,
    OwnerIO& io, const ltx::Checksums& sums) {
  if (db.lastDiscardedTerm && term <= *db.lastDiscardedTerm) {
    throw std::invalid_argument("discarded suffix requires a later term");
  }
  if (db.pageSize < 512 || db.pageSize > 65536 || !std::has_single_bit(db.pageSize)) {
    throw std::invalid_argument("invalid recovered page size");
  }
  if (db.pageCount == 0) {
    // The first LTX file starts at 1 with a zero pre-checksum. Clearing
    // an existing database leaves a post-checksum and its position.
    auto expected = db.through == 0 ? 0 : sums.databaseChecksum(db.pageSize, {});
    if (db.checksum != expected) throw std::invalid_argument("wrong empty database checksum");
    return {db.pageSize, {}};
  }
  if (db.through == 0) throw std::invalid_argument("non-empty database without a commit");
  if (db.sidecarKept) {
    if (cache.pageSize != db.pageSize || cache.checksums.size() != db.pageCount ||
        sums.databaseChecksum(db.pageSize, cache.checksums) != db.checksum)
      throw std::runtime_error("wrong checksum of a kept database");
    return cache;
  }

  // The aggregate is an XOR. Swapping two cached entries preserves it
  // but corrupts a subsequent overwrite. The sidecar has no authenticated
  // binding to the recovered position, so establish each slot once from
  // the verified preimage, then update only touched slots on each append.
  cache.pageSize = db.pageSize;
  cache.checksums.assign(db.pageCount, 0);
  for (size_t i = 0; i < db.pageCount; ++i) {
    if (i == 0x40000000u / db.pageSize) continue;
    auto page = io.oldPage(db.through, i + 1);
    if (page.size() != db.pageSize) throw std::runtime_error("missing recovered database page");
    cache.checksums[i] = sums.pageChecksum(i + 1, page);
  }
  if (sums.databaseChecksum(db.pageSize, cache.checksums) != db.checksum) {
    throw std::runtime_error("wrong recovered database checksum");
  }
  return cache;
}

bool matches(rpc::Position::Reader pos, const Database& db, uint32_t shard, Term term) {
  auto s = pos.getShard();
  auto d = pos.getDatabase();
  auto ns = s.getNamespaceId();
  auto id = d.getObjectId();
  return s.getTerm() == term &&
      s.getShard() == shard && std::string_view(ns.begin(), ns.size()) == db.object.namespaceId &&
      d.getNumber() == db.number && std::string_view(id.begin(), id.size()) == db.object.objectId;
}

bool dataRange(const File& f) {
  return f.start > 0 && f.start <= f.end && !f.previousCut &&
      (f.kind == File::SMALL_LOG || f.kind == File::MERGED_LOG ||
          (f.kind == File::SNAPSHOT && f.start == 1));
}

// One node-wide charge from admission to bucket coverage. Keep the
// positions here, outside the log's lifetime, without retaining WAL bytes.
class UploadBudget final : public NodeUploadBudget {
  using Stream = std::tuple<std::string, std::string, uint32_t, Term>;
  static Stream stream(const Database& db, Term term) {
    return {db.object.namespaceId, db.object.objectId, db.number, term};
  }
  struct Debit {
    uint64_t bytes;
    // An inspected survivor can still be proven never published. Disk
    // inspection ends the interruption without changing that evidence.
    bool neverExposed = false, interrupted = false, recovered = false;
    // A store answer proved this record published while its bytes were
    // still on loan. Release them when that loan ends.
    bool deferredCoverage = false;
    FlushCheck check = nullptr;
  };
  enum class Check { NONE, SUFFIX, DELETION };
  enum class Deletion { NONE, PERSISTING, SETTLED, SUPERSEDED };
  struct Account {
    std::map<uint64_t, Debit> charges;
    uint64_t confirmed = 0, highWater = 0;
    uint64_t frozenFrom = 0, reservations = 0;
    Check check = Check::NONE;
    Deletion deletion = Deletion::NONE;
    bool sealed = false, fencePending = false;

    bool deleted() const { return deletion != Deletion::NONE; }
    bool settled() const { return deletion == Deletion::SETTLED || deletion == Deletion::SUPERSEDED; }
    bool checking() const { return check != Check::NONE; }
    bool deleting() const { return check == Check::DELETION || fencePending; }
    bool retired(uint64_t n) const { return deleted() || (frozenFrom && n >= frozenFrom); }
    bool frozen(uint64_t n) const { return deleting() || retired(n); }
    bool closed() const { return checking() || fencePending || deleted() || frozenFrom; }
    bool unused() const { return !reservations && charges.empty() && !closed(); }
    bool unpublished(uint64_t first, uint64_t last) const {
      if (!first || first > last || highWater != last || confirmed >= first) return false;
      auto pos = charges.lower_bound(first);
      for (uint64_t n = first;; ++n, ++pos) {
        if (pos == charges.end() || pos->first != n || !pos->second.neverExposed) return false;
        if (n == last) return true;
      }
    }
  };

  struct Hold final : NodeUploadHold {
    UploadBudget& node;
    Stream id;
    uint64_t bytes;
    uint64_t number = 0;
    bool landed = false, exposed = false;

    Hold(UploadBudget& node, Stream id, uint64_t bytes)
        : node(node), id(std::move(id)), bytes(bytes) {}
    ~Hold() {
      if (exposed) return;
      std::lock_guard lock(node.mutex);
      if (!number) {
        node.used -= bytes;
        auto it = node.accounts.find(id);
        --it->second.reservations;
        if (it->second.unused()) node.accounts.erase(it);
      } else if (auto it = node.accounts.find(id); it != node.accounts.end()) {
        auto& account = it->second;
        auto pos = account.charges.find(number);
        if (pos == account.charges.end()) return;
        if (!pos->second.deferredCoverage) {
          pos->second.neverExposed = true;
          pos->second.interrupted = !landed;
        } else if (!account.fencePending) {
          // Published, and teardown ends the log's loan. A deletion fence
          // that still waits on borrows settles the charge itself.
          node.used -= pos->second.bytes;
          account.charges.erase(pos);
          if (account.unused()) node.accounts.erase(it);
        }
      }
    }
    void commit(uint64_t n, std::optional<uint64_t> recordBytes) override {
      auto actual = recordBytes.value_or(bytes);
      std::lock_guard lock(node.mutex);
      if (number) throw std::invalid_argument("upload reservation already consumed");
      auto& account = node.accounts.at(id);
      // Fencing stops new admissions. A previously issued ticket can
      // still represent a committed SQLite write awaiting its callback.
      if (!n || actual > bytes || account.deleted() || account.frozenFrom ||
          !account.charges.emplace(n, Debit{actual}).second) {
        throw std::invalid_argument("invalid upload reservation or position");
      }
      --account.reservations;
      account.highWater = std::max(account.highWater, n);
      node.used -= bytes - actual;
      number = n;
    }
    void flushed() override {
      if (!number) throw std::invalid_argument("uncommitted hold");
      landed = true;
    }
    void expose() override {
      if (!landed) throw std::invalid_argument("unflushed commit");
      exposed = true;
    }
  };

  const uint64_t limit;
  uint64_t used = 0;
  mutable std::mutex mutex;
  std::map<Stream, Account> accounts;

public:
  explicit UploadBudget(uint64_t limit): limit(limit) {}

  uint64_t outstanding() const override {
    std::lock_guard lock(mutex);
    return used;
  }

  std::unique_ptr<NodeUploadHold> reserve(Database db, Term term, uint64_t bytes) override {
    std::lock_guard lock(mutex);
    if (used >= limit || bytes > limit - used) return nullptr;
    auto id = stream(db, term);
    auto& account = accounts[id];
    if (account.closed()) return nullptr;
    auto hold = std::make_unique<Hold>(*this, std::move(id), bytes);
    ++account.reservations;
    used += bytes;
    return hold;
  }

  void confirmed(const Database& db, Term term, uint64_t through) override {
    std::lock_guard lock(mutex);
    auto it = accounts.find(stream(db, term));
    if (it == accounts.end()) return;
    auto& account = it->second;
    // Preserve evidence of prior confirmations across the recovery waits.
    if (!account.deleted() && !account.charges.empty() && through <= account.charges.rbegin()->first) {
      account.confirmed = std::max(account.confirmed, through);
    }
  }

  void published(const FileKey& key) override {
    auto& f = key.file;
    if (!dataRange(f)) return;
    std::lock_guard lock(mutex);
    auto it = accounts.find(stream(key.database, f.term));
    if (it == accounts.end() || it->second.settled()) return;
    auto& charges = it->second.charges;
    for (auto pos = charges.lower_bound(f.start); pos != charges.end() && pos->first <= f.end; ++pos) {
      // The answer contradicts any evidence that the record never left.
      pos->second.deferredCoverage = true;
      pos->second.neverExposed = pos->second.interrupted = false;
    }
  }

  void covered(const FileKey& key) override {
    auto& f = key.file;
    if (!dataRange(f)) return;
    std::lock_guard lock(mutex);
    auto it = accounts.find(stream(key.database, f.term));
    if (it == accounts.end()) return;
    auto& account = it->second;
    // The deletion fence may have finished while its durable decision
    // still awaits a reply. A partner's independent publication settles
    // these exact positions even during that wait or a persistence retry.
    if (account.settled()) return;
    auto& bytes = account.charges;
    for (auto pos = bytes.lower_bound(f.start); pos != bytes.end() && pos->first <= f.end;) {
      if (account.fencePending) {
        // The log drops this record on its only store reply. Remember
        // that exact charge, without releasing bytes still on loan.
        pos->second.deferredCoverage = true;
        ++pos;
      } else {
        used -= pos->second.bytes;
        pos = bytes.erase(pos);
      }
    }
    if (account.unused()) accounts.erase(it);
  }

  void recover(const Database& db, Term term, uint64_t number, uint64_t bytes, bool confirmed,
      RecoveryExposure exposure) override {
    bool never = exposure == RecoveryExposure::NEVER_EXPOSED;
    if (!number || (never && confirmed)) throw std::invalid_argument("invalid recovered position");
    std::lock_guard lock(mutex);
    auto& account = accounts[stream(db, term)];
    if (account.frozen(number) || (never && number <= account.confirmed)) {
      throw std::invalid_argument("incompatible recovered position");
    }
    auto it = account.charges.find(number);
    if (it != account.charges.end()) {
      if (it->second.bytes != bytes || (number <= account.confirmed) != confirmed ||
          (never && !it->second.neverExposed)) {
        throw std::invalid_argument("conflicting recovered upload charge");
      }
      it->second.recovered = true;
      it->second.interrupted = false;
      it->second.check.reset();
      return;
    }
    // An existing prefix charge may be reattached during a suffix check.
    // Coverage may have settled it before we acquired the lock, even
    // if the operation has since finished. A sealed stream stays closed
    // to fresh imports while matching outstanding charges can reattach.
    if (account.closed()) throw std::invalid_argument("new charge on a closed stream");
    // Reopening under a smaller limit must preserve the entire debt.
    // New reservations wait for coverage to restore headroom.
    if (bytes > UINT64_MAX - used) throw std::overflow_error("recovered upload bytes overflow");
    // These imports require whole-suffix recovery. A single missing
    // on-disk record cannot independently release a reconstructed charge.
    account.charges.emplace(number, Debit{.bytes = bytes, .neverExposed = never, .recovered = true});
    account.highWater = std::max(account.highWater, number);
    if (confirmed) account.confirmed = std::max(account.confirmed, number);
    used += bytes;
  }

  kj::Promise<bool> prepareExposure(UploadRecord record, RecoveryPublisher& publisher) override {
    auto id = stream(record.database, record.term);
    auto pending = [&]() -> Debit* {
      auto it = accounts.find(id);
      if (it == accounts.end()) return nullptr;
      auto& account = it->second;
      if (account.checking() || account.frozen(record.number) ||
          (account.sealed && account.charges.contains(account.highWater))) return nullptr;
      auto pos = account.charges.find(record.number);
      if (pos == account.charges.end() || pos->second.bytes != record.recordBytes ||
          !pos->second.recovered || pos->second.interrupted) return nullptr;
      return &pos->second;
    };
    {
      std::lock_guard lock(mutex);
      if (!pending()) co_return false;
    }
    auto proof = co_await publisher.publishable(record);
    if (!proof.recoverable || proof.permanentMark ||
        (record.database.number && !proof.liveFacetBinding)) co_return false;
    {
      std::lock_guard lock(mutex);
      auto* debit = pending();
      if (!debit) co_return false;
      // A lost persistence reply is ambiguous. Block retirement once the
      // operation can reach disk, but do not authorize publication yet.
      debit->neverExposed = false;
    }
    co_await publisher.persistExposure(record);
    std::lock_guard lock(mutex);
    co_return pending() != nullptr;
  }

  FlushCheck interrupted(const Database& db, Term term, uint64_t number) override {
    std::lock_guard lock(mutex);
    auto it = accounts.find(stream(db, term));
    if (it == accounts.end() || it->second.deleted() || number <= it->second.confirmed) return nullptr;
    auto& charges = it->second.charges;
    auto pos = charges.find(number);
    // An individual absence must not break the evidence for a suffix.
    if (pos == charges.end() || !pos->second.interrupted ||
        (pos != charges.begin() && std::prev(pos)->second.neverExposed) ||
        number != it->second.highWater) return nullptr;
    auto& debit = pos->second;
    if (it->second.frozen(number)) {
      // A failed final verification keeps the same charge and seal.
      // Expose just its original check for an idempotent retry.
      if (it->second.checking() || it->second.frozenFrom != number) return nullptr;
      return debit.check;
    }
    if (!debit.check) {
      debit.check = std::make_shared<const UploadRecord>(db, term, number, debit.bytes);
    }
    return debit.check;
  }

  kj::Promise<void> reconcile(FlushCheck check, FlushRecovery& disk,
      SuffixRecovery& retirement) override {
    if (!check) throw std::invalid_argument("missing interrupted flush");
    co_await disk.settle(check);
    auto size = co_await disk.inspect(check);
    if (!size) {
      UnpublishedSuffix missing{check->database, check->term, check->number, check->number};
      if (co_await discard(missing, retirement, check)) co_return;
    }
    std::lock_guard lock(mutex);
    auto it = accounts.find(stream(check->database, check->term));
    if (it == accounts.end()) co_return;
    auto& account = it->second;
    auto pos = account.charges.find(check->number);
    if (pos == account.charges.end() || pos->second.check != check ||
        check->number != account.highWater || check->number <= account.confirmed) co_return;
    // Stale and duplicate answers above are harmless. A current check
    // whose discard did not complete must remain visible to recovery.
    if (!size || account.frozen(check->number)) {
      throw std::runtime_error("interrupted flush still charged, retry verification");
    }
    if (*size != pos->second.bytes) throw std::invalid_argument("wrong recovered record size");
    pos->second.recovered = true;
    pos->second.interrupted = false;
    pos->second.check.reset();
  }

  kj::Promise<bool> discardSuffix(UnpublishedSuffix suffix, SuffixRecovery& disk) override {
    return discard(std::move(suffix), disk, nullptr);
  }

  void recoverSuperseded(const OwnerEvidence& saved) override {
    KJ_REQUIRE(saved.registered && saved.deletion == DeletionBasis::SUPERSEDED &&
        saved.settled > saved.published && saved.settled >= saved.exposed &&
        saved.settled - std::max(saved.published, saved.exposed) <= 1, "missing cut settlement");
    std::lock_guard lock(mutex);
    auto& account = accounts[stream(saved.database, saved.term)];
    if (account.deletion == Deletion::SUPERSEDED && account.highWater == saved.settled &&
        account.frozenFrom == saved.published + 1) return;
    KJ_REQUIRE(!account.closed() && !account.reservations && account.confirmed <= saved.published &&
        (!account.highWater || account.highWater == saved.settled), "conflicting recovered owner");
    for (auto& [number, debit]: account.charges) {
      KJ_REQUIRE(number > saved.published && number <= saved.settled && debit.recovered &&
          !debit.interrupted && !debit.check, "unrelated owner charge");
    }
    account.highWater = saved.settled;
    account.frozenFrom = saved.published + 1;
    account.deletion = Deletion::SUPERSEDED;
    for (auto& [number, debit]: account.charges) used -= debit.bytes;
    account.charges.clear();
  }

  void reclaimed(const OwnerEvidence& saved) override {
    KJ_REQUIRE(saved.registered && saved.settled && saved.settled >= saved.published &&
        saved.settled >= saved.exposed && (saved.deletion == DeletionBasis::NAMESPACE ||
        saved.deletion == DeletionBasis::REGISTRATION_GONE), "missing namespace settlement");
    std::lock_guard lock(mutex);
    auto it = accounts.find(stream(saved.database, saved.term));
    if (it == accounts.end()) return;  // All records already covered.
    auto& account = it->second;
    KJ_REQUIRE(!account.reservations && !account.checking() && !account.fencePending &&
        account.highWater <= saved.settled && account.deletion != Deletion::SUPERSEDED,
        "unsettled namespace upload");
    // No exposure or publication is implied by a durable discard.
    account.highWater = saved.settled;
    account.deletion = Deletion::SETTLED;
    for (auto& [number, debit]: account.charges) used -= debit.bytes;
    account.charges.clear();
  }

  void recoverDeletion(const DeletedStream& target) override {
    if (!target.through) throw std::invalid_argument("missing deletion endpoint");
    std::lock_guard lock(mutex);
    auto& account = accounts[stream(target.database, target.term)];
    if (account.deleted() && account.deletion != Deletion::SUPERSEDED && account.highWater == target.through) return;
    if (account.closed() || account.reservations || account.highWater > target.through ||
        std::any_of(account.charges.begin(), account.charges.end(),
            [](auto& entry) { return !entry.second.recovered; })) {
      throw std::invalid_argument("conflicting deletion settlement");
    }
    // Independently covered records are absent from the recovered debt.
    // Restore the persisted endpoint without manufacturing a charge.
    account.highWater = target.through;
    account.deletion = Deletion::PERSISTING;
  }

  kj::Promise<bool> settleDeleted(Database db, Term term, DeletionRecovery& recovery) override {
    auto id = stream(db, term);
    DeletedStream target{std::move(db), term, 0};
    {
      std::lock_guard lock(mutex);
      auto it = accounts.find(id);
      if (it == accounts.end() || it->second.checking()) co_return false;
      auto& account = it->second;
      if (account.charges.empty() && !account.reservations && !account.fencePending &&
          account.deletion != Deletion::PERSISTING) co_return false;
      account.check = Check::DELETION;
      // A persisted decision already fenced the stream. A lost reply
      // and retry cannot create new borrows or delay coverage again.
      account.fencePending = !account.deleted();
    }
    auto finish = kj::defer([&]() {
      std::lock_guard lock(mutex);
      auto it = accounts.find(id);
      auto& account = it->second;
      account.check = Check::NONE;
      if (account.unused()) accounts.erase(it);
    });
    co_await recovery.fence(target.database, term);
    {
      std::lock_guard lock(mutex);
      auto& account = accounts.at(id);
      if (account.reservations) co_return false;
      account.fencePending = false;
      if (!account.highWater) co_return false;
      target.through = account.highWater;
      // The final borrow has ended. Independent store answers settle
      // their own charges now, even if the deletion lookup stalls. Keep
      // the stream closed and its final endpoint through that lookup.
      auto& charges = account.charges;
      for (auto pos = charges.begin(); pos != charges.end();) {
        if (pos->second.deferredCoverage) {
          used -= pos->second.bytes;
          pos = charges.erase(pos);
        } else {
          ++pos;
        }
      }
    }
    auto proof = co_await recovery.prove(target);
    if (auto mark = std::get_if<FacetKey>(&proof)) {
      if (!target.database.number || !mark->deleted || mark->database != target.database) co_return false;
    } else if (auto ns = std::get_if<NamespaceDeletion>(&proof)) {
      if (ns->namespaceId != target.database.object.namespaceId ||
          (ns->evidence != NamespaceDeletion::MARK &&
              ns->evidence != NamespaceDeletion::KNOWN_REGISTRATION_ABSENT)) co_return false;
    } else {
      co_return false;
    }
    {
      std::lock_guard lock(mutex);
      // A lost persistence reply remains retryable even when independent
      // coverage has already settled every charge.
      accounts.at(id).deletion = Deletion::PERSISTING;
    }
    co_await recovery.persist(target, std::move(proof));
    std::lock_guard lock(mutex);
    auto& account = accounts.at(id);
    account.deletion = Deletion::SETTLED;
    auto& charges = account.charges;
    for (auto& [number, debit] : charges) used -= debit.bytes;
    charges.clear();
    co_return true;
  }

private:
  kj::Promise<bool> discard(UnpublishedSuffix suffix, SuffixRecovery& disk, FlushCheck check) {
    auto id = stream(suffix.database, suffix.term);
    // Freeze this exact range across the waits. A concurrent probe, an
    // old disk answer or a late destructor cannot release it a second time.
    {
      std::lock_guard lock(mutex);
      auto it = accounts.find(id);
      if (it == accounts.end()) co_return false;
      auto& account = it->second;
      if (account.deleted() || account.fencePending || account.checking() || account.reservations ||
          (account.sealed && account.frozenFrom != suffix.first) ||
          !account.unpublished(suffix.first, suffix.last)) co_return false;
      if (check && account.charges.at(suffix.first).check != check) co_return false;
      account.frozenFrom = suffix.first;
      account.check = Check::SUFFIX;
    }
    auto finish = kj::defer([&]() {
      std::lock_guard lock(mutex);
      auto& account = accounts.at(id);
      account.check = Check::NONE;
      if (!account.sealed) account.frozenFrom = 0;
    });

    co_await disk.fence(suffix);
    auto reason = co_await disk.prove(suffix);
    if (reason != SuffixProof::PREDECESSOR_LOST &&
        !(reason == SuffixProof::FACET_CONFLICT && suffix.database.number != 0)) co_return false;
    auto prefix = co_await disk.retainedPrefix(suffix);
    if (prefix.permanentMark) {
      auto& mark = *prefix.permanentMark;
      if (!suffix.database.number || !mark.deleted || mark.database != suffix.database ||
          prefix.liveFacetBinding || !prefix.alreadyCovered) co_return false;
    } else {
      if (!prefix.recoverable) co_return false;
      if (suffix.database.number && suffix.first > 1 &&
          (!prefix.liveFacetBinding || reason == SuffixProof::FACET_CONFLICT)) co_return false;
    }
    {
      std::lock_guard lock(mutex);
      // A late confirmation or store receipt contradicts the evidence
      // used at entry. Recheck before authorizing irreversible work.
      auto& account = accounts.at(id);
      if (!account.unpublished(suffix.first, suffix.last)) co_return false;
      // A lost discard reply may mean the on-disk fence already exists.
      // Keep this term closed while recovery retries the same suffix.
      account.sealed = true;
    }
    co_await disk.invalidate(suffix);
    if (!co_await disk.verifyPrefix(suffix)) co_return false;

    std::lock_guard lock(mutex);
    auto& account = accounts.at(id);
    if (!account.unpublished(suffix.first, suffix.last)) co_return false;
    auto& charges = account.charges;
    auto boundary = charges.lower_bound(suffix.first);
    // This evidence covers the entire preceding prefix, even if a
    // partner got the answer and deletion has since swept the files.
    // Only the unexposed suffix was invalidated. A concurrent coverage
    // answer may already have settled some of the earlier charges.
    if (prefix.alreadyCovered) {
      for (auto it = charges.begin(); it != boundary;) {
        used -= it->second.bytes;
        it = charges.erase(it);
      }
    }
    for (auto it = boundary; it != charges.end();) {
      used -= it->second.bytes;
      it = charges.erase(it);
    }
    co_return true;
  }
};

// A single charge moves from the guard to the waiting commit without
// leaving the list. Reservations may be canceled or consumed out of order.
struct Ledger {
  struct Charge {
    uint64_t bytes;
    uint64_t since;
  };
  using Handle = std::list<Charge>::iterator;

  uint64_t bytes = 0, reserved = 0;
  std::list<Charge> charges;

  Pending pending(uint64_t now) const {
    return {bytes, charges.size(), charges.empty() ? 0 : now - charges.front().since};
  }

  Handle add(uint64_t size, uint64_t now) {
    auto handle = charges.insert(charges.end(), {size, now});
    bytes += size;
    ++reserved;
    return handle;
  }

  void release(Handle handle) {
    bytes -= handle->bytes;
    charges.erase(handle);
  }
};

}  // namespace

void markFacetMismatch(kj::Exception& error) {
  error.setDetail(FACET_MISMATCH_DETAIL, kj::heapArray<kj::byte>(0));
}
bool isFacetMismatch(const kj::Exception& error) {
  return error.getDetail(FACET_MISMATCH_DETAIL) != kj::none;
}

std::unique_ptr<NodeUploadBudget> makeNodeUploadBudget(uint64_t limitBytes) {
  return std::make_unique<UploadBudget>(limitBytes);
}

struct ConfirmationWatch {
  std::function<void(uint64_t)> update;
};

struct OwnerLog::State final : kj::TaskSet::ErrorHandler {
  struct Reservation final : PendingReservation {
    std::weak_ptr<Ledger> owner;
    Ledger::Handle charge;
    std::unique_ptr<NodeUploadHold> upload;

    Reservation(const std::shared_ptr<Ledger>& ledger, uint64_t bytes, uint64_t now,
        std::unique_ptr<NodeUploadHold> hold)
        : owner(ledger), charge(ledger->add(bytes, now)), upload(std::move(hold)) {}
    ~Reservation() {
      if (auto ledger = owner.lock()) {
        --ledger->reserved;
        ledger->release(charge);
      }
    }
    bool covers(const PendingAdmission& issuer, uint64_t bytes) const override {
      auto log = dynamic_cast<const OwnerLog*>(&issuer);
      return log && owner.lock() == log->state->ledger && bytes <= charge->bytes &&
          log->state->accepts() && !log->state->diskFailed && !log->state->registrationError;
    }
    std::unique_ptr<NodeUploadHold> consume(uint64_t number, uint64_t actual) {
      upload->commit(number, actual);
      auto ledger = owner.lock();
      ledger->bytes -= charge->bytes - actual;
      charge->bytes = actual;
      --ledger->reserved;
      owner.reset();
      return std::move(upload);
    }
  };

  struct Entry {
    // Destroyed after the frames, so a hold that returns capacity on
    // teardown does so only once they are gone.
    std::unique_ptr<NodeUploadHold> writing;
    // Only until it is in its file and was sent once. Then the file has it.
    std::shared_ptr<const Commit> commit;
    ReleasedEnd end;
    kj::Own<kj::PromiseFulfiller<Confirmation>> reply;
    Ledger::Handle charge;
    uint64_t deadline;
    bool landed = false;

    void protect() {
      if (writing) {
        writing->expose();
        writing.reset();
      }
    }
  };

  struct Attempt {
    bool running = false;
    uint64_t ticks = 0, refresh = 2;
    kj::Promise<void> operation{nullptr};
  };
  using Sends = std::map<uint64_t, Attempt>;
  struct Partner {
    // sent is the replay cursor. A stop, refusal or timer can rewind
    // it while earlier sends still have cumulative answers in flight.
    uint64_t durable, sent, highestSent = 0, notified = 0;
    std::optional<uint64_t> refused;
    Sends sends, retries;

    void retire(uint64_t through) {
      sends.erase(sends.begin(), sends.upper_bound(through));
      retries.erase(retries.begin(), retries.upper_bound(through));
    }

    explicit Partner(uint64_t through): durable(through), sent(through) {}
  };

  Database db;
  uint32_t shard;
  Term term;
  TermRecord record;
  const ltx::Checksums& sums;
  OwnerIO& io;
  NodeUploadBudget& node;
  PendingLimits limits;
  std::shared_ptr<Ledger> ledger = std::make_shared<Ledger>();
  ltx::Sidecar cache;
  uint64_t checksum;

  // Each prefix is cumulative. The tail includes confirmed entries until
  // the uploader verifies them. A pending flush is never uploadable.
  uint64_t bucket, confirmed, local;
  uint64_t lastWriteMs = io.monotonicMs();
  uint64_t flushed;
  uint64_t inFiles;  // through here the tail has no contents any more
  std::weak_ptr<const ConfirmationWatch> observer;
  std::multimap<uint64_t, kj::Own<kj::PromiseFulfiller<void>>> waiters;
  // A store answer can end past the flushed prefix. A snapshot includes
  // the unlogged tail (§11). Each later flush through this end settles.
  uint64_t covered;
  const bool bindingVerified;
  bool facetReady, registering = false;
  std::optional<kj::Exception> registrationError;
  bool retryScheduled = false;
  // A failed registration waits for the stream's timer. Later flushes
  // must not restart it early.
  bool registrationRetry = false;
  bool diskFailed = false, draining = false;
  std::deque<Entry> tail;
  std::map<std::string, Partner> partners;
  kj::TaskSet tasks{*this};

  State(Database database, TermRecord r, RecoveredDatabase recovered, ltx::Sidecar sidecar,
      PendingLimits bound, OwnerIO& io, const ltx::Checksums& sums, NodeUploadBudget& node)
      : db(std::move(database)), shard(r.shard.number), term{r.number}, record(std::move(r)),
        sums(sums), io(io), node(node), limits(bound),
        cache(recover(recovered, term, std::move(sidecar), io, sums)),
        checksum(recovered.checksum), bucket(recovered.through), confirmed(bucket), local(bucket),
        flushed(bucket), inFiles(bucket), covered(bucket), bindingVerified(db.number == 0 || recovered.facetBindingVerified),
        facetReady(db.number == 0) {
    if (term == 0 || record.shard.namespaceId != db.object.namespaceId ||
        record.confirmations > record.partners.size() ||
        (record.confirmations == 0) != record.partners.empty()) {
      throw std::invalid_argument("invalid owner term");
    }
    for (auto& name : record.partners) {
      if (name.empty() || name == record.owner.nodeId || !partners.try_emplace(name, bucket).second) {
        throw std::invalid_argument("invalid term partner");
      }
    }
  }

  ~State() {
    for (auto& entry : tail) {
      if (entry.reply) entry.reply->fulfill(Confirmation::NOT_CONFIRMED);
    }
  }

  Entry& at(uint64_t n) { return tail.at(n - bucket - 1); }
  uint64_t last() const { return bucket + tail.size(); }

  void taskFailed(kj::Exception&& error) override {
    KJ_LOG(ERROR, error);
  }

  bool leased() const { return io.openAndLeased(record); }
  // Takes records, also while the lease is in doubt.
  bool accepts() const { return !draining && leased() && io.mayConfirm(); }
  // Sends and confirms.
  bool active() const { return !draining && io.leaseHeld(record) && io.mayConfirm(); }

  void notify(const std::string& name, Partner& peer, bool repeat = false) {
    if (!bucket || (!repeat && bucket <= peer.notified) || !leased()) return;
    try {
      io.uploaded(name, db, term, bucket);
      peer.notified = bucket;
    } catch (...) {
      // Failure to notify one partner must not prevent the others from
      // getting either the notice or their next records.
      peer.notified = 0;
      scheduleRetry();
    }
  }

  void notify() {
    for (auto& [name, peer] : partners) notify(name, peer);
  }

  void scheduleRetry() {
    if (retryScheduled || !leased()) return;
    // Expect an ordinary local partner flush and reply within a second.
    // A slower round trip can overlap one retry. Keep that retry alive
    // even across multiple ticks. One timer serves the whole stream.
    constexpr uint64_t retryMs = 1000;
    auto now = io.monotonicMs();
    if (now == UINT64_MAX) return;
    auto wake = now + std::min(retryMs, UINT64_MAX - now);
    retryScheduled = true;
    tasks.add(io.waitUntil(wake).then([this]() {
      retryScheduled = false;
      if (!leased()) return;
      if (!facetReady) {
        registrationRetry = false;
        expose();
        return;
      }
      advance(supported());
      for (auto& [name, peer] : partners) {
        notify(name, peer);
        peer.refused.reset();
        peer.sent = std::max(peer.durable, bucket);
        peer.retire(peer.sent);
        if (!draining && peer.sent < local) send(name, peer, peer.retries, true);
      }
    }));
  }

  void updateHistory() {
    if (confirmed == last()) io.writesPending(false);
    if (auto watch = observer.lock()) watch->update(confirmed);
    auto end = waiters.upper_bound(confirmed);
    for (auto it = waiters.begin(); it != end; ++it) it->second->fulfill();
    waiters.erase(waiters.begin(), end);
  }

  void advance(uint64_t through) {
    auto previous = confirmed;
    while (confirmed < through) {
      auto& entry = at(confirmed + 1);
      entry.protect();
      auto onTime = io.monotonicMs() < entry.deadline;
      // Sample the owner's membership epoch on its lease clock for each
      // individual reply, after any waits and deadline work (§6.5).
      if (!active()) {
        // In doubt. The timer comes back to it.
        if (!draining) scheduleRetry();
        break;
      }
      entry.reply->fulfill(onTime ? Confirmation::CONFIRMED : Confirmation::NOT_CONFIRMED);
      ++confirmed;
      ledger->release(entry.charge);
      entry.reply = nullptr;
    }
    if (confirmed > previous) {
      node.confirmed(db, term, confirmed);
      updateHistory();
    }
  }

  // Settle the bucket's coverage through the contiguous flushed prefix,
  // even while registration is pending: a facet's entry precedes its
  // first upload (§2). Never pass a pending flush. Its entry stays in
  // the tail, so its node charge stays too.
  void settle(uint64_t from) {
    auto through = std::min(covered, flushed);
    from = std::min(from, bucket + 1);
    if (through > bucket) drop(through);
    // Return capacity only now that no send borrows the records and the
    // tail has dropped them. The node settles exact positions, even those
    // it still charges below the bucket. A log range names them.
    if (from <= through) node.covered({db, {File::SMALL_LOG, from, through, term}});
  }

  void drop(uint64_t through) {
    // The store answered in the live epoch. Expiry between individual
    // client replies cannot undo that coverage or confirm another request.
    advance(through);
    auto prior = confirmed;
    while (confirmed < through) {
      auto& entry = at(++confirmed);
      entry.protect();
      // The shard no longer takes votes for this term. A record in the
      // bucket stays with it all the same, so it still answers (§6.1).
      if (entry.reply) entry.reply->fulfill(io.monotonicMs() < entry.deadline && io.leaseHeld(record) ?
          Confirmation::CONFIRMED : Confirmation::NOT_CONFIRMED);
      ledger->release(entry.charge);
    }
    if (confirmed > prior) updateHistory();
    for (auto& [name, peer] : partners) {
      peer.retire(through);
      peer.refused.reset();
    }
    while (bucket < through) {
      tail.pop_front();
      ++bucket;
    }
    local = std::max(local, bucket);
    inFiles = std::max(inFiles, bucket);
    notify();
  }

  void acknowledge(const std::string& name, Partner& peer, uint64_t through) {
    if (through <= peer.durable || through > peer.highestSent) return;
    peer.durable = through;
    peer.sent = std::max(peer.sent, through);
    advance(supported());
    if (!draining && peer.sent < local) send(name, peer, peer.sends);
  }

  uint64_t supported() const {
    if (partners.empty() && bindingVerified) return flushed;
    // Each partner contributes once at every position in its prefix.
    // Once a position lacks support, no later position can have it.
    auto prefix = confirmed;
    while (prefix < local) {
      auto votes = std::count_if(partners.begin(), partners.end(), [&](auto& p) {
        return p.second.durable > prefix;
      });
      if (votes < record.confirmations) break;
      ++prefix;
    }
    return prefix;
  }

  // Records that are sent again. One job reads a whole window.
  struct Reading {
    struct Files {
      RecordReader read;
      std::vector<std::shared_ptr<const Commit>> records;
    };
    uint64_t first, last;
    std::shared_ptr<Files> files;  // the job has it too
    kj::ForkedPromise<void> done;
  };
  std::shared_ptr<Reading> read(uint64_t first, uint64_t last) {
    auto files = std::make_shared<Reading::Files>(Reading::Files{io.records(), {}});
    auto done = io.readFiles([files, first, last] {
      for (auto n = first; n <= last; ++n) files->records.push_back(files->read(n));
    });
    return std::make_shared<Reading>(Reading{first, last, std::move(files), done.fork()});
  }

  kj::Promise<void> transmit(const std::string& name, std::shared_ptr<const Commit> commit) {
    // The transport borrows the immutable bytes until completion or
    // cancellation. Cancel covered operations before returning capacity.
    // Evidence changes between attempts, the commit itself never does.
    auto sending = kj::evalNow([&]() { return io.send(name, *commit, commit->number - 1 == bucket); });
    return sending.attach(std::move(commit));
  }

  kj::Promise<void> transmit(std::string name, uint64_t number, std::shared_ptr<Reading> reading) {
    try {
      co_await reading->done.addBranch();
    } catch (const kj::Exception& error) {
      KJ_LOG(ERROR, "cannot read an owner record again", number, error);
      co_return;
    }
    if (number <= bucket || !active()) co_return;
    auto commit = reading->files->records.at(number - reading->first);
    reading = nullptr;
    if (!commit) {
      KJ_LOG(ERROR, "an owner record is gone before the bucket has it", number, bucket);
      co_return;
    }
    co_await transmit(name, std::move(commit));
  }

  void send(const std::string& name, Partner& peer, Sends& operations, bool timer = false) {
    // Keep each destination moving independently. A returning partner
    // can be thousands of positions behind. Replaying that entire suffix
    // on every tick starves the live peer on the shared event loops.
    constexpr uint64_t window = 8;
    std::shared_ptr<Reading> reading;
    auto base = std::max({peer.durable, bucket, peer.refused.value_or(0)});
    peer.sent = std::max(peer.sent, base);
    while (peer.sent < local && (base >= confirmed || peer.sent - base < window) && active()) {
      auto number = ++peer.sent;
      auto* flight = &operations[peer.sent];
      if (flight->running) {
        // A refusal never cancels a healthy transfer or advances its
        // timer. If both attempts stall, back off between replacements
        // of the original while leaving the retry alive.
        if (!timer || ++flight->ticks < flight->refresh) continue;
        flight->ticks = 0;
        flight->refresh += std::min(flight->refresh, UINT64_MAX - flight->refresh);
        flight = &peer.sends[peer.sent];
        flight->operation = nullptr;
      }
      flight->ticks = 0;
      flight->refresh = 2;
      flight->running = true;
      peer.highestSent = std::max(peer.highestSent, number);
      auto& commit = at(number).commit;
      if (!commit && (!reading || number > reading->last))
        reading = read(number, std::min(number + window - 1, inFiles));
      auto sending = commit ? transmit(name, commit) : transmit(name, number, reading);
      auto attempt = sending.catch_([](kj::Exception&&) {
        // A disconnect contributes no vote. Retry from the durable prefix.
      });
      flight->operation = attempt.then([flight]() { flight->running = false; }).eagerlyEvaluate(nullptr);
    }
    if (local > std::max(peer.durable, bucket)) scheduleRetry();
  }

  void landed(uint64_t number) {
    auto& entry = at(number);
    entry.writing->flushed();
    entry.landed = true;
    if (number != flushed + 1) return;
    do { ++flushed; } while (flushed < last() && at(flushed + 1).landed);
    settle(bucket + 1);
    // With an exact binding, a single node need not await a second
    // registry lookup to confirm locally. Publication still waits.
    if (partners.empty() && bindingVerified) advance(flushed);
    expose();
  }

  void expose() {
    // This prefix feeds both peer sends and the uploader. Hold all later
    // flushes behind the first until the adapter proves the facet entry.
    // A failed attempt waits for the stream's timer. A drain starts no
    // registration once the bucket settled every admitted commit.
    if (!facetReady) {
      if (registering || registrationError || registrationRetry || !leased() ||
          (draining && tail.empty())) return;
      registering = true;
      auto registration = kj::evalNow([this]() { return io.ensureFacet(db, term); });
      tasks.add(registration.then([this]() {
        registering = false;
        if (!leased()) return;
        facetReady = true;
        expose();
      }, [this](kj::Exception&& error) {
        registering = false;
        // Only a proved mismatch of the entry is permanent. A lost reply,
        // a store timeout or a server error retries on the stream's timer.
        if (!isFacetMismatch(error)) {
          registrationRetry = true;
          scheduleRetry();
          return;
        }
        registrationError.emplace(kj::mv(error));
        for (auto& entry : tail) {
          if (entry.reply) {
            entry.reply->reject(KJ_EXCEPTION(FAILED, "post-commit NOT_CONFIRMED",
                registrationError->getDescription()));
          }
        }
      }));
      return;
    }

    while (local < flushed) at(++local).protect();
    if (partners.empty()) {
      if (!bindingVerified) advance(local);
    } else if (!draining) {
      // A stream opened mid-history starts with the verified recovered
      // bucket prefix. Give partners evidence before sending its suffix.
      notify();
      for (auto& [name, peer] : partners) send(name, peer, peer.sends);
    }
    // Not even an absent partner keeps them here. It gets them from the files.
    while (inFiles < local) at(++inFiles).commit = nullptr;
  }
};

kj::Promise<void> OwnerIO::readFiles(std::function<void()> work) {
  return StagingWorkers::packers().submit(std::move(work));
}

OwnerLog::OwnerLog(Database database, TermRecord term, RecoveredDatabase recovered,
    ltx::Sidecar cache, PendingLimits limits, OwnerIO& io, const ltx::Checksums& sums,
    NodeUploadBudget& node)
    : state(std::make_unique<State>(std::move(database), std::move(term), recovered,
          std::move(cache), limits, io, sums, node)) {}

OwnerLog::~OwnerLog() = default;

uint64_t OwnerLog::confirmedThrough(const Database& db, Term term) const {
  KJ_REQUIRE(state->db == db && state->term == term, "unrelated confirmation position");
  return state->confirmed;
}

std::shared_ptr<const ConfirmationWatch> OwnerLog::observeConfirmed(
    const Database& db, Term term, std::function<void(uint64_t)> observe) {
  KJ_REQUIRE(state->db == db && state->term == term && state->observer.expired() && observe,
      "unrelated or duplicate confirmation observer");
  auto watch = std::make_shared<const ConfirmationWatch>(ConfirmationWatch{std::move(observe)});
  state->observer = watch;
  return watch;
}

kj::Promise<void> OwnerLog::reached(const Database& db, Term term, uint64_t through) {
  KJ_REQUIRE(state->db == db && state->term == term, "unrelated confirmation position");
  if (through <= state->confirmed) return kj::READY_NOW;
  auto paf = kj::newPromiseAndFulfiller<void>();
  // Timed-out handoffs must not accumulate on a stalled confirmation.
  for (auto it = state->waiters.begin(); it != state->waiters.end();) {
    if (it->second->isWaiting()) ++it;
    else it = state->waiters.erase(it);
  }
  state->waiters.emplace(through, kj::mv(paf.fulfiller));
  return kj::mv(paf.promise);
}

uint64_t OwnerLog::monotonicMs() const { return state->io.monotonicMs(); }

Pending OwnerLog::pending() const {
  return state->ledger->pending(monotonicMs());
}

Pending OwnerLog::unconfirmed() const {
  const auto& s = *state;
  Pending result{};
  const auto now = s.io.monotonicMs();
  // Confirmed records may still be awaiting upload. Their ledger
  // charges have already been released, so stop at the confirmed prefix.
  for (auto n = s.last(); n > s.confirmed; --n) {
    auto& charge = *s.tail.at(n - s.bucket - 1).charge;
    ++result.count;
    result.bytes += charge.bytes;
    result.oldestAgeMs = std::max(result.oldestAgeMs, now - charge.since);
  }
  return result;
}

void OwnerLog::stopConfirming() {
  auto& s = *state;
  if (s.draining) return;
  s.draining = true;
  for (auto& [name, peer] : s.partners) peer.retire(UINT64_MAX);
  for (auto& entry : s.tail) {
    if (entry.reply) {
      entry.reply->fulfill(Confirmation::NOT_CONFIRMED);
      entry.reply = nullptr;
    }
  }
}

bool OwnerLog::confirming() const { return !state->draining; }

bool OwnerLog::answering() const {
  return std::ranges::any_of(state->tail, [](auto& entry) {
    return entry.reply.get() != nullptr && entry.reply->isWaiting();
  });
}

bool OwnerLog::granted() const { return state->ledger->reserved; }

bool OwnerLog::drained() const {
  auto& s = *state;
  return s.draining && s.tail.empty() && !s.registering && !s.ledger->reserved && s.leased();
}

Admission OwnerLog::reserve(uint64_t bytes) {
  auto& s = *state;
  if (!s.accepts() || s.diskFailed || s.registrationError) return Refusal::TERM_INACTIVE;
  auto now = s.io.monotonicMs();
  auto p = s.ledger->pending(now);
  if (p.bytes >= s.limits.bytes || bytes > s.limits.bytes - p.bytes) return Refusal::PENDING_BYTES;
  if (p.count >= s.limits.count || s.ledger->reserved >= UINT64_MAX - s.last()) {
    return Refusal::PENDING_COUNT;
  }
  if (p.count && p.oldestAgeMs >= s.limits.ageMs) return Refusal::PENDING_AGE;
  auto hold = s.node.reserve(s.db, s.term, bytes);
  if (!hold) return Refusal::NODE_UNUPLOADED_BYTES;
  return std::make_unique<State::Reservation>(s.ledger, bytes, now, std::move(hold));
}

kj::Promise<Confirmation> OwnerLog::append(Ticket ticket, CommitFrames frames, uint64_t deadlineMs) {
  auto& s = *state;
  auto hold = dynamic_cast<State::Reservation*>(ticket.get());
  auto actual = s.io.recordBytes(frames);
  if (!hold || hold->owner.lock() != s.ledger || hold->charge->bytes < actual) {
    throw std::invalid_argument("expected this owner's live reservation for the entire commit");
  }
  if (s.db.number != 0 && frames.alarmDueUnixMs) {
    throw std::invalid_argument("only the root database can set an alarm");
  }
  auto delta = changes(frames, s.cache, s.sums);
  auto written = s.io.monotonicMs();
  auto checksum = postChecksum(s.cache, s.checksum, delta, s.sums);
  auto n = s.last() + 1;
  const auto pages = bigEndian(frames.frames.data() + frames.frames.size() -
      (FRAME_HEADER + frames.pageSize) + 4);
  const ReleasedEnd end{frames.pageSize, checksum, pages, frames.unixMs, frames.alarmDueUnixMs};
  auto commit = std::make_shared<const Commit>(Commit{
    s.db, s.shard, s.term, n, s.checksum, checksum, std::move(frames)});
  auto reply = kj::newPromiseAndFulfiller<Confirmation>();
  auto& cache = s.cache.checksums;
  if (delta.count > cache.capacity()) cache.reserve(std::max<size_t>(delta.count, cache.capacity() * 2));
  s.tail.push_back({nullptr, commit, end, kj::mv(reply.fulfiller), hold->charge, deadlineMs});
  try {
    s.tail.back().writing = hold->consume(n, actual);
  } catch (...) {
    s.tail.pop_back();
    throw;
  }
  cache.resize(delta.count);
  for (auto [page, value] : delta.pages) cache[page - 1] = value;
  s.checksum = checksum;
  s.lastWriteMs = written;
  if (n == s.confirmed + 1) s.io.writesPending(true);

  // From here on, a timeout means possibly written. A client retry must
  // be idempotent. Neither the local operation nor replication belongs to
  // the request's promise, and the number is never reissued.
  auto flush = kj::evalNow([&]() { return s.io.flush(*commit); });
  s.tasks.add(flush.then([&s, n]() { s.landed(n); }, [&s, n](kj::Exception&& error) {
    // Keep the hole until recovery. No later record can pass it.
    s.diskFailed = true;
    s.io.flushFailed(*s.at(n).commit, error);
    if (auto& reply = s.at(n).reply) reply->fulfill(Confirmation::NOT_CONFIRMED);
  }));
  if (s.draining || deadlineMs <= s.io.monotonicMs()) return Confirmation::NOT_CONFIRMED;
  return reply.promise.exclusiveJoin(s.io.waitUntil(deadlineMs).then([]() {
    return Confirmation::NOT_CONFIRMED;
  }));
}

void OwnerLog::confirm(std::string name, rpc::Position::Reader pos) {
  auto& s = *state;
  if (!matches(pos, s.db, s.shard, s.term) || !s.active()) return;
  auto it = s.partners.find(name);
  if (it != s.partners.end()) s.acknowledge(name, it->second, pos.getCommit());
}

void OwnerLog::partnerStopping(const std::string& partner) {
  auto& s = *state;
  if (!s.partners.contains(partner) || s.partners.size() <= s.record.confirmations ||
      s.confirmed >= s.local || !s.active()) return;
  for (auto& [name, peer]: s.partners) {
    if (name == partner) continue;
    // Only the partner's durable prefix or a bucket upload covers a
    // position. Reuse the bounded retry slot and keep live sends intact.
    peer.sent = std::max(peer.durable, s.bucket);
    s.send(name, peer, peer.retries);
  }
}

void OwnerLog::uploaded(const FileKey& key) {
  auto& s = *state;
  auto& f = key.file;
  // The caller has the store's answer and made all required alarm hints
  // durable before the file. A gap, a future position or an expired
  // lease proves no prefix. The end can pass a flush still in progress.
  if (key.database != s.db || f.term != s.term || !dataRange(f) ||
      f.end <= s.covered || f.end > s.last() || f.start > s.covered + 1 || !s.leased()) return;
  s.node.published(key);
  s.covered = f.end;
  s.settle(f.start);
}

void OwnerLog::resume(std::string name, rpc::Position::Reader pos, ResumeReason reason) {
  auto& s = *state;
  auto it = s.partners.find(name);
  auto through = pos.getCommit();
  if (it == s.partners.end() || !matches(pos, s.db, s.shard, s.term) ||
      !s.facetReady || through > s.local || !s.active()) return;
  auto& peer = it->second;
  // Its machine lost its power before the last records reached the disk.
  // Send them again. What was confirmed stays confirmed.
  if (through < peer.durable) {
    peer.durable = through;
    reason = ResumeReason::RECONNECTED;
  }
  // A refusal only locates a gap. Coalesce identical or older reports
  // until progress, new bucket evidence or the next retry interval.
  auto cursor = std::max({through, s.bucket, peer.durable});
  if (reason == ResumeReason::RECONNECTED) {
    peer.retire(UINT64_MAX);
    peer.refused.reset();
  } else if (peer.refused && cursor <= *peer.refused) {
    return;
  }
  if (cursor < s.local) peer.refused = cursor;
  if (through < s.bucket) s.notify(name, peer, true);
  peer.sent = cursor;
  s.send(name, peer, peer.retries);
}

const std::vector<uint64_t>& OwnerLog::pageChecksums() const { return state->cache.checksums; }

OwnerLog::Publication OwnerLog::publication() const {
  auto& s = *state;
  return {s.local, s.confirmed, s.lastWriteMs, uint64_t{s.cache.pageSize} * s.cache.checksums.size()};
}

OwnerLog::ReleasedEnd OwnerLog::releasedEnd(const Database& db, Term term, uint64_t position) const {
  auto& s = *state;
  if (s.draining && s.diskFailed) throw std::runtime_error("cannot drain a failed local flush");
  if (s.registrationError) kj::throwRecoverableException(s.registrationError->clone());
  KJ_REQUIRE(position > s.bucket && position <= s.local, "unreleased publication boundary");
  KJ_REQUIRE(s.db == db && s.term == term, "unrelated publication boundary");
  return s.at(position).end;
}

std::vector<uint64_t> OwnerLog::unuploaded(uint64_t after, uint32_t limit) const {
  auto& s = *state;
  if (s.draining && s.diskFailed) throw std::runtime_error("cannot drain a failed local flush");
  if (s.registrationError) kj::throwRecoverableException(s.registrationError->clone());
  std::vector<uint64_t> result;
  auto cursor = std::max(s.bucket, after);
  if (cursor >= s.local) return result;
  auto count = std::min<uint64_t>(limit, s.local - cursor);
  result.reserve(count);
  for (uint64_t i = 0; i < count; ++i) result.push_back(++cursor);
  return result;
}

}  // namespace coworkerd::data
