#include "lazy-open.h"
#include "upload-pruning.h"

#include <kj/debug.h>

#include <algorithm>
#include <bit>
#include <utility>

namespace coworkerd::data {
namespace {

struct Directory {
  ReadPlan plan;
  std::vector<ListedObject> objects;
};

struct Attempt {
  OpenStore& store;
  LocalDatabase& local;
  Database db;
  Term term;
  Handoff handoff;
  const ReadRules& rules;
  const ltx::Codec& codec;
  const ltx::Checksums& sums;
  FirstOpen install;

  void live() const {
    KJ_REQUIRE(local.openAndLeased(term), "database open lost its grant");
  }

  kj::Promise<void> authority() const {
    live();
    if (db.number) {
      bool deleted = co_await store.facetDeleted({db, true});
      live();
      KJ_REQUIRE(!deleted, "facet permanently deleted");
    }
    bool current = co_await store.latest(term);
    live();
    KJ_REQUIRE(current, "database owner replaced");
  }

  // A gap among late old uploads cannot prevent re-sending an intent.
  // If that exact cut is absent, resolve only after the conditional PUT.
  kj::Promise<Directory> scan(std::optional<File> pending = {}) const {
    const auto prefix = databasePrefix(db);
    for (unsigned pass = 0;; ++pass) {
      auto planner = rules.newPlanner();
      std::vector<ListedObject> objects;
      bool found = false;
      ListingProgress progress;
      std::string cursor;
      do {
        live();
        auto page = co_await store.list(db, std::move(cursor));
        live();
        progress.advance(page.nextToken);
        requireStorage(page.commonPrefixes.empty(), "grouped database listing");
        for (auto& item : page.objects) {
          requireStorage(item.key.starts_with(prefix), "foreign database key");
          auto name = std::string_view(item.key).substr(prefix.size());
          auto file = parseFileName(name);
          if (!file) continue;
          KJ_REQUIRE(file->term <= term, "newer database owner");
          requireStorage(objects.empty() || objects.back().key < item.key, "unordered database listing");
          if (pending && file->kind == File::CUT && file->term == term) {
            KJ_REQUIRE(*pending == *file, "different cut for this term");
            found = true;
          }
          planner->add({&name, 1});
          item.pageDateUnixMs = page.dateUnixMs;
          objects.push_back(std::move(item));
        }
        cursor = std::move(page.nextToken);
      } while (!cursor.empty());
      if (pending && !found) co_return Directory{};
      while (planner->repeat()) {
        for (const auto& item : objects) {
          auto name = std::string_view(item.key).substr(prefix.size());
          planner->add({&name, 1});
        }
      }
      auto result = planner->finish();
      if (auto failure = std::get_if<ReadFailure>(&result)) {
        if (failure->reason == ReadFailure::GAP && pass == 0) continue;
        KJ_FAIL_REQUIRE("broken database history", unsigned(failure->reason), failure->through);
      }
      co_return Directory{std::get<ReadPlan>(std::move(result)), std::move(objects)};
    }
  }

  kj::Promise<Directory> select(File& cut) const {
    live();
    auto sent = local.sentCut(term);
    auto answered = local.answeredCut();
    if (answered && answered->term != term && handoff != Handoff::SAME_PROCESS) answered.reset();
    if (db.number && !sent && !answered) {
      auto decision = co_await store.beforeFirstCut();
      live();
      KJ_REQUIRE(decision == FacetOpening::MAY_CHOOSE_CUT, "facet closed before cut");
    }
    if (db.number && (sent || answered)) co_await authority();
    auto directory = co_await scan(sent);
    live();
    auto& plan = directory.plan;
    auto head = plan.cutChain.empty() ? nullptr : &plan.cutChain.front();
    if (answered) {
      cut = *answered;
      KJ_REQUIRE(cut.kind == File::CUT && cut.term <= term && (!sent || *sent == cut),
          "inconsistent holder answer");
      KJ_REQUIRE((head && *head == cut) ||
          ((!head || head->term < cut.term) && plan.snapshot &&
              plan.snapshot->term >= cut.term && plan.snapshot->end >= cut.start),
          "lost opening boundary");
      co_return directory;
    }
    if (head && head->term == term) {
      KJ_REQUIRE(!sent || *sent == *head, "conflicting opening cut");
      cut = *head;
      co_await authority();
      if (!sent) local.rememberCut(cut);
    } else {
      if (sent) {
        cut = *sent;
      } else {
        KJ_REQUIRE(plan.through != UINT64_MAX, "database position exhausted");
        auto next = plan.through + 1;
        cut = {File::CUT, next, next, term};
        for (const auto& prior : plan.cutChain) {
          if (prior.start < next) {
            cut.previousCut = prior.term;
            break;
          }
        }
      }
      KJ_REQUIRE(cut.kind == File::CUT && cut.term == term, "foreign cut intent");
      co_await authority();
      if (!sent) local.rememberCut(cut);
      live();
      auto result = co_await store.createCutOnce({db, cut});
      live();
      requireStorage(result.created || result.status == 409 || result.status == 412,
          "uncertain cut creation");
      directory = {};  // release the provisional capture before the second LIST
      directory = co_await scan();
      requireStorage(!plan.cutChain.empty() && plan.cutChain.front() == cut, "opening cut unconfirmed");
      co_await authority();
    }
    live();
    local.acknowledgeCut(cut);
    co_return directory;
  }

  kj::Promise<OpenedDatabase> run() const;
};

// Replay keeps one checksum per page. Only a serving open writes page bytes.
struct Image {
  const Attempt& a;
  uint32_t size = 0;
  std::vector<uint64_t> slots;
  uint64_t through = 0, checksum = 0;

  // A retained checksum or a matching number alone is not evidence of
  // membership. Require the exact verified endpoint and its immutable
  // listing identity. A different merge/snapshot can force a full replay.
  bool recover(const ReadPlan& plan, const std::vector<ListedObject>& listing) {
    if (a.handoff != Handoff::PROCESS_RESTART) return false;
    auto record = a.local.recorded();
    if (!record) return false;
    const auto& [position, endpoint] = *record;
    if (!position.term.generation || !position.term.number || position.term > a.term ||
        position.through > plan.through) return false;
    if (position.through) {
      if (!endpoint || endpoint->key.database != a.db || endpoint->etag.empty()) return false;
      auto& file = endpoint->key.file;
      if (file.term != position.term || file.end != position.through ||
          endpoint->checksum != position.checksum ||
          (plan.snapshot != file && std::ranges::find(plan.logs, file) == plan.logs.end())) return false;
      auto name = key(FileKey{a.db, file});
      auto item = std::ranges::lower_bound(listing, name, {}, &ListedObject::key);
      if (item == listing.end() || item->key != name || item->etag != endpoint->etag ||
          !item->size || item->size != endpoint->bytes) return false;
    } else if (endpoint || position.checksum) {
      return false;
    }
    auto pin = a.local.truncateAndVerify(position);
    if (!pin || !pin->pages) return false;
    if (endpoint) {
      if (pin->pageSize != endpoint->pageSize || pin->pageCount != endpoint->pageCount ||
          pin->pageSize < 512 || pin->pageSize > 65536 || !std::has_single_bit(pin->pageSize))
        return false;
    } else if (pin->pageCount) return false;

    // Rebuild every slot from the pin. A sidecar written before a swap
    // can have the right total and the wrong checksum for both pages.
    std::vector<uint64_t> rebuilt;
    auto lock = endpoint ? 0x40000000u / pin->pageSize + 1 : 0;
    bool complete = true;
    pin->pages([&](uint32_t n, std::string_view bytes) {
      if (rebuilt.size() + 1 == lock) rebuilt.push_back(0);
      if (!complete || n != rebuilt.size() + 1 || n > pin->pageCount ||
          bytes.size() != pin->pageSize) {
        complete = false;
        return;
      }
      rebuilt.push_back(a.sums.pageChecksum(n, bytes));
    });
    if (pin->pageCount == lock && rebuilt.size() + 1 == lock) rebuilt.push_back(0);
    if (!complete || rebuilt.size() != pin->pageCount) return false;
    if (endpoint && a.sums.databaseChecksum(pin->pageSize, rebuilt) != position.checksum) return false;
    slots = std::move(rebuilt);
    size = endpoint ? pin->pageSize : 0;
    through = position.through;
    checksum = position.checksum;
    return true;
  }

  kj::Promise<void> apply(const File& file, const ListedObject& item) {
    const auto previous = checksum;
    uint32_t width = 0, last = 0;
    size_t changed = 0;
    auto page = [&](uint32_t n, std::string_view bytes) {
      a.live();
      if (!width) {
        KJ_REQUIRE(bytes.size() >= 512 && bytes.size() <= 65536 && std::has_single_bit(bytes.size()));
        width = bytes.size();
        if (size != width || file.start == 1) {
          slots.clear();
          checksum = a.sums.databaseChecksum(width, {});
        }
      }
      auto lock = 0x40000000u / width + 1;
      KJ_REQUIRE(n > last && n != lock && bytes.size() == width, "invalid page");
      if (n > slots.size()) {
        if (slots.size() + 1 == lock) slots.push_back(0);
        KJ_REQUIRE(n == slots.size() + 1, "missing new page");
        slots.push_back(0);
      }
      auto next = a.sums.pageChecksum(n, bytes);
      checksum = a.sums.replacePage(checksum, slots[n - 1], next);
      slots[n - 1] = next;
      if (a.install) a.local.stagePage(n, bytes);
      last = n;
      ++changed;
    };
    a.live();
    auto metadata = co_await a.store.read({a.db, file}, item, a.codec, page);
    a.live();
    const auto& h = metadata.header;
    KJ_REQUIRE(h.first && h.first - 1 <= through && through < h.last &&
        h.first == file.start && h.last == file.end && h.pageSize >= 512 &&
        h.pageSize <= 65536 && std::has_single_bit(h.pageSize) && (!width || width == h.pageSize) &&
        last <= h.pageCount, "wrong LTX header");
    KJ_REQUIRE(file.start != 1 || h.preChecksum == 0, "wrong initial checksum");
    KJ_REQUIRE(file.start != through + 1 || h.preChecksum == previous, "wrong predecessor");
    auto lock = 0x40000000u / h.pageSize + 1;
    if (size != h.pageSize || file.start == 1) {
      KJ_REQUIRE(changed == h.pageCount - (h.pageCount >= lock), "incomplete replacement image");
    } else {
      KJ_REQUIRE(slots.size() >= h.pageCount ||
          (h.pageCount == lock && slots.size() == lock - 1), "missing resulting pages");
    }
    // A sparse update touches only overwritten and dropped slots. A
    // committed truncation to zero retains the LTX empty-set checksum.
    if (!h.pageCount) {
      checksum = a.sums.databaseChecksum(h.pageSize, {});
    } else {
      for (size_t i = h.pageCount; i < slots.size(); ++i) {
        if (i + 1 != lock) checksum = a.sums.replacePage(checksum, slots[i], 0);
      }
    }
    slots.resize(h.pageCount);
    size = h.pageSize;
    KJ_REQUIRE(checksum == metadata.trailer.postChecksum, "wrong resulting checksum");
    through = file.end;
    if (a.install) a.local.finishFile(size, h.pageCount);
  }
};

kj::Promise<OpenedDatabase> Attempt::run() const {
  File cut{};
  auto directory = co_await select(cut);
  live();
  auto& plan = directory.plan;
  Image image{*this, 0, {}};
  if (install && !image.recover(plan, directory.objects)) local.reset();
  live();
  auto entry = [&](const File& file) -> const ListedObject& {
    auto name = key(FileKey{db, file});
    auto it = std::ranges::lower_bound(directory.objects, name, {}, &ListedObject::key);
    requireStorage(it != directory.objects.end() && it->key == name, "missing planned input");
    return *it;
  };
  std::vector<ListedObject> logs;
  if (plan.snapshot && plan.snapshot->end > image.through)
    co_await image.apply(*plan.snapshot, entry(*plan.snapshot));
  for (const auto& log : plan.logs) {
    logs.push_back(entry(log));
    if (log.end > image.through) co_await image.apply(log, logs.back());
  }
  KJ_REQUIRE(image.through == plan.through, "incomplete replay");
  live();
  if (install) co_await local.checkpoint();
  co_await authority();
  live();
  LocalPosition position{term, image.through, image.checksum};
  auto count = uint32_t(image.slots.size());
  if (install) {
    LocalCheckpoint saved{position, {}};
    if (plan.through) {
      const auto& end = plan.logs.empty() ? *plan.snapshot : plan.logs.back();
      const auto& item = entry(end);
      saved.position.term = end.term;
      saved.endpoint = VerifiedEndpoint{{db, end}, item.etag, item.size, image.checksum, image.size, count};
    }
    local.save(std::move(saved), {image.size, std::move(image.slots)});
    live();
    install(logs, plan);
    live();
    local.serve();
  }
  co_return OpenedDatabase{position, cut, image.size, count};
}

}  // namespace

uint64_t evictDatabases(std::span<const CachedDatabase> entries, uint64_t now, uint64_t idle,
    uint64_t budget) {
  uint64_t total = 0;
  std::vector<const CachedDatabase*> candidates;
  for (const auto& entry : entries) {
    KJ_REQUIRE(entry.bytes <= UINT64_MAX - total, "cache size overflow");
    total += entry.bytes;
    if (entry.idleSinceMs && *entry.idleSinceMs <= now && entry.published == entry.last &&
        !entry.local.openingNow()) candidates.push_back(&entry);
  }
  std::ranges::sort(candidates, {}, &CachedDatabase::idleSinceMs);
  for (const auto* entry : candidates) {
    if (total <= budget && now - *entry->idleSinceMs < idle) break;
    entry->local.evict();
    total -= entry->bytes;
  }
  return total;
}

// The last waiter cancels the operation. The holder, not the promise,
// remembers the dispatched cut. Failed opens never poison later attempts.
struct Opening {
  Database db;
  Term term;
  bool serving;
  kj::ForkedPromise<OpenedDatabase> result{nullptr};

  static kj::Promise<OpenedDatabase> start(Attempt a) {
    KJ_DEFER(a.local.opening.reset());
    co_await kj::evalLater([] {});
    co_return co_await a.run();
  }

  static kj::Promise<OpenedDatabase> join(Attempt a) {
    auto& slot = a.local.opening;
    if (auto current = slot.lock()) {
      KJ_REQUIRE(current->db == a.db && current->term == a.term, "different active open");
      if (!a.install || current->serving) return current->result.addBranch().attach(kj::mv(current));
      return current->result.addBranch().then([a = std::move(a)](OpenedDatabase) mutable {
        return join(std::move(a));
      }).attach(kj::mv(current));
    }
    auto shared = std::make_shared<Opening>();
    shared->db = a.db;
    shared->term = a.term;
    shared->serving = bool(a.install);
    slot = shared;
    shared->result = start(std::move(a)).fork();
    return shared->result.addBranch().attach(kj::mv(shared));
  }
};

kj::Promise<LocalPosition> openDatabase(OpenStore& store, LocalDatabase& local, Database db,
    Term term, Handoff handoff, const ReadRules& rules, const ltx::Codec& codec, FirstOpen install,
    const ltx::Checksums& sums) {
  KJ_REQUIRE(bool(install), "missing uploader callback");
  return Opening::join({store, local, std::move(db), term, handoff, rules, codec, sums, std::move(install)})
      .then([](OpenedDatabase opened) { return opened.position; });
}

kj::Promise<OpenedDatabase> measureDatabase(OpenStore& store, LocalDatabase& local, Database db,
    Term term, Handoff handoff, const ReadRules& rules, const ltx::Codec& codec, const ltx::Checksums& sums) {
  return Opening::join({store, local, std::move(db), term, handoff, rules, codec, sums, {}});
}

}  // namespace coworkerd::data
