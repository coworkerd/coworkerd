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
          ((!head || head->term < cut.term) && plan.snapshot && plan.snapshot->term >= cut.term && plan.snapshot->end >= cut.start),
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
      directory = co_await scan();
      requireStorage(!plan.cutChain.empty() && plan.cutChain.front() == cut, "opening cut unconfirmed");
      co_await authority();
    }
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

  kj::Promise<void> apply(const File& file, const ListedObject& item) {
    uint32_t width = 0, last = 0;
    size_t changed = 0;
    auto page = [&](uint32_t n, std::string_view bytes) {
      a.live();
      if (!width) {
        KJ_REQUIRE(bytes.size() >= 512 && bytes.size() <= 65536 && std::has_single_bit(bytes.size()));
        width = bytes.size();
        if (size != width || file.start == 1) slots.clear();
      }
      auto lock = 0x40000000u / width + 1;
      KJ_REQUIRE(n > last && n != lock && bytes.size() == width, "invalid page");
      if (n > slots.size()) {
        if (slots.size() + 1 == lock) slots.push_back(0);
        KJ_REQUIRE(n == slots.size() + 1, "missing new page");
        slots.push_back(0);
      }
      slots[n - 1] = a.sums.pageChecksum(n, bytes);
      if (a.install) a.local.stagePage(n, bytes);
      last = n;
      ++changed;
    };
    auto metadata = co_await a.store.read({a.db, file}, item, a.codec, page);
    a.live();
    const auto& h = metadata.header;
    KJ_REQUIRE(h.first == file.start && h.last == file.end && h.pageSize >= 512 &&
        h.pageSize <= 65536 && std::has_single_bit(h.pageSize) && (!width || width == h.pageSize) &&
        last <= h.pageCount, "wrong LTX header");
    KJ_REQUIRE(file.start != 1 || h.preChecksum == 0, "wrong initial checksum");
    KJ_REQUIRE(file.start != through + 1 || h.preChecksum == checksum, "wrong predecessor");
    auto lock = 0x40000000u / h.pageSize + 1;
    if (size != h.pageSize || file.start == 1) {
      KJ_REQUIRE(changed == h.pageCount - (h.pageCount >= lock), "incomplete replacement image");
    }
    if (h.pageCount == lock && slots.size() == lock - 1) slots.push_back(0);
    KJ_REQUIRE(slots.size() >= h.pageCount, "missing resulting pages");
    slots.resize(h.pageCount);
    size = h.pageSize;
    checksum = a.sums.databaseChecksum(size, slots);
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
  Image image{*this};
  if (install) local.reset();
  auto entry = [&](const File& file) -> const ListedObject& {
    auto name = key(FileKey{db, file});
    auto it = std::ranges::lower_bound(directory.objects, name, {}, &ListedObject::key);
    requireStorage(it != directory.objects.end() && it->key == name, "missing planned input");
    return *it;
  };
  std::vector<ListedObject> logs;
  if (plan.snapshot) co_await image.apply(*plan.snapshot, entry(*plan.snapshot));
  for (const auto& log : plan.logs) {
    logs.push_back(entry(log));
    co_await image.apply(log, logs.back());
  }
  KJ_REQUIRE(image.through == plan.through, "incomplete replay");
  co_await authority();
  LocalPosition position{term, image.through, image.checksum};
  if (install) {
    local.save(position);
    live();
    install(logs, plan);
    live();
    local.serve();
  }
  co_return OpenedDatabase{position, cut, image.size, uint32_t(image.slots.size())};
}

}  // namespace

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
