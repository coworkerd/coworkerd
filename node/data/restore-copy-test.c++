#include "restore-copy.h"

#include <kj/async.h>
#include <kj/debug.h>

#include <algorithm>
#include <cstdio>
#include <cstdlib>
#include <functional>
#include <map>
#include <optional>
#include <set>
#include <stdexcept>
#include <string>
#include <string_view>
#include <tuple>
#include <utility>
#include <vector>

namespace {
using namespace coworkerd;
using namespace coworkerd::data;
using state::Manifest;
using state::NamespaceRegistration;
using state::RestoreIntent;
using state::RestorePosition;

void check(bool ok, const char* why) {
  if (!ok) throw std::runtime_error(why);
}
// restore() broke an adapter contract. Stop even inside a coroutine.
void contract(bool ok, const char* why) {
  if (ok) return;
  std::fprintf(stderr, "contract broken: %s\n", why);
  std::abort();
}

template<class T>
void refuses(kj::Promise<T> action, kj::WaitScope& wait, const char* why) {
  try {
    action.wait(wait);
  } catch (const kj::Exception&) {
    return;
  }
  throw std::runtime_error(why);
}

std::optional<Database> outcome(kj::Promise<Database> action, kj::WaitScope& wait) {
  try {
    return action.wait(wait);
  } catch (const kj::Exception&) {
    return std::nullopt;
  }
}

kj::Exception failure(kj::Promise<Database> action, kj::WaitScope& wait) {
  try {
    action.wait(wait);
  } catch (...) {
    return kj::getCaughtExceptionAsKj();
  }
  throw std::runtime_error("the call was meant to fail");
}
bool says(const kj::Exception& e, std::string_view text) {
  return std::string_view(e.getDescription().cStr()).find(text) != std::string_view::npos;
}

void turns(kj::WaitScope& wait, unsigned count = 1) {
  for (unsigned i = 0; i < count; ++i) kj::evalLater([] {}).wait(wait);
}

constexpr uint32_t PAGE = 512, PAGES = 5;
const std::string TENANT = "org";

std::string hexId(unsigned n) {
  auto digits = std::to_string(n);
  return std::string(64 - digits.size(), 'c') + digits;
}
Database root(const std::string& id) { return {{id, state::databaseRootId(id)}, 0}; }
const std::string sourceId = hexId(1);
const Database source = root(sourceId);

// SQLite never stores the page holding byte 2^30 (§10).
uint32_t lockPage(uint32_t pageSize) { return 0x40000000u / pageSize + 1; }

// Every test page repeats one byte. Its size and that byte stand for it, so
// an image of a gigabyte stays small.
struct Page {
  uint32_t size = PAGE;
  char fill = 0;
  bool operator==(const Page&) const = default;

  struct Expanded {
    std::string bytes;
    uint64_t hash = 0;
  };
  const Expanded& expand() const {
    static std::map<std::pair<uint32_t, char>, Expanded> cache;
    auto [it, fresh] = cache.try_emplace({size, fill});
    if (fresh) {
      it->second.bytes.assign(size, fill);
      uint64_t h = 1469598103934665603ull;
      for (unsigned char c: it->second.bytes) h = (h ^ c) * 1099511628211ull;
      it->second.hash = h;
    }
    return it->second;
  }
  std::string_view bytes() const { return expand().bytes; }
  // restore() passes on what a source streamed, so the bytes repeat one byte.
  static Page of(std::string_view bytes) {
    contract(!bytes.empty(), "an empty page");
    Page page{uint32_t(bytes.size()), bytes[0]};
    contract(bytes == page.bytes(), "a page no source streamed");
    return page;
  }
};

// One database image: every page except the lock page.
struct Image {
  uint32_t pageSize = PAGE, pageCount = 0;
  std::map<uint32_t, Page> pages;
  bool operator==(const Image&) const = default;
};
// Pages 2 and 3 always differ.
Image pagesAt(uint64_t through) {
  Image image{PAGE, PAGES, {}};
  for (uint32_t n = 1; n <= PAGES; ++n) image.pages[n] = {PAGE, char('A' + (through * 7 + n) % 26)};
  return image;
}
Image exchanged(Image image) {
  std::swap(image.pages.at(2), image.pages.at(3));
  return image;
}
// Like the LTX checksum, the aggregate ignores the order of pages.
uint64_t aggregate(const Image& image) {
  uint64_t sum = 0;
  for (const auto& [n, page]: image.pages) sum ^= page.expand().hash;
  return sum | 1ull << 63;
}
std::string digestOf(const Image& image) {
  RestoreImageDigest digest;
  digest.begin(image.pageSize, image.pageCount);
  for (const auto& [n, page]: image.pages) digest.page(n, page.bytes());
  return digest.finish();
}
RestoreImage declaration(uint64_t through, const Image& image) {
  return {image.pageSize, image.pageCount, through, aggregate(image)};
}
Bookmark pointOf(uint64_t through, const Image& image, const Database& db = source) {
  return {db, through, aggregate(image), digestOf(image)};
}
// Time 10 * t selects the commit through t. The source keeps 3 and 5.
Bookmark pointAt(uint64_t through) { return pointOf(through, pagesAt(through)); }
RestorePosition position(const Bookmark& b) {
  return {b.database.object.objectId, b.database.number, b.through, b.checksum, b.imageSha256};
}
// The bookmark a saved Restore object names.
Bookmark bookmark(const RestoreIntent& held) {
  const auto& p = held.resolved;
  return {{{held.sourceNamespaceId, p.objectId}, p.database}, p.through, p.checksum, p.imageSha256};
}
RestoreCall call(std::string name = "copy", std::string operation = "Restore-00000001",
    std::variant<int64_t, Bookmark> requested = int64_t{40}) {
  return {TENANT, std::move(name), std::move(operation), source, std::move(requested)};
}
// Built from the call and the point the caller expects, never from a receipt.
RestoreIntent intentOf(const RestoreCall& c, const Bookmark& point) {
  RestoreIntent intent{c.operationId, c.source.object.namespaceId, {}, position(point)};
  if (auto time = std::get_if<int64_t>(&c.requested)) intent.requested = *time;
  else intent.requested = position(std::get<Bookmark>(c.requested));
  return intent;
}
const Page USER{PAGE, 'u'};

struct Target {
  uint64_t grants = 0;
  unsigned writing = 0;
  std::optional<RestoreImage> declared;
  std::map<uint32_t, Page> pages;
  uint32_t next = 1;
  bool complete = false;
  int64_t timestampMs = 0;  // the first file's header time
  int64_t finishedAt = 0;  // the clock at the first write
  std::optional<Bookmark> firstFile;  // the point the first file holds
  Image image() const {
    return {declared ? declared->pageSize : PAGE, declared ? declared->pageCount : 0, pages};
  }
};

struct Late {
  std::string id;
  RestoreCopy::Grant grant;
  uint32_t number;
  Page page;
};

// What survives a restart: the bucket, the namespace records and the copy
// path. Each step can run a hook first, refuse before its effect and lose
// its reply after it.
struct World {
  std::map<uint64_t, std::string> revisions;
  uint64_t hint = 0;
  bool hintFollows = true;
  std::map<std::string, NamespaceRegistration> registrations;
  std::set<std::string> marks;
  std::map<uint64_t, Image> history;
  std::map<uint64_t, Bookmark> points;  // the bookmark of each kept image
  std::map<uint64_t, std::pair<uint64_t, Image>> substitutes;  // a source breaking its contract
  std::map<std::string, Target> targets;
  std::vector<Late> late;
  std::vector<uint64_t> changes;  // change entries of published activations
  std::map<std::string, uint64_t> activatedAt;  // the activation commit of each destination
  int64_t clock = 1000;  // wall time in ms, one step later than the source commits
  unsigned drawn = 0, selections = 0, reads = 0, grants = 0, stageCalls = 0, stages = 0, finishes = 0;
  unsigned activateCalls = 0, activations = 0, dropped = 0, steps = 0;
  std::vector<std::string> log;
  std::function<void(std::string_view)> before;
  std::function<bool(std::string_view)> lose, refuse;

  World() {
    Manifest m{};
    m.tenantId = TENANT;
    m.status = "active";
    m.revision = 1;
    m.deletion = "null";
    m.writer = std::string(16, 'a');
    m.databases["original"] = {{sourceId, 1, "active", 1024}, {}};
    registrations[sourceId] = {sourceId, TENANT, NamespaceRegistration::DATABASE, 1024, 1};
    revisions.emplace(1, state::encodeManifest(m, {}));
    hint = 1;
    // Unrelated revisions 2 to 6, so that a first reservation commits at 7.
    for (int i = 0; i < 5; ++i) note();
    for (uint64_t through: {3, 5}) keep(through, pagesAt(through));
  }
  void keep(uint64_t through, Image image) {
    points[through] = pointOf(through, image);
    history[through] = std::move(image);
  }

  Manifest read(uint64_t revision) const {
    return state::decodeManifest(revisions.at(revision), TENANT, revision);
  }
  Manifest latest() const { return read(revisions.rbegin()->first); }
  // A commit. Unless told otherwise, its publication follows at once.
  uint64_t edit(const std::function<void(Manifest&)>& change, bool publish = true) {
    auto m = latest();
    ++m.revision;
    change(m);
    revisions.emplace(m.revision, state::encodeManifest(m, {}));
    if (publish && hintFollows) hint = m.revision;
    return m.revision;
  }
  void note() {
    edit([](Manifest& m) { m.note = "edit " + std::to_string(m.revision); });
  }
  // §6.1 step 3 for an activation: current, then the change entry.
  void publish(uint64_t revision) {
    if (hintFollows) hint = std::max(hint, revision);
    changes.push_back(revision);
  }
  // The change entry of this destination's activation is written.
  bool published(const std::string& id) const {
    auto it = activatedAt.find(id);
    return it != activatedAt.end() && std::ranges::find(changes, it->second) != changes.end();
  }
  // Retention removes the oldest revisions first and keeps the latest.
  void pruneThrough(uint64_t revision) {
    while (revisions.begin()->first <= revision) {
      check(revisions.size() > 1, "pruned the latest revision");
      revisions.erase(revisions.begin());
    }
  }
  // Section 5: start at the hint and follow the listing to its end.
  Manifest live() const {
    auto at = hint;
    while (revisions.upper_bound(at) != revisions.end()) at = revisions.rbegin()->first;
    KJ_REQUIRE(revisions.contains(at), "live revision unavailable");
    return read(at);
  }
  std::string idOf(const std::string& name) const { return latest().databases.at(name).id; }

  // A small model of the reservation module: answer from the binding that
  // holds the operation id, otherwise select once and commit a new entry.
  static bool same(const RestoreCall& c, const RestoreIntent& held) {
    return held == intentOf(c, bookmark(held));
  }
  RestoreIO::Reservation reserve(const RestoreCall& c) {
    auto m = latest();
    for (const auto& [name, db]: m.databases) {
      for (const auto& held: {db.restore, db.restoreReceipt}) {
        if (!held || held->operationId != c.operationId) continue;
        KJ_REQUIRE(name == c.name && same(c, *held), "operation id in use");
        return {root(db.id), bookmark(*held)};
      }
    }
    KJ_REQUIRE(!m.databases.contains(c.name), "name in use");
    ++selections;
    Bookmark point;
    if (c.source != source) {
      // A restored destination: the reservation module refuses a time below
      // the restore time its entry records (decision 136). Its first file
      // holds the copied commit at that time.
      auto t = targets.find(c.source.object.namespaceId);
      auto time = std::get_if<int64_t>(&c.requested);
      KJ_REQUIRE(t != targets.end() && time, "no restore point");
      auto held = std::ranges::find_if(m.databases, [&](const auto& e) { return e.second.id == t->first; });
      KJ_REQUIRE(held != m.databases.end() && held->second.restoredAtUnixMs.has_value(), "the source has no restore time");
      KJ_REQUIRE(*time >= int64_t(*held->second.restoredAtUnixMs), "no restore point");
      KJ_REQUIRE(t->second.firstFile.has_value() && t->second.timestampMs <= *time, "no restore point");
      point = *t->second.firstFile;
    } else if (auto time = std::get_if<int64_t>(&c.requested)) {
      auto it = history.upper_bound(*time / 10);
      KJ_REQUIRE(it != history.begin(), "no restore point");
      point = points.at(std::prev(it)->first);
    } else {
      point = std::get<Bookmark>(c.requested);
      KJ_REQUIRE(history.contains(point.through) && point == points.at(point.through), "no restore point");
    }
    auto id = hexId(100 + ++drawn);
    registrations[id] = {id, TENANT, NamespaceRegistration::DATABASE, 1024, 2};
    auto intent = intentOf(c, point);
    edit([&](Manifest& m) { m.databases[c.name] = {{id, m.revision, "restoring", 1024}, intent}; });
    return {root(id), point};
  }
  // The activation commit against the latest revision. Its revision, or 0
  // when nothing was committed. Publication is the adapter's next step.
  uint64_t activate(const std::string& name, const std::string& id, const RestoreIntent& intent, int64_t firstFileMs) {
    auto m = latest();
    auto it = m.databases.find(name);
    if (it == m.databases.end() || it->second.id != id || it->second.status != "restoring" ||
        it->second.restore != intent || firstFileMs <= 0) {
      return 0;
    }
    auto revision = edit([&](Manifest& m) {
      auto& db = m.databases.at(name);
      db.restoreReceipt = std::exchange(db.restore, std::nullopt);
      db.restoredAtUnixMs = uint64_t(firstFileMs);
      db.status = "active";
    }, false);
    activatedAt[id] = revision;
    ++activations;
    return revision;
  }
  bool holds(const std::string& name, const std::string& id, const RestoreIntent& intent) const {
    auto m = latest();
    auto it = m.databases.find(name);
    return it != m.databases.end() && it->second.id == id && it->second.status == "active" &&
        !it->second.restore && it->second.restoreReceipt == intent;
  }
  // Deletion flow step 1, and step 2 unless told otherwise.
  void abandon(const std::string& name, bool mark = true) {
    auto id = idOf(name);
    edit([&](Manifest& m) {
      auto& db = m.databases.at(name);
      db.status = "deleting";
      db.restore.reset();
      db.restoreReceipt.reset();
      db.restoredAtUnixMs.reset();
    });
    if (mark) marks.insert(id);
  }
  // Steps 4 and 5: purge the data and free the name.
  void release(const std::string& name) {
    auto id = idOf(name);
    check(marks.contains(id), "released before the mark");
    auto& t = targets[id];
    t.declared.reset();
    t.pages.clear();
    t.next = 1;
    t.complete = false;
    t.timestampMs = t.finishedAt = 0;
    t.firstFile.reset();
    edit([&](Manifest& m) { m.databases.erase(name); });
  }

  bool writable(const std::string& id, RestoreCopy::Grant grant) const {
    auto t = targets.find(id);
    return t != targets.end() && t->second.grants == grant && registrations.contains(id) && !marks.contains(id);
  }
  // Writes admitted earlier that arrive late, e.g. after a restart.
  void deliverLate() {
    for (auto& l: std::exchange(late, {})) {
      if (writable(l.id, l.grant)) targets[l.id].pages[l.number] = l.page;
      else ++dropped;
    }
  }
  // A client of the served database. The commit advances the target.
  void userWrite(const std::string& name, uint32_t number, Page page) {
    const auto db = live().databases.at(name);
    check(db.status == "active", "wrote to an unserved database");
    auto& t = targets.at(db.id);
    t.pages[number] = page;
    t.declared->through += 1;
  }
  Image stored(const std::string& id) const { return targets.at(id).image(); }
};

// One process holding the four adapters. A restart is a new node.
struct Node final: RestoreIO, RestoreCopy, RestoreActivation, state::NamespaceReader {
  World& w;
  std::string who;
  std::optional<Reservation> replay;  // a reservation adapter answering from memory
  std::string pauseAt, stopBefore, stopAfter, lagAt;
  unsigned pauseCount = 1, stopCount = 1;
  std::function<bool()> lagUntil;  // a step held back until this holds, or 500 turns
  std::optional<kj::ForkedPromise<void>> resume;
  bool paused = false, stopped = false;
  std::optional<Manifest> lastLive;
  // What reserve answered. Every copy call names exactly this binding.
  std::optional<Reservation> binding;
  // The activation adapter's memory per binding, keyed by destination: a
  // receipt it failed to publish, a publication in flight and the receipts
  // it published.
  std::map<std::string, uint64_t> unpublished;
  std::set<std::string> publishing, publishedIds;

  Node(World& w, std::string who = "node"): w(w), who(std::move(who)) {}
  ~Node() noexcept override {}

  void pause(std::string at, kj::Promise<void> until, unsigned count = 1) {
    pauseAt = std::move(at);
    pauseCount = count;
    resume = until.fork();
  }
  kj::Promise<void> hold(std::string_view name) {
    if (name != pauseAt || --pauseCount > 0) co_return;
    pauseAt.clear();
    paused = true;
    co_await resume->addBranch();
  }
  kj::Promise<void> step(std::string_view name) {
    co_await kj::evalLater([] {});
    if (name == lagAt) {
      lagAt.clear();
      for (unsigned n = 0; n < 500 && !lagUntil(); ++n) co_await kj::evalLater([] {});
    }
    KJ_REQUIRE(!stopped, "process stopped");
    ++w.steps;
    ++w.clock;
    if (w.before) w.before(name);
    if (name == stopBefore) {
      stopped = true;
      KJ_FAIL_REQUIRE("process stopped");
    }
    co_await hold(name);
  }
  void reply(std::string_view name) {
    if (name == stopAfter && --stopCount == 0) stopped = true;
    if (stopped || (w.lose && w.lose(name))) KJ_FAIL_REQUIRE("lost reply");
  }
  // Destination calls name exactly the destination of this call's binding,
  // never its source, even when that source is a restored destination.
  bool addresses(const Database& db) const { return binding && db == binding->target; }
  void addressed(const Database& db) const { contract(addresses(db), "addressed another database"); }

  kj::Promise<Reservation> reserve(RestoreCall c) override {
    co_await step("reserve");
    if (replay) {
      binding = *replay;
      co_return *replay;
    }
    auto r = w.reserve(c);
    binding = r;
    reply("reserve");
    co_return r;
  }

  kj::Promise<bool> readSource(const Bookmark& point, RestorePages& sink) override {
    contract(binding && point == binding->resolved, "read another point of another source");
    auto wanted = point;
    co_await step("source");
    ++w.reads;
    uint64_t through = wanted.through;
    Image image;
    if (auto s = w.substitutes.find(through); s != w.substitutes.end()) {
      std::tie(through, image) = s->second;
    } else if (auto h = w.history.find(through); h != w.history.end() && wanted == w.points.at(through)) {
      image = h->second;
    } else {
      co_return false;
    }
    co_await sink.begin(declaration(through, image));
    for (const auto& [n, page]: image.pages) {
      co_await step("source page");
      co_await sink.page(n, page.bytes());
    }
    co_return true;
  }

  kj::Promise<Grant> fence(const Database& db) override {
    addressed(db);
    auto id = db.object.namespaceId;
    co_await step("fence");
    auto grant = ++w.targets[id].grants;
    ++w.grants;
    // Writes admitted under earlier grants settle first.
    while (w.targets[id].writing > 0) co_await kj::evalLater([] {});
    w.log.push_back(who + " fenced");
    reply("fence");
    co_return grant;
  }

  kj::Promise<Progress> progress(const Database& db) override {
    addressed(db);
    auto id = db.object.namespaceId;
    co_await step("progress");
    const auto& t = w.targets[id];
    co_return Progress{t.declared, t.next, t.complete, t.complete ? t.timestampMs : 0};
  }

  kj::Promise<void> readTarget(const Database& db, uint32_t past, RestorePages& sink) override {
    addressed(db);
    auto id = db.object.namespaceId;
    co_await step("target");
    auto t = w.targets[id];
    KJ_REQUIRE(t.declared.has_value(), "nothing staged");
    co_await sink.begin(*t.declared);
    for (const auto& [n, page]: t.pages) {
      if (n < past) co_await sink.page(n, page.bytes());
    }
  }

  kj::Promise<bool> stage(const Database& db, Grant grant, const RestoreImage& image, uint32_t number,
      std::string_view bytes) override {
    addressed(db);
    auto id = db.object.namespaceId;
    auto declared = image;
    auto page = Page::of(bytes);
    co_await step("stage");
    ++w.stageCalls;
    if (!w.writable(id, grant)) co_return false;
    ++w.targets[id].writing;
    co_await hold("landing");
    --w.targets[id].writing;
    auto& t = w.targets[id];
    if (number == 1) {
      t.declared = declared;
      t.pages.clear();
      t.next = 1;
      t.complete = false;
    }
    KJ_REQUIRE(t.declared == declared && number == t.next && page.size == declared.pageSize, "page out of order");
    t.pages[number] = page;
    t.next = number + 1 == lockPage(declared.pageSize) ? number + 2 : number + 1;
    ++w.stages;
    w.log.push_back(who + " staged " + std::to_string(number));
    reply("stage");
    co_return true;
  }

  kj::Promise<bool> finish(const Database& db, Grant grant, const RestoreImage& image,
      std::function<int64_t()> wallClockMs) override {
    addressed(db);
    auto id = db.object.namespaceId;
    auto declared = image;
    co_await step("finish");
    if (!w.writable(id, grant)) co_return false;
    auto& t = w.targets[id];
    // An image without pages has nothing staged. Finish declares it.
    if (declared.pageCount == 0) {
      t.declared = declared;
      t.pages.clear();
      t.next = 1;
    }
    uint32_t held = declared.pageCount - (lockPage(declared.pageSize) <= declared.pageCount ? 1 : 0);
    KJ_REQUIRE(t.declared == declared && t.pages.size() == held && t.next > declared.pageCount,
        "incomplete upload");
    KJ_REQUIRE(aggregate(t.image()) == declared.checksum, "upload checksum mismatch");
    t.complete = true;
    t.timestampMs = wallClockMs();
    t.finishedAt = w.clock;
    t.firstFile = pointOf(declared.through, t.image(), db);
    ++w.finishes;
    w.log.push_back(who + " finished");
    reply("finish");
    co_return true;
  }

  kj::Promise<Manifest> live(std::string tenant) override {
    co_await step("live");
    KJ_REQUIRE(tenant == TENANT, "another tenant");
    lastLive = w.live();
    co_return *lastLive;
  }

  kj::Promise<void> activate(std::string tenant, std::string name, std::string id, RestoreIntent intent,
      int64_t firstFileMs) override {
    ++w.activateCalls;
    co_await step("activate");
    KJ_REQUIRE(tenant == TENANT, "another tenant");
    if (auto revision = w.activate(name, id, intent, firstFileMs)) {
      unpublished[id] = revision;
      w.log.push_back(who + " activated");
    } else if (!w.holds(name, id, intent)) {
      reply("activate");
      co_return;
    }
    // A publication in flight for this binding answers this call too.
    while (publishing.contains(id)) co_await kj::evalLater([] {});
    if (!unpublished.contains(id) && !publishedIds.contains(id)) {
      // Without a record here, publish this binding's activation again.
      unpublished[id] = w.activatedAt.at(id);
    }
    if (unpublished.contains(id)) {
      publishing.insert(id);
      KJ_DEFER(publishing.erase(id));
      co_await step("publish");
      if (w.refuse && w.refuse("publish")) KJ_FAIL_REQUIRE("current write refused");
      w.publish(unpublished.at(id));
      unpublished.erase(id);
      publishedIds.insert(id);
    }
    reply("activate");
  }

  kj::Promise<std::optional<NamespaceRegistration>> registration(std::string id) override {
    co_await step("registration");
    auto it = w.registrations.find(id);
    if (it == w.registrations.end()) co_return std::nullopt;
    co_return it->second;
  }

  kj::Promise<bool> deleted(std::string id) override {
    co_await step("mark");
    co_return w.marks.contains(id);
  }
};

kj::Promise<Database> run(Node& node, RestoreCall c) {
  return restore(node, node, node, node, std::move(c), [&w = node.w] { return w.clock; });
}

// Every answer comes after the receipt's publication.
kj::Promise<Database> answered(World& w, Node& node, RestoreCall c) {
  auto target = co_await run(node, std::move(c));
  contract(w.published(target.object.namespaceId), "answered before the receipt was published");
  co_return target;
}

// The node's last live read held exactly the receipt of this call and point.
bool sawReceipt(const Node& node, const RestoreCall& c, const Database& target, const Bookmark& point) {
  if (!node.lastLive) return false;
  auto it = node.lastLive->databases.find(c.name);
  return it != node.lastLive->databases.end() && root(it->second.id) == target &&
      it->second.status == "active" && !it->second.restore && it->second.restoreReceipt == intentOf(c, point);
}

void destinationOwner(kj::WaitScope& wait) {
  World w;
  Node writer(w, "tenant"), owner(w, "owner");
  auto c = call("copy", "Restore-00000001");
  auto reservation = writer.reserve(c).wait(wait);
  owner.binding = reservation;
  auto verify = [&](RestoreCall request) {
    return verifyReservedRestore(owner, owner,
        [&](std::string tenant) { return owner.live(std::move(tenant)); },
        std::move(request), reservation, [&] { return w.clock; });
  };
  auto other = c;
  other.operationId.back() = '2';
  refuses(verify(other), wait, "copied another operation");
  check(!w.grants, "foreign operation took a copy grant");
  auto time = verify(c).wait(wait);
  const auto& id = reservation.target.object.namespaceId;
  check(time == w.targets.at(id).timestampMs && time > 0 && w.grants == 2 && !w.activateCalls &&
      w.live().databases.at(c.name).status == "restoring", "owner did not leave the verified copy pending");
  writer.activate(c.tenantId, c.name, id, intentOf(c, reservation.resolved), time).wait(wait);
  refuses(verify(c), wait, "owner returned a new activation time for an active receipt");
  check(w.published(id) && w.grants == 2 && w.finishes == 1, "rewrote the active copy");
}

void copiesAndActivates(kj::WaitScope& wait) {
  for (auto requested: {std::variant<int64_t, Bookmark>(int64_t{40}), std::variant<int64_t, Bookmark>(pointAt(5))}) {
    World w;
    auto kept = std::tuple(w.history, w.points);
    Node node(w);
    auto c = call("copy", "Restore-00000001", requested);
    auto point = requested.index() == 0 ? pointAt(3) : pointAt(5);
    auto target = run(node, c).wait(wait);
    auto db = w.live().databases.at("copy");
    check(target == root(db.id) && db.status == "active" && !db.restore, "activate the reserved destination");
    check(w.read(7).databases.at("copy").restore == intentOf(c, point) && w.latest().revision == 8,
        "reserve at revision 7 and activate at 8");
    check(db.restoreReceipt == intentOf(c, point) && sawReceipt(node, c, target, point),
        "move the reserved Restore object unchanged");
    check(w.changes == std::vector<uint64_t>{8} && w.hint == 8, "publish the activation");
    check(w.stored(db.id) == pagesAt(point.through) && w.targets.at(db.id).complete, "copy exactly the reserved image");
    check(w.selections == 1 && w.reads == 1 && w.stages == PAGES && w.finishes == 1 && w.activations == 1,
        "copy and activate once");
    check(kept == std::tuple(w.history, w.points) && w.substitutes.empty(), "leave the source untouched");
  }

  // Calls that can never bind are refused before a reservation.
  World w;
  Node node(w);
  refuses(run(node, call("copy", "short")), wait, "accepted an invalid operation id");
  auto loose = pointAt(3);
  loose.checksum &= ~(1ull << 63);
  refuses(run(node, call("copy", "Restore-00000001", loose)), wait, "accepted an uncommitted checksum");
  auto facet = pointAt(3);
  facet.database.number = 1;
  refuses(run(node, call("copy", "Restore-00000001", facet)), wait, "accepted a facet");
  auto undigested = pointAt(3);
  undigested.imageSha256.clear();
  refuses(run(node, call("copy", "Restore-00000001", undigested)), wait, "accepted a bookmark without its digest");
  auto other = call();
  other.source.object.objectId = std::string(64, 'f');
  refuses(run(node, other), wait, "accepted another object of the source");
  check(w.steps == 0 && w.selections == 0, "refused after reaching the reservation");
}

// A retry after a lost activation reply answers from the live receipt only.
void lostActivation(kj::WaitScope& wait) {
  for (bool deleting: {false, true}) {
    for (bool remembered: {false, true}) {
      World w;
      auto c = call();
      {
        Node a(w, "a");
        a.stopAfter = "activate";
        refuses(run(a, c), wait, "returned after its activation reply was lost");
      }
      auto id = w.idOf("copy");
      check(w.read(7).databases.at("copy").status == "restoring" &&
          w.read(8).databases.at("copy").status == "active", "reserve at 7 and activate at 8");
      w.userWrite("copy", 2, USER);
      w.note();
      // Revision 10 commits while the hint still names 9.
      w.hintFollows = false;
      if (deleting) w.abandon("copy");
      else w.note();
      w.pruneThrough(7);
      w.pruneThrough(8);
      w.history.erase(3);
      auto counts = std::tuple(w.selections, w.reads, w.grants, w.stageCalls, w.finishes, w.activations);

      Node b(w, "b");
      // A reservation adapter answering from revision 9 still meets the live read.
      if (remembered) b.replay = RestoreIO::Reservation{root(id), pointAt(3)};
      if (deleting) {
        refuses(run(b, c), wait, "a receipt at 9 authorized a destination deleting at 10");
      } else {
        check(run(b, c).wait(wait) == root(id), "return the same destination");
        check(sawReceipt(b, c, root(id), pointAt(3)), "answer from the receipt at 10");
      }
      check(w.hint == 9 && w.revisions.begin()->first == 9, "the hint stays at 9 after pruning 7 and 8");
      check(counts == std::tuple(w.selections, w.reads, w.grants, w.stageCalls, w.finishes, w.activations),
          "no selection, source read, grant or copy");
      check(w.targets.at(id).pages.at(2) == USER, "keep the write to the active database");
    }
  }

  // Change one field of the call at a time. Neither the reservation module
  // nor a binding replayed from memory may authorize the mismatch.
  World w;
  auto c = call();
  Node first(w, "first");
  auto id = run(first, c).wait(wait).object.namespaceId;
  w.userWrite("copy", 2, USER);
  auto otherSource = hexId(2);
  w.registrations[otherSource] = {otherSource, TENANT, NamespaceRegistration::DATABASE, 1024, 1};
  std::vector<RestoreCall> changed{call("copy", "Restore-00000002"), call("renamed"), c, call("copy", c.operationId, pointAt(3))};
  changed[2].source = root(otherSource);
  for (const auto& wrong: changed) {
    for (bool remembered: {false, true}) {
      Node b(w, "b");
      if (remembered) b.replay = RestoreIO::Reservation{root(id), pointAt(3)};
      refuses(run(b, wrong), wait, "a single changed field matched the receipt");
    }
  }
  check(w.stageCalls == PAGES && w.activations == 1 && w.targets.at(id).pages.at(2) == USER,
      "mismatches write nothing");

  // The whole receipt counts. One through 5 does not answer a reservation
  // through 3, though its checksum and digest belong to 5.
  w.edit([](Manifest& m) { m.databases.at("copy").restoreReceipt->resolved = position(pointAt(5)); });
  Node b(w, "b");
  b.lastLive = w.live();
  check(!sawReceipt(b, c, root(id), pointAt(3)) && sawReceipt(b, c, root(id), pointAt(5)),
      "the receipt check compares the resolved position");
  b.replay = RestoreIO::Reservation{root(id), pointAt(3)};
  refuses(run(b, c), wait, "a receipt through 5 answered a reservation through 3");
}

// Marking the destination deleting ends its receipt and frees the id.
void deletionReleasesIdentity(kj::WaitScope& wait) {
  World w;
  auto x = call();
  {
    Node a(w, "a");
    a.stopAfter = "activate";
    refuses(run(a, x), wait, "returned after its activation reply was lost");
  }
  auto id = w.idOf("copy");
  RestoreIO::Reservation old{root(id), pointAt(3)};
  w.note();
  w.note();
  w.pruneThrough(8);
  {
    Node b(w, "before deletion");
    check(run(b, x).wait(wait) == root(id), "the surviving receipt answers before deletion");
  }
  // The receipt binds the digest and the committed checksum.
  auto digest = pointAt(3), checksum = pointAt(3);
  digest.imageSha256[0] = digest.imageSha256[0] == '0' ? '1' : '0';
  checksum.checksum ^= 1;
  for (const auto& wrong: {digest, checksum}) {
    Node b(w, "b");
    b.replay = RestoreIO::Reservation{root(id), wrong};
    refuses(run(b, x), wait, "a different resolved position matched the receipt");
  }

  auto late = [&](const char* why, std::vector<std::optional<RestoreIO::Reservation>> replays) {
    for (const auto& replay: replays) {
      Node b(w, "late");
      b.replay = replay;
      refuses(run(b, x), wait, why);
    }
  };
  w.abandon("copy");
  late("a deleting destination supplied the old success", {std::nullopt, old});

  // Y takes the released id for another name and a fresh destination.
  auto y = call("other", x.operationId, int64_t{60});
  Database yTarget;
  {
    Node b(w, "y");
    yTarget = run(b, y).wait(wait);
  }
  check(yTarget != root(id) && w.live().databases.at("other").restoreReceipt == intentOf(y, pointAt(5)),
      "Y gets a fresh destination");
  late("a late retry of X succeeded while Y holds the id",
      {std::nullopt, old, RestoreIO::Reservation{yTarget, pointAt(5)}, RestoreIO::Reservation{yTarget, pointAt(3)}});
  // Step 5 frees the name of X. Y still holds the id.
  w.release("copy");
  late("a late retry of X succeeded after its name was freed",
      {std::nullopt, old, RestoreIO::Reservation{yTarget, pointAt(3)}});

  // Name and id are both free. Identical retries share one new destination.
  w.abandon("other");
  w.release("other");
  auto drawn = w.drawn;
  Node b1(w, "b1"), b2(w, "b2");
  auto p1 = run(b1, x);
  auto p2 = run(b2, x);
  auto r1 = outcome(kj::mv(p1), wait), r2 = outcome(kj::mv(p2), wait);
  check(w.drawn == drawn + 1 && (r1 || r2), "identical retries create one destination and one completes");
  auto fresh = root(w.idOf("copy"));
  check(fresh != root(id) && fresh != yTarget, "never return an old destination");
  check((!r1 || *r1 == fresh) && (!r2 || *r2 == fresh), "both retries share the destination");
  check(w.stored(fresh.object.namespaceId) == pagesAt(3), "the fresh destination holds the reserved image");
  Node b3(w, "b3");
  check(run(b3, x).wait(wait) == fresh && w.drawn == drawn + 1, "a later retry answers from the same destination");
  // The old binding of X stays refused next to the fresh destination.
  late("the old binding of X answered next to the fresh destination", {old});
}

// The ordered digest is checked on resume, before finish and over the
// complete target before activation. The aggregate checksum cannot tell.
void orderedDigest(kj::WaitScope& wait) {
  check(aggregate(exchanged(pagesAt(3))) == aggregate(pagesAt(3)) &&
      digestOf(exchanged(pagesAt(3))) != digestOf(pagesAt(3)), "exchanging pages keeps the aggregate checksum");

  auto unserved = [&](World& w, const char* why) {
    auto db = w.latest().databases.at("copy");
    check(db.status == "restoring" && db.restore && !db.restoreReceipt && w.activations == 0, why);
  };
  auto start = [&](World& w, std::string stopAfter, unsigned count, std::string stopBefore = {}) {
    Node a(w, "a");
    a.stopAfter = std::move(stopAfter);
    a.stopCount = count;
    a.stopBefore = std::move(stopBefore);
    refuses(run(a, call()), wait, "the first attempt was meant to stop");
    return w.idOf("copy");
  };

  {
    // Exchanged pages in the staged prefix.
    World w;
    auto id = start(w, "stage", 3);
    std::swap(w.targets.at(id).pages.at(2), w.targets.at(id).pages.at(3));
    Node b(w, "b");
    refuses(run(b, call()), wait, "resumed over an exchanged prefix");
    check(w.finishes == 0 && !w.targets.at(id).complete, "finished an image with an exchanged prefix");
    unserved(w, "served an image with an exchanged prefix");
  }
  {
    // A source with the same checksum and exchanged pages after one page.
    World w;
    auto id = start(w, "stage", 1);
    w.substitutes[3] = {3, exchanged(pagesAt(3))};
    Node b(w, "b");
    refuses(run(b, call()), wait, "copied a substituted source");
    check(w.finishes == 0 && !w.targets.at(id).complete, "finished a substituted source");
    unserved(w, "served a substituted source");
  }
  {
    // Every page staged, the finish never sent, the source gone.
    World w;
    auto id = start(w, "", 1, "finish");
    std::swap(w.targets.at(id).pages.at(2), w.targets.at(id).pages.at(3));
    w.history.erase(3);
    Node b(w, "b");
    refuses(run(b, call()), wait, "finished a staged image with exchanged pages");
    check(w.finishes == 0 && !w.targets.at(id).complete, "finished a staged image with exchanged pages");
    unserved(w, "served a staged image with exchanged pages");
  }
  {
    // A target substituted after a valid finish, while activation waits.
    World w;
    auto id = start(w, "", 1, "activate");
    check(w.targets.at(id).complete, "the first attempt finished");
    std::swap(w.targets.at(id).pages.at(2), w.targets.at(id).pages.at(3));
    Node b(w, "b");
    refuses(run(b, call()), wait, "activated a substituted target");
    unserved(w, "served a substituted target");
  }
  {
    // Every page staged and intact, the finish never sent, the source gone.
    World w;
    auto id = start(w, "", 1, "finish");
    w.history.erase(3);
    w.before = [&](std::string_view step) {
      if (step == "activate") check(w.finishes == 1 && w.targets.at(id).complete, "activated an unfinished upload");
    };
    Node b(w, "b");
    check(run(b, call()).wait(wait) == root(id) && w.activations == 1 && w.reads == 1, "finish the staged image");
  }
  {
    // The same delay with the target intact activates without the source.
    World w;
    auto id = start(w, "", 1, "activate");
    w.history.erase(3);
    Node b(w, "b");
    check(run(b, call()).wait(wait) == root(id) && w.activations == 1 && w.reads == 1, "activate the verified target");
  }
}

// The reserved point only. Missing history fails closed. A complete target
// needs no source.
void history(kj::WaitScope& wait) {
  {
    // The finish lands, its reply is lost, then the source point expires.
    World w;
    {
      Node a(w, "a");
      a.stopAfter = "finish";
      refuses(run(a, call()), wait, "returned after its finish reply was lost");
    }
    auto id = w.idOf("copy");
    w.history.erase(3);
    Node b(w, "b");
    check(run(b, call()).wait(wait) == root(id), "activate the finished target");
    check(w.reads == 1 && w.stages == PAGES && w.finishes == 1 && w.activations == 1, "finish once, copy once");
    check(w.stored(id) == pagesAt(3), "activate the reserved image");
  }
  {
    // The point expires before the copy completes.
    World w;
    Node a(w, "a");
    a.stopAfter = "stage";
    a.stopCount = 2;
    refuses(run(a, call()), wait, "the first attempt was meant to stop");
    auto id = w.idOf("copy");
    w.history.erase(3);
    for (int retry = 0; retry < 2; ++retry) {
      Node b(w, "b");
      refuses(run(b, call()), wait, "finished without the reserved history");
    }
    auto db = w.latest().databases.at("copy");
    check(db.status == "restoring" && !w.targets.at(id).complete && w.targets.at(id).next == 3,
        "keep the partial target unserved");
    check(w.selections == 1 && w.drawn == 1 && w.finishes == 0, "never select or reserve again");
  }
  {
    // A source that answers a pruned point with a newer one.
    World w;
    Node a(w, "a");
    a.stopBefore = "source";
    refuses(run(a, call()), wait, "the first attempt was meant to stop");
    w.history.erase(3);
    w.substitutes[3] = {5, pagesAt(5)};
    Node b(w, "b");
    refuses(run(b, call()), wait, "copied a newer point");
    check(w.stageCalls == 0, "wrote pages of a newer point");
  }
  for (bool through: {false, true}) {
    // The stored commit identity or checksum differs from the reservation.
    World w;
    Node a(w, "a");
    a.stopBefore = "activate";
    refuses(run(a, call()), wait, "the first attempt was meant to stop");
    auto& declared = *w.targets.at(w.idOf("copy")).declared;
    if (through) declared.through += 1;
    else declared.checksum ^= 2;
    Node b(w, "b");
    refuses(run(b, call()), wait, "activated a target at another commit");
    check(w.activations == 0, "activated a target at another commit");
  }
  {
    // An empty committed image (§4.1): 512-byte pages, none of them, and a
    // checksum of the commit bit alone. Finish declares it.
    World w;
    w.keep(7, Image{PAGE, 0, {}});
    auto point = w.points.at(7);
    check(point.checksum == 1ull << 63, "an empty image has the commit bit alone");
    auto c = call("copy", "Restore-00000001", point);
    Node a(w, "a");
    auto target = run(a, c).wait(wait);
    const auto& t = w.targets.at(target.object.namespaceId);
    check(t.declared == RestoreImage{PAGE, 0, 7, 1ull << 63} && t.pages.empty() && t.complete,
        "declare the empty image");
    check(w.stageCalls == 0 && w.finishes == 1 && w.activations == 1 && sawReceipt(a, c, target, point),
        "activate the empty image");
  }
}

// SQLite's lock page is never streamed, staged or hashed, also when a copy
// resumes next to it. Pages of 65,536 bytes put it at 16,385.
void lockPages(kj::WaitScope& wait) {
  constexpr uint32_t SIZE = 65536;
  const uint32_t lock = lockPage(SIZE);
  check(lock == 16385, "the lock page of 65,536-byte pages");
  // The image ends on the lock page or one after it. The first attempt
  // stops after staging the page before the lock page or the one before that.
  for (auto [count, stop]: {std::pair{lock, lock - 1}, std::pair{lock + 1, lock - 1}, std::pair{lock + 1, lock - 2}}) {
    World w;
    Image image{SIZE, count, {}};
    for (uint32_t n = 1; n <= count; ++n) {
      if (n != lock) image.pages[n] = {SIZE, char('a' + n % 23)};
    }
    w.keep(9, image);
    auto point = w.points.at(9);
    auto c = call("copy", "Restore-00000001", point);
    {
      Node a(w, "a");
      a.stopAfter = "stage";
      a.stopCount = stop;
      refuses(run(a, c), wait, "the first attempt was meant to stop");
    }
    auto id = w.idOf("copy");
    const auto& t = w.targets.at(id);
    check(t.pages.size() == stop && t.next == (stop + 1 == lock ? lock + 1 : stop + 1),
        "the first attempt staged up to its stop");
    Node b(w, "b");
    check(run(b, c).wait(wait) == root(id) && sawReceipt(b, c, root(id), point), "resume next to the lock page");
    check(w.stored(id) == image && !t.pages.contains(lock) && t.complete && w.activations == 1,
        "store every page but the lock page");
    check(w.stages == count - 1, "stage every page but the lock page once");
    // Ending on the lock page, every stored page was staged already.
    check(w.reads == (count == lock ? 1u : 2u), "read the source only for missing pages");
  }
}

// Decision 131: the destination's first file carries the time at which the
// restore writes it. Asked for a time between the restored point and that
// write, the destination has no point. Both finish paths: from the source,
// and from fully staged pages after the source expired.
void restoreTime(kj::WaitScope& wait) {
  for (bool staged: {false, true}) {
    World w;
    if (staged) {
      Node a(w, "a");
      a.stopBefore = "finish";
      refuses(run(a, call()), wait, "the first attempt was meant to stop");
      w.history.erase(3);
      w.clock += 1000;
    }
    Node b(w, "b");
    auto target = run(b, call()).wait(wait);
    auto id = target.object.namespaceId;
    const auto& t = w.targets.at(id);
    check(t.complete && t.timestampMs == t.finishedAt && t.finishedAt > (staged ? 2000 : 1000),
        "the first file carries the time of the finish");
    check(w.live().databases.at("copy").restoredAtUnixMs == uint64_t(t.timestampMs),
        "activation records the first file's time");
    // The restored point is through 3, committed at 30.
    for (int64_t asked: {int64_t{30}, int64_t{40}, t.finishedAt - 1}) {
      auto again = call("again", "Restore-00000009", asked);
      again.source = target;
      auto drawn = w.drawn;
      Node c(w, "c");
      refuses(run(c, again), wait, "the destination had a point before its restore");
      check(w.drawn == drawn && !w.latest().databases.contains("again"), "reserved before the restore");
    }
    // At the time of the write the destination has its first point, the
    // copied commit, even after a client write.
    w.userWrite("copy", 1, USER);
    auto again = call("again", "Restore-00000009", t.finishedAt);
    again.source = target;
    Node c(w, "c");
    c.stopBefore = "fence";
    refuses(run(c, again), wait, "the reservation was meant to stop");
    auto held = w.latest().databases.at("again").restore;
    check(held && held->sourceNamespaceId == id && held->resolved == position(pointOf(3, pagesAt(3), target)),
        "the destination selects its first file at the time of the write");
    check(c.addresses(root(w.idOf("again"))) && !c.addresses(target), "the restored source is no destination");
  }
}

// Decision 83: activation ends permission to start copying, in both orders
// and across a restart. A copy's own delayed writes never reach the active
// database either.
void copyAuthorization(kj::WaitScope& wait) {
  {
    // A verifies the reservation at 7. B completes, activates at 8 and loses
    // the reply. A write reaches the active database. Then A goes on.
    World w;
    Node a(w, "a");
    auto gate = kj::newPromiseAndFulfiller<void>();
    a.pause("fence", kj::mv(gate.promise));
    auto pa = run(a, call());
    while (!a.paused) turns(wait);
    check(a.lastLive && a.lastLive->revision == 7, "A checked revision 7");
    Node b(w, "b");
    b.stopAfter = "activate";
    refuses(run(b, call()), wait, "B returned after its activation reply was lost");
    auto id = w.idOf("copy");
    check(w.latest().revision == 8 && w.activations == 1, "B activated at 8");
    w.userWrite("copy", 1, USER);
    gate.fulfiller->fulfill();
    check(pa.wait(wait) == root(id) && sawReceipt(a, call(), root(id), pointAt(3)), "A matches the live receipt");
    check(w.targets.at(id).pages.at(1) == USER && w.stageCalls == PAGES, "A never starts copying");
  }
  {
    // The same with A holding its grant: its first write is refused.
    World w;
    Node a(w, "a");
    auto gate = kj::newPromiseAndFulfiller<void>();
    a.pause("source", kj::mv(gate.promise));
    auto pa = run(a, call());
    while (!a.paused) turns(wait);
    check(a.lastLive && a.lastLive->revision == 7 && w.grants == 1, "A checked revision 7 under its grant");
    Node b(w, "b");
    b.stopAfter = "activate";
    refuses(run(b, call()), wait, "B returned after its activation reply was lost");
    auto id = w.idOf("copy");
    w.userWrite("copy", 1, USER);
    gate.fulfiller->fulfill();
    check(pa.wait(wait) == root(id) && sawReceipt(a, call(), root(id), pointAt(3)), "A matches the live receipt");
    check(w.targets.at(id).pages.at(1) == USER && w.stages == PAGES && w.stageCalls == PAGES + 1,
        "A's first write was refused");
  }
  {
    // As before, but reading the receipt after the refused write fails in
    // the store. The outcome is unknown: that failure is the answer.
    World w;
    Node a(w, "a");
    auto gate = kj::newPromiseAndFulfiller<void>();
    a.pause("source", kj::mv(gate.promise));
    auto pa = run(a, call());
    while (!a.paused) turns(wait);
    Node b(w, "b");
    auto target = run(b, call()).wait(wait);
    bool armed = true;
    w.before = [&](std::string_view step) {
      if (step == "live" && std::exchange(armed, false)) {
        kj::throwFatalException(KJ_EXCEPTION(DISCONNECTED, "bucket unavailable"));
      }
    };
    gate.fulfiller->fulfill();
    auto e = failure(kj::mv(pa), wait);
    check(e.getType() == kj::Exception::Type::DISCONNECTED && says(e, "bucket unavailable"),
        "a failed receipt read was reported as a refusal");
    check(!armed && w.stageCalls == PAGES + 1 && w.stages == PAGES, "A's write was refused first");
    Node r(w, "retry");
    check(run(r, call()).wait(wait) == target, "a retry answers from the receipt");
  }
  {
    // A writes first. B's grant waits until A's admitted write settles.
    World w;
    Node a(w, "a");
    auto gate = kj::newPromiseAndFulfiller<void>();
    a.pause("landing", kj::mv(gate.promise), 3);
    auto pa = run(a, call());
    while (!a.paused) turns(wait);
    Node b(w, "b");
    auto pb = run(b, call());
    turns(wait, 200);
    check(std::ranges::find(w.log, "b fenced") == w.log.end(), "B's grant did not wait for A's write");
    gate.fulfiller->fulfill();
    auto target = pb.wait(wait);
    auto ra = outcome(kj::mv(pa), wait);
    check(!ra || *ra == target, "A returned another destination");
    auto landed = std::ranges::find(w.log, "a staged 3"), fenced = std::ranges::find(w.log, "b fenced");
    check(landed < fenced && fenced != w.log.end(), "A's write settled before B's grant");
    check(std::ranges::count_if(w.log, [](const std::string& e) { return e.starts_with("a staged"); }) == 3 &&
        w.stages == PAGES && w.finishes == 1 && w.activations == 1, "B resumed after A's settled write");
    w.userWrite("copy", 3, USER);
    Node r(w, "retry");
    check(run(r, call()).wait(wait) == target && w.targets.at(target.object.namespaceId).pages.at(3) == USER,
        "a retry matches the receipt and keeps the write");
  }
  {
    // No restart: a delayed copy of page 1 under A's grant is still in
    // flight after its retry landed and A finished and activated. A client
    // then writes page 1 and the delayed copy arrives.
    World w;
    Node a(w, "a");
    bool sent = false;
    w.before = [&](std::string_view step) {
      if (step != "stage" || std::exchange(sent, true)) return;
      auto id = w.idOf("copy");
      w.late.push_back({id, w.targets[id].grants, 1, pagesAt(3).pages.at(1)});
    };
    auto target = run(a, call()).wait(wait);
    auto id = target.object.namespaceId;
    check(sent && w.activations == 1 && w.stored(id) == pagesAt(3), "A copied and activated");
    w.userWrite("copy", 1, USER);
    w.deliverLate();
    check(w.dropped == 1 && w.targets.at(id).pages.at(1) == USER, "A's delayed write reached the active database");
  }
  {
    // A complete target still takes another grant before activation. A
    // holds grant 1 and pauses before reading progress. B takes grant 2,
    // finishes with a duplicate of page 1 still in flight and stops before
    // its last grant. A finds the complete target and activates it. A
    // client then writes page 1 and B's duplicate arrives.
    World w;
    Node a(w, "a");
    auto gate = kj::newPromiseAndFulfiller<void>();
    a.pause("progress", kj::mv(gate.promise));
    auto pa = run(a, call());
    while (!a.paused) turns(wait);
    bool sent = false;
    w.before = [&](std::string_view step) {
      if (step != "stage" || std::exchange(sent, true)) return;
      auto id = w.idOf("copy");
      w.late.push_back({id, w.targets[id].grants, 1, pagesAt(3).pages.at(1)});
    };
    {
      Node b(w, "b");
      b.stopAfter = "finish";
      refuses(run(b, call()), wait, "B returned after its finish reply was lost");
    }
    auto id = w.idOf("copy");
    check(sent && w.targets.at(id).complete && w.late.size() == 1 && w.activations == 0,
        "B finished with a write in flight");
    gate.fulfiller->fulfill();
    check(pa.wait(wait) == root(id) && w.activations == 1 && w.finishes == 1 && w.stageCalls == PAGES,
        "A activated the complete target without copying");
    w.userWrite("copy", 1, USER);
    w.deliverLate();
    check(w.dropped == 1 && w.targets.at(id).pages.at(1) == USER, "B's delayed write reached the active database");
  }
  {
    // Restart order: A's finish lands but its reply is lost, and a duplicate
    // of A's last page write is still in flight when A stops.
    World w;
    {
      Node a(w, "a");
      a.stopAfter = "finish";
      refuses(run(a, call()), wait, "A returned after its finish reply was lost");
    }
    auto id = w.idOf("copy");
    w.late.push_back({id, 1, PAGES, pagesAt(3).pages.at(PAGES)});
    {
      Node b(w, "b");
      b.stopAfter = "activate";
      refuses(run(b, call()), wait, "B returned after its activation reply was lost");
    }
    check(w.activations == 1 && w.stageCalls == PAGES && w.reads == 1, "B found the complete target");
    w.userWrite("copy", PAGES, USER);
    w.deliverLate();
    check(w.dropped == 1 && w.targets.at(id).pages.at(PAGES) == USER, "B's grant fenced A's write");
    Node r(w, "retry");
    check(run(r, call()).wait(wait) == root(id) && w.targets.at(id).pages.at(PAGES) == USER,
        "a retry matches the receipt and keeps the write");
    check(w.reads == 1 && w.stageCalls == PAGES && w.finishes == 1, "no copy after activation");
  }
}

// §6.1 step 3: a receipt answers only once current and the change entry are
// written. A refused publication fails the call and is kept for the next.
void publication(kj::WaitScope& wait) {
  for (unsigned refusals: {1u, 2u}) {
    World w;
    Node a(w, "a");
    unsigned left = refusals;
    w.refuse = [&](std::string_view step) {
      if (step != "publish" || left == 0) return false;
      --left;
      return true;
    };
    auto c = call();
    if (refusals == 1) {
      // The confirmation after the refusal publishes the kept receipt.
      auto target = run(a, c).wait(wait);
      check(w.changes == std::vector<uint64_t>{8} && w.hint == 8 && sawReceipt(a, c, target, pointAt(3)),
          "answer once published");
      continue;
    }
    auto e = failure(run(a, c), wait);
    check(says(e, "current write refused"), "a refused publication was answered as done");
    auto id = w.idOf("copy");
    check(w.live().databases.at("copy").restoreReceipt == intentOf(c, pointAt(3)) && w.activatedAt.at(id) == 8,
        "the receipt is committed at 8");
    check(w.changes.empty() && w.hint == 7, "nothing is published yet");
    // A retry in the same process publishes the kept receipt once.
    check(run(a, c).wait(wait) == root(id) && w.changes == std::vector<uint64_t>{8} && w.hint == 8,
        "publish the kept receipt");
    check(w.activations == 1 && w.stageCalls == PAGES && w.reads == 1, "commit and copy once");
  }
  {
    // The process stops between the commit and its publication. A new one
    // has no record and publishes again.
    World w;
    {
      Node a(w, "a");
      a.stopBefore = "publish";
      refuses(run(a, call()), wait, "returned before publication");
    }
    check(w.activatedAt.at(w.idOf("copy")) == 8 && w.changes.empty() && w.hint == 7, "committed at 8, not published");
    Node b(w, "b");
    check(run(b, call()).wait(wait) == root(w.idOf("copy")) && w.changes == std::vector<uint64_t>{8} &&
        w.hint == 8, "a new process publishes the receipt");
    check(w.activations == 1 && w.stageCalls == PAGES, "commit and copy once");
  }
  {
    // Publication is kept per binding. A commits X's receipt and both of
    // its publications fail. B commits Y's receipt and stops before
    // publishing it. A retry of Y in A publishes Y's commit, not X's.
    World w;
    Node a(w, "a");
    unsigned left = 2;
    w.refuse = [&](std::string_view step) {
      if (step != "publish" || left == 0) return false;
      --left;
      return true;
    };
    auto x = call();
    check(says(failure(run(a, x), wait), "current write refused") && w.changes.empty(), "X was published");
    auto xId = w.idOf("copy");
    auto y = call("other", "Restore-00000002");
    {
      Node b(w, "b");
      b.stopBefore = "publish";
      refuses(run(b, y), wait, "returned before publication");
    }
    auto yId = w.idOf("other");
    check(w.activatedAt.at(xId) == 8 && w.activatedAt.at(yId) == 10 && w.changes.empty(),
        "X committed at 8, Y at 10, neither published");
    check(answered(w, a, y).wait(wait) == root(yId) && w.changes == std::vector<uint64_t>{10},
        "Y answered with its own receipt published");
    check(answered(w, a, x).wait(wait) == root(xId) && w.changes == std::vector<uint64_t>({10, 8}),
        "X's kept receipt published by its own retry");
  }
  {
    // Concurrent attempts for one binding share one publication.
    World w;
    Node a(w, "a");
    auto gate = kj::newPromiseAndFulfiller<void>();
    a.pause("publish", kj::mv(gate.promise));
    auto first = answered(w, a, call());
    while (!a.paused) turns(wait);
    auto second = answered(w, a, call());
    turns(wait, 200);
    check(w.activateCalls == 2, "the second attempt did not reach activation");
    check(w.changes.empty(), "the second attempt published beside the first");
    gate.fulfiller->fulfill();
    auto id = w.idOf("copy");
    check(first.wait(wait) == root(id) && second.wait(wait) == root(id), "both attempts answer");
    check(w.activations == 1 && w.changes == std::vector<uint64_t>{8}, "one commit, published once");
  }
}

// Each namespace check and each live check stops the step it guards.
void deletionChecks(kj::WaitScope& wait) {
  {
    // A reservation that never became live: no grant, no write.
    World w;
    auto id = hexId(999);
    w.registrations[id] = {id, TENANT, NamespaceRegistration::DATABASE, 1024, 2};
    Node a(w, "a");
    a.replay = RestoreIO::Reservation{root(id), pointAt(3)};
    refuses(run(a, call()), wait, "copied into a reservation that is not live");
    check(w.grants == 0 && w.stageCalls == 0, "took a grant before the reservation was live");
  }
  {
    // Step 1 of deletion commits after the first check, before the grant.
    World w;
    Node a(w, "a");
    w.before = [&](std::string_view step) {
      if (step == "fence" && w.latest().databases.at("copy").status == "restoring") w.abandon("copy", false);
    };
    refuses(run(a, call()), wait, "copied into a deleting destination");
    check(w.reads == 0 && w.stageCalls == 0, "copied after the destination became deleting");
  }
  for (bool sourceSide: {false, true}) {
    // Only the deleted mark is visible yet.
    World w;
    Node a(w, "a");
    w.before = [&](std::string_view step) {
      if (step == "fence") w.marks.insert(sourceSide ? sourceId : w.idOf("copy"));
    };
    refuses(run(a, call()), wait, "copied with a deleted namespace");
    check(w.reads == 0 && w.stageCalls == 0, "read or wrote with a deleted namespace");
  }
  for (bool staged: {false, true}) {
    // Step 1 of the source's deletion commits at 8. Its mark is not written
    // yet. Copying stops while it needs source pages.
    World w;
    {
      Node a(w, "a");
      if (staged) {
        a.stopBefore = "finish";
      } else {
        a.stopAfter = "stage";
        a.stopCount = 2;
      }
      refuses(run(a, call()), wait, "the first attempt was meant to stop");
    }
    check(w.edit([](Manifest& m) { m.databases.at("original").status = "deleting"; }) == 8,
        "the source is deleting at 8");
    auto reads = w.reads, stages = w.stages;
    Node b(w, "b");
    if (staged) {
      check(run(b, call()).wait(wait) == root(w.idOf("copy")) && w.reads == reads,
          "finish the staged image without the source");
    } else {
      refuses(run(b, call()), wait, "copied from a deleting source");
      check(w.reads == reads && w.stages == stages && w.activations == 0, "read a deleting source");
    }
  }
  for (bool mark: {true, false}) {
    // Deletion during verification: the mark, or step 1 alone. activate is
    // never asked.
    World w;
    Node a(w, "a");
    bool once = false;
    w.before = [&](std::string_view step) {
      if (step != "target" || std::exchange(once, true)) return;
      if (mark) w.marks.insert(w.idOf("copy"));
      else w.abandon("copy", false);
    };
    refuses(run(a, call()), wait, "activated a deleting destination");
    check(once && w.finishes == 1 && w.activateCalls == 0, "asked to activate a deleting destination");
  }
}

// Two concurrent retries of X and a conflicting request Y, in three orders:
// X first, Y first, and X's first retry fencing last, after the other one
// started copying. Deletion comes before each step in turn, with the final
// upload or activation reply lost, a publication refused once, or neither.
// Late copies arrive under every grant that can no longer write. Only a live
// receipt, once published, makes a success.
void schedules(kj::WaitScope& wait) {
  unsigned runs = 0;
  const auto x = call(), y = call("copy", "Restore-00000002", int64_t{60});
  for (unsigned order = 0; order < 3; ++order) {
    const auto& held = order == 1 ? y : x;
    const auto point = order == 1 ? pointAt(5) : pointAt(3);
    for (std::string fault: {"", "finish", "activate", "publish"}) {
      for (unsigned at = 1;; ++at) {
        World w;
        bool deleted = false, activatedFirst = false;
        w.before = [&](std::string_view) {
          if (deleted || w.steps < at) return;
          auto m = w.latest();
          auto it = m.databases.find("copy");
          if (it == m.databases.end() || it->second.status == "deleting") return;
          activatedFirst = it->second.status == "active";
          w.abandon("copy");
          deleted = true;
        };
        bool once = false;
        auto hit = [&](std::string_view step) { return step == fault && !std::exchange(once, true); };
        if (fault == "publish") w.refuse = hit;
        else w.lose = hit;
        Node a(w, "a"), b(w, "b"), other(w, "other");
        if (order == 2) {
          a.lagAt = "fence";
          a.lagUntil = [&] { return std::ranges::find(w.log, "b staged 1") != w.log.end(); };
        }
        std::optional<kj::Promise<Database>> po;
        if (order == 1) po = answered(w, other, y);
        auto pa = answered(w, a, x);
        auto pb = answered(w, b, x);
        if (order != 1) po = answered(w, other, y);
        auto ra = outcome(kj::mv(pa), wait), rb = outcome(kj::mv(pb), wait), ro = outcome(kj::mv(*po), wait);
        check(order == 1 ? !ra && !rb : !ro, "a conflicting request took the name");
        auto id = w.idOf("copy");
        auto& t = w.targets[id];
        uint64_t superseded = deleted ? t.grants : t.grants > 0 ? t.grants - 1 : 0;
        for (uint64_t grant = 1; grant <= superseded; ++grant) {
          for (const auto& [n, page]: t.pages) w.late.push_back({id, grant, n, Page{PAGE, 'z'}});
        }
        auto before = t.pages;
        w.deliverLate();
        check(w.targets[id].pages == before, "a late copy landed");
        Node r(w, "retry");
        auto rr = outcome(answered(w, r, held), wait);
        for (auto [node, result]: {std::pair{&a, ra}, std::pair{&b, rb}, std::pair{&other, ro}, std::pair{&r, rr}}) {
          check(!result || (*result == root(id) && sawReceipt(*node, held, *result, point)),
              "success without a live receipt");
        }
        check(w.activations <= 1 && w.drawn == 1 && w.selections == 1, "one destination, activated at most once");
        if (deleted) {
          check(!rr, "a deleting destination supplied success");
          check(activatedFirst || w.activations == 0, "activated after abandonment");
        } else {
          check(rr && w.activations == 1 && w.stored(id) == pagesAt(point.through),
              "the retry returns the restored image");
          if (order == 2 && fault.empty()) {
            auto copied = std::ranges::find(w.log, "b staged 1"), fenced = std::ranges::find(w.log, "a fenced");
            check(copied < fenced && fenced != w.log.end() && std::ranges::find(w.log, "b finished") == w.log.end(),
                "A's grant superseded B's copy");
          }
        }
        ++runs;
        if (!deleted) break;
      }
    }
  }
  check(runs > 400, "the schedules reached every step");
  std::printf("%u schedules\n", runs);
}

}  // namespace

int main() {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  destinationOwner(wait);
  copiesAndActivates(wait);
  lostActivation(wait);
  deletionReleasesIdentity(wait);
  orderedDigest(wait);
  history(wait);
  restoreTime(wait);
  copyAuthorization(wait);
  publication(wait);
  deletionChecks(wait);
  schedules(wait);
  lockPages(wait);
}
