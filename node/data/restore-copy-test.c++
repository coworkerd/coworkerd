#include "restore-copy.h"

#include <kj/async.h>
#include <kj/debug.h>

#include <algorithm>
#include <functional>
#include <map>
#include <optional>
#include <set>
#include <stdexcept>
#include <string>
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

// Page n is at index n - 1. Pages 2 and 3 always differ.
using Pages = std::vector<std::string>;
Pages pagesAt(uint64_t through) {
  Pages pages;
  for (uint32_t n = 1; n <= PAGES; ++n) pages.emplace_back(PAGE, char('A' + (through * 7 + n) % 26));
  return pages;
}
Pages exchanged(Pages pages) {
  std::swap(pages[1], pages[2]);
  return pages;
}
// Like the LTX checksum, the aggregate ignores the order of pages.
uint64_t aggregate(const Pages& pages) {
  uint64_t sum = 0;
  for (const auto& page: pages) {
    uint64_t h = 1469598103934665603ull;
    for (unsigned char c: page) h = (h ^ c) * 1099511628211ull;
    sum ^= h;
  }
  return sum | 1ull << 63;
}
std::string digestOf(const Pages& pages) {
  RestoreImageDigest digest;
  digest.begin(PAGE, pages.size());
  for (uint32_t n = 1; n <= pages.size(); ++n) digest.page(n, pages[n - 1]);
  return digest.finish();
}
// Time 10 * t selects the commit through t. The source keeps 3 and 5.
Bookmark pointAt(uint64_t through) {
  auto pages = pagesAt(through);
  return {source, through, aggregate(pages), digestOf(pages)};
}
RestorePosition position(const Bookmark& b) {
  return {b.database.object.objectId, b.database.number, b.through, b.checksum, b.imageSha256};
}
Bookmark bookmark(const RestorePosition& p) {
  return {{{sourceId, p.objectId}, p.database}, p.through, p.checksum, p.imageSha256};
}
RestoreCall call(std::string name = "copy", std::string operation = "Restore-00000001",
    std::variant<int64_t, Bookmark> requested = int64_t{40}) {
  return {TENANT, std::move(name), std::move(operation), source, std::move(requested)};
}
RestoreIntent intentOf(const RestoreCall& c, const Bookmark& point) {
  RestoreIntent intent{c.operationId, sourceId, {}, position(point)};
  if (auto time = std::get_if<int64_t>(&c.requested)) intent.requested = *time;
  else intent.requested = position(std::get<Bookmark>(c.requested));
  return intent;
}
const std::string USER(PAGE, 'u');

struct Target {
  uint64_t grants = 0;
  unsigned writing = 0;
  std::optional<RestoreImage> declared;
  std::map<uint32_t, std::string> pages;
  uint32_t next = 1;
  bool complete = false;
  Pages content() const {
    Pages out;
    for (const auto& [n, bytes]: pages) out.push_back(bytes);
    return out;
  }
};

struct Late {
  std::string id;
  RestoreCopy::Grant grant;
  uint32_t number;
  std::string bytes;
};

// What survives a restart: the bucket, the namespace records and the copy
// path. Each step can run a hook first and lose its reply after its effect.
struct World {
  std::map<uint64_t, std::string> revisions;
  uint64_t hint = 0;
  bool hintFollows = true;
  std::map<std::string, NamespaceRegistration> registrations;
  std::set<std::string> marks;
  std::map<uint64_t, Pages> history;
  std::map<uint64_t, std::pair<uint64_t, Pages>> substitutes;  // a source breaking its contract
  std::map<std::string, Target> targets;
  std::vector<Late> late;
  unsigned drawn = 0, selections = 0, reads = 0, grants = 0, stageCalls = 0, stages = 0, finishes = 0;
  unsigned activations = 0, dropped = 0, steps = 0;
  std::vector<std::string> log;
  std::function<void(std::string_view)> before;
  std::function<bool(std::string_view)> lose;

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
    for (uint64_t through: {3, 5}) history[through] = pagesAt(through);
  }

  Manifest read(uint64_t revision) const {
    return state::decodeManifest(revisions.at(revision), TENANT, revision);
  }
  Manifest latest() const { return read(revisions.rbegin()->first); }
  void edit(const std::function<void(Manifest&)>& change) {
    auto m = latest();
    ++m.revision;
    change(m);
    revisions.emplace(m.revision, state::encodeManifest(m, {}));
    if (hintFollows) hint = m.revision;
  }
  void note() {
    edit([](Manifest& m) { m.note = "edit " + std::to_string(m.revision); });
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
    return held == intentOf(c, bookmark(held.resolved));
  }
  RestoreIO::Reservation reserve(const RestoreCall& c) {
    auto m = latest();
    for (const auto& [name, db]: m.databases) {
      for (const auto& held: {db.restore, db.restoreReceipt}) {
        if (!held || held->operationId != c.operationId) continue;
        KJ_REQUIRE(name == c.name && same(c, *held), "operation id in use");
        return {root(db.id), bookmark(held->resolved)};
      }
    }
    KJ_REQUIRE(!m.databases.contains(c.name), "name in use");
    ++selections;
    Bookmark point;
    if (auto time = std::get_if<int64_t>(&c.requested)) {
      auto it = history.upper_bound(*time / 10);
      KJ_REQUIRE(it != history.begin(), "no restore point");
      point = pointAt(std::prev(it)->first);
    } else {
      point = std::get<Bookmark>(c.requested);
      KJ_REQUIRE(history.contains(point.through) && point == pointAt(point.through), "no restore point");
    }
    auto id = hexId(100 + ++drawn);
    registrations[id] = {id, TENANT, NamespaceRegistration::DATABASE, 1024, 2};
    auto intent = intentOf(c, point);
    edit([&](Manifest& m) { m.databases[c.name] = {{id, m.revision, "restoring", 1024}, intent}; });
    return {root(id), point};
  }
  // The activation adapter: one conditional change against the latest revision.
  void activate(const std::string& name, const std::string& id, const RestoreIntent& intent) {
    auto m = latest();
    auto it = m.databases.find(name);
    if (it == m.databases.end() || it->second.id != id || it->second.status != "restoring" ||
        it->second.restore != intent) {
      return;
    }
    edit([&](Manifest& m) {
      auto& db = m.databases.at(name);
      db.restoreReceipt = std::exchange(db.restore, std::nullopt);
      db.status = "active";
    });
    ++activations;
  }
  // Deletion flow step 1, and step 2 unless told otherwise.
  void abandon(const std::string& name, bool mark = true) {
    auto id = idOf(name);
    edit([&](Manifest& m) {
      auto& db = m.databases.at(name);
      db.status = "deleting";
      db.restore.reset();
      db.restoreReceipt.reset();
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
    edit([&](Manifest& m) { m.databases.erase(name); });
  }

  bool writable(const std::string& id, RestoreCopy::Grant grant) const {
    auto t = targets.find(id);
    return t != targets.end() && t->second.grants == grant && registrations.contains(id) && !marks.contains(id);
  }
  // Writes of a stopped process that arrive after its restart.
  void deliverLate() {
    for (auto& l: std::exchange(late, {})) {
      if (writable(l.id, l.grant)) targets[l.id].pages[l.number] = l.bytes;
      else ++dropped;
    }
  }
  // A client of the served database. The commit advances the target.
  void userWrite(const std::string& name, uint32_t number, std::string bytes) {
    const auto db = live().databases.at(name);
    check(db.status == "active", "wrote to an unserved database");
    auto& t = targets.at(db.id);
    t.pages[number] = std::move(bytes);
    t.declared->through += 1;
  }
  Pages stored(const std::string& id) const { return targets.at(id).content(); }
};

// One process holding the four adapters. A restart is a new node.
struct Node final: RestoreIO, RestoreCopy, RestoreActivation, state::NamespaceReader {
  World& w;
  std::string who;
  std::optional<Reservation> replay;  // a reservation adapter answering from memory
  std::string pauseAt, stopBefore, stopAfter;
  unsigned pauseCount = 1, stopCount = 1;
  std::optional<kj::ForkedPromise<void>> resume;
  bool paused = false, stopped = false;
  std::optional<Manifest> lastLive;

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
    KJ_REQUIRE(!stopped, "process stopped");
    ++w.steps;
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

  kj::Promise<Reservation> reserve(RestoreCall c) override {
    co_await step("reserve");
    if (replay) co_return *replay;
    auto r = w.reserve(c);
    reply("reserve");
    co_return r;
  }

  kj::Promise<bool> readSource(const Bookmark& point, RestorePages& sink) override {
    co_await step("source");
    ++w.reads;
    uint64_t through = point.through;
    Pages pages;
    if (auto s = w.substitutes.find(through); s != w.substitutes.end()) {
      std::tie(through, pages) = s->second;
    } else if (auto h = w.history.find(through); h != w.history.end() && point == pointAt(through)) {
      pages = h->second;
    } else {
      co_return false;
    }
    co_await sink.begin({PAGE, uint32_t(pages.size()), through, aggregate(pages)});
    for (uint32_t n = 1; n <= pages.size(); ++n) {
      co_await step("source page");
      co_await sink.page(n, pages[n - 1]);
    }
    co_return true;
  }

  kj::Promise<Grant> fence(const Database& db) override {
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
    auto id = db.object.namespaceId;
    co_await step("progress");
    const auto& t = w.targets[id];
    co_return Progress{t.declared, t.next, t.complete};
  }

  kj::Promise<void> readTarget(const Database& db, uint32_t past, RestorePages& sink) override {
    auto id = db.object.namespaceId;
    co_await step("target");
    auto t = w.targets[id];
    KJ_REQUIRE(t.declared.has_value(), "nothing staged");
    co_await sink.begin(*t.declared);
    for (const auto& [n, bytes]: t.pages) {
      if (n < past) co_await sink.page(n, bytes);
    }
  }

  kj::Promise<bool> stage(const Database& db, Grant grant, const RestoreImage& image, uint32_t number,
      std::string_view view) override {
    auto id = db.object.namespaceId;
    auto declared = image;
    std::string bytes(view);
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
    KJ_REQUIRE(t.declared == declared && number == t.next, "page out of order");
    t.pages[number] = bytes;
    t.next = number + 1;
    ++w.stages;
    w.log.push_back(who + " staged " + std::to_string(number));
    reply("stage");
    co_return true;
  }

  kj::Promise<bool> finish(const Database& db, Grant grant, const RestoreImage& image) override {
    auto id = db.object.namespaceId;
    auto declared = image;
    co_await step("finish");
    if (!w.writable(id, grant)) co_return false;
    auto& t = w.targets[id];
    KJ_REQUIRE(t.declared == declared && t.pages.size() == declared.pageCount && t.next > declared.pageCount,
        "incomplete upload");
    KJ_REQUIRE(aggregate(t.content()) == declared.checksum, "upload checksum mismatch");
    t.complete = true;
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

  kj::Promise<void> activate(std::string tenant, std::string name, std::string id, RestoreIntent intent) override {
    co_await step("activate");
    KJ_REQUIRE(tenant == TENANT, "another tenant");
    w.activate(name, id, intent);
    w.log.push_back(who + " activated");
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

kj::Promise<Database> run(Node& node, RestoreCall c) { return restore(node, node, node, node, std::move(c)); }

// The node's last live read held exactly this receipt on an active entry.
bool sawReceipt(const Node& node, const RestoreCall& c, const Database& target) {
  if (!node.lastLive) return false;
  auto it = node.lastLive->databases.find(c.name);
  return it != node.lastLive->databases.end() && root(it->second.id) == target &&
      it->second.status == "active" && !it->second.restore && it->second.restoreReceipt &&
      World::same(c, *it->second.restoreReceipt);
}

void copiesAndActivates(kj::WaitScope& wait) {
  for (auto requested: {std::variant<int64_t, Bookmark>(int64_t{40}), std::variant<int64_t, Bookmark>(pointAt(5))}) {
    World w;
    Node node(w);
    auto c = call("copy", "Restore-00000001", requested);
    auto point = requested.index() == 0 ? pointAt(3) : pointAt(5);
    auto target = run(node, c).wait(wait);
    auto db = w.live().databases.at("copy");
    check(target == root(db.id) && db.status == "active" && !db.restore, "activate the reserved destination");
    check(w.read(7).databases.at("copy").restore == intentOf(c, point) && w.latest().revision == 8,
        "reserve at revision 7 and activate at 8");
    check(db.restoreReceipt == intentOf(c, point), "move the reserved Restore object unchanged");
    check(w.stored(db.id) == pagesAt(point.through) && w.targets.at(db.id).complete, "copy exactly the reserved image");
    check(w.selections == 1 && w.reads == 1 && w.stages == PAGES && w.finishes == 1 && w.activations == 1,
        "copy and activate once");
    check(w.history.size() == 2 && w.history.at(3) == pagesAt(3), "leave the source untouched");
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
        check(sawReceipt(b, c, root(id)), "answer from the receipt at 10");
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
  Node b3(w, "b3");
  auto fresh = run(b3, x).wait(wait);
  check(w.drawn == drawn + 1 && fresh == root(w.idOf("copy")), "identical retries create one destination");
  check(fresh != root(id) && fresh != yTarget, "never return an old destination");
  check((!r1 || *r1 == fresh) && (!r2 || *r2 == fresh), "both retries share the destination");
  check(w.stored(fresh.object.namespaceId) == pagesAt(3), "the fresh destination holds the reserved image");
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
}

// Decision 83: activation ends permission to start copying, in both orders
// and across a restart.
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
    check(pa.wait(wait) == root(id) && sawReceipt(a, call(), root(id)), "A matches the live receipt");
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
    check(pa.wait(wait) == root(id) && sawReceipt(a, call(), root(id)), "A matches the live receipt");
    check(w.targets.at(id).pages.at(1) == USER && w.stages == PAGES && w.stageCalls == PAGES + 1,
        "A's first write was refused");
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
    // Restart order: A's finish lands but its reply is lost, and a duplicate
    // of A's last page write is still in flight when A stops.
    World w;
    {
      Node a(w, "a");
      a.stopAfter = "finish";
      refuses(run(a, call()), wait, "A returned after its finish reply was lost");
    }
    auto id = w.idOf("copy");
    w.late.push_back({id, 1, PAGES, pagesAt(3)[PAGES - 1]});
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
  {
    // The destination mark appears after the copy, during verification.
    World w;
    Node a(w, "a");
    w.before = [&](std::string_view step) {
      if (step == "target") w.marks.insert(w.idOf("copy"));
    };
    refuses(run(a, call()), wait, "activated a deleted destination");
    check(w.finishes == 1 && w.activations == 0, "activated a deleted destination");
  }
}

// Two concurrent retries and a conflicting request. Deletion before each
// step, with the final upload or activation reply lost or not. Late copies
// arrive after abandonment. Only a live receipt makes a success.
void schedules(kj::WaitScope& wait) {
  unsigned runs = 0;
  for (std::string lost: {"", "finish", "activate"}) {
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
      w.lose = [&](std::string_view step) { return step == lost && !std::exchange(once, true); };
      Node a(w, "a"), b(w, "b"), other(w, "other");
      auto c = call();
      auto pa = run(a, c);
      auto pb = run(b, c);
      auto po = run(other, call("copy", "Restore-00000002", int64_t{60}));
      auto ra = outcome(kj::mv(pa), wait), rb = outcome(kj::mv(pb), wait), ro = outcome(kj::mv(po), wait);
      check(!ro, "a conflicting request took the name");
      auto id = w.idOf("copy");
      // Stale copies of every page in flight under the first grant.
      for (const auto& [n, bytes]: w.targets[id].pages) w.late.push_back({id, 1, n, std::string(PAGE, 'z')});
      auto before = w.targets[id].pages;
      w.deliverLate();
      Node r(w, "retry");
      auto rr = outcome(run(r, c), wait);
      for (auto [node, result]: {std::pair{&a, ra}, std::pair{&b, rb}, std::pair{&r, rr}}) {
        check(!result || (*result == root(id) && sawReceipt(*node, c, *result)), "success without a live receipt");
      }
      check(w.activations <= 1 && w.drawn == 1 && w.selections == 1, "one destination, activated at most once");
      if (deleted) {
        check(!rr, "a deleting destination supplied success");
        check(w.targets[id].pages == before, "a late copy landed after abandonment");
        check(activatedFirst || w.activations == 0, "activated after abandonment");
      } else {
        check(ra || rb || rr, "an uninterrupted restore did not complete");
        check(rr && w.activations == 1 && w.stored(id) == pagesAt(3), "the retry returns the restored image");
      }
      ++runs;
      if (!deleted) break;
    }
  }
  check(runs > 60, "the schedules reached every step");
}

}  // namespace

int main() {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  copiesAndActivates(wait);
  lostActivation(wait);
  deletionReleasesIdentity(wait);
  orderedDigest(wait);
  history(wait);
  copyAuthorization(wait);
  deletionChecks(wait);
  schedules(wait);
}
