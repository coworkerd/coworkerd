#include "bucket-maintenance.h"
#include "bucket-test-support.h"

namespace {
using namespace coworkerd;
using namespace coworkerd::control;
using namespace coworkerd::control::fixture;
using namespace coworkerd::state;

struct Reports {
  std::vector<std::pair<CodeKey, uint64_t>> unused;
  std::vector<CodeKey> missing;
  std::vector<std::string> deleted;
  void reportMissing(std::string tenant, std::string worker, std::string version, CodeKey key) {
    check(tenant == "a" && worker == "site" && version == "one", "wrong version report");
    missing.push_back(key);
  }
  void reportDeleted(std::string tenant, std::string id) {
    check(tenant == "a", "wrong tenant report");
    deleted.push_back(id);
  }
  void reportUnreferenced(CodeKey key, uint64_t age) { unused.emplace_back(key, age); }
};

void pages(kj::WaitScope& wait) {
  Rig r;
  r.seed();
  Reports reports;
  BucketMaintenance io(r.names, reports, 3000);
  check(io.sweepWindowMs() == 3000, "wrong sweep window");
  auto& o = r.o;
  const auto first = key(ManifestKey{"a", 1});
  auto second = module("a", "staged");
  o.data[key(second.key)] = second.bytes;
  o.add(Record{other, "b", Record::DATABASE, 1024, 7});
  o.data[mark] = "untouched";
  auto ns = key(NamespaceKey{other, false});
  // The same opaque continuation occurs independently in both listings.
  o.listing = [&](std::string p, uint32_t limit, std::string after) -> std::optional<ObjectListingPage> {
    check(limit == 3 && (after.empty() || after == "a/b"), "lost listing parameters");
    ObjectListingPage page;
    if (p == tenantPrefix("a")) {
      if (after.empty()) page.objects = {{first}, {p + "unknown"}};
      else page.objects = {{key(second.key)}};
    } else {
      check(p == namespacesPrefix(), "wrong sweep prefix");
      if (after.empty()) page.objects = {{reg}, {mark}, {ns}};
      else page.objects = {{key(NamespaceKey{cls, false})}};
    }
    if (after.empty()) page.nextToken = "a/b";
    return page;
  };
  std::string cursor;
  for (auto expected: {first, key(second.key), reg, key(NamespaceKey{cls, false})}) {
    auto page = io.scan("a", cursor, 3).wait(wait);
    check(page.entries.size() == 1 && key(page.entries[0].key) == expected && page.entries[0].ageMs == 4000,
        "wrong maintenance key or store age");
    cursor = page.continuation;
    check(cursor.empty() == (expected == key(NamespaceKey{cls, false})), "wrong end of sweep");
  }
  failed(wait, io.scan("a", "bad", 3));
  o.date = 0;
  failed(wait, io.scan("a", "", 3));
  o.date = 5000;
  o.listing = [&](auto, auto, auto) -> std::optional<ObjectListingPage> {
    return ObjectListingPage{{{key(ManifestKey{"b", 1})}}, {}, {}};
  };
  failed(wait, io.scan("a", "", 3));
  o.listing = {};
  o.data.erase(mark);
  o.cycle = true;
  auto page = io.jobs.sweep("a", "", 100).wait(wait);
  for (int i = 0; i < 2; ++i) page = io.jobs.sweep("a", page, 100).wait(wait);
  failed(wait, io.jobs.sweep("a", page, 100));
  check(o.pages == 3, "did not stop at the first repeated continuation");
}

void retained(kj::WaitScope& wait) {
  Rig r;
  r.seed();
  auto& o = r.o;
  Reports reports;
  BucketMaintenance io(r.names, reports, 500);
  check(!io.dataEmpty(db).wait(wait), "missed data");
  o.uploads.clear();
  check(!io.dataEmpty(db).wait(wait), "missed a committed object");
  o.data.erase(prefix + "data");
  o.uploads[prefix + "part"] = "pending";
  check(!io.dataEmpty(db).wait(wait) && !o.uploads.empty(), "ignored or aborted unfinished upload");
  o.uploads.clear();
  check(io.dataEmpty(db).wait(wait), "clean prefix reported busy");

  o.add(Record{other, "a", Record::DATABASE, 1024, 7});
  auto m = o.revision(1);
  m.revision = 2;
  m.databases.at("db").status = "restoring";
  m.databases.at("db").restore = restoreIntent;
  o.seed(m);
  m.databases.clear();
  m.workers.clear();
  m.revision = 3;
  o.seed(m);
  for (auto id: {db, cls, other})
    check(io.retainedReferences(id).wait(wait), "missed an older or restoring reference");

  const auto one = key(ManifestKey{"a", 1}), two = key(ManifestKey{"a", 2}), three = key(ManifestKey{"a", 3});
  unsigned pages = 0;
  o.listing = [&](std::string p, auto, std::string token) -> std::optional<ObjectListingPage> {
    check(p == manifestsPrefix("a") && ++pages < 5, "unbounded or misdirected retained scan");
    return ObjectListingPage{{}, {}, token == "A" ? "B" : "A"};
  };
  failed(wait, io.retainedReferences(db));
  check(pages == 3, "repeated retained token");
  o.listing = [&](auto, auto, auto) -> std::optional<ObjectListingPage> {
    return ObjectListingPage{{{key(ManifestKey{"a", 5})}}, {}, {}};
  };
  failed(wait, io.retainedReferences(db));
  o.listing = {};

  io.jobs.repair("a", "", 100).wait(wait);
  check(decodeCurrentHint(CurrentHint::TENANT, o.data.at(directory)) == 3, "hint was not repaired");
  o.writerAllowed = false;
  failed(wait, io.removeRevision("a", 1));
  o.writerAllowed = true;
  failed(wait, io.removeRevision("a", 0));
  check(!o.count("remove " + one) && o.data.contains(directory), "unverified prune");
  o.removeReply = ObjectResponse{500, {}};
  failed(wait, io.removeRevision("a", 1));
  check(o.count("remove " + one) == 1 && o.data.contains(one), "retried failed delete");
  o.removeReply = ObjectResponse{204, {}};
  failed(wait, io.jobs.prune("a", 2));
  check(o.count("remove " + one) == 2 && o.data.contains(one), "skipped prune confirmation");
  o.removeReply.reset();
  io.jobs.prune("a", 2).wait(wait);
  check(o.count("remove " + one) == 3 && !o.data.contains(one) && o.data.contains(two) &&
      o.data.contains(three) && o.data.contains(directory), "wrong prune set");
  m.revision = 4;
  o.seed(m);
  io.jobs.prune("a", 2).wait(wait);
  check(!io.retainedReferences(other).wait(wait), "pruned restore still counted");
  o.data.erase(reg);
  failed(wait, io.retainedReferences(db));
}

void orphans(kj::WaitScope& wait) {
  Rig r;
  r.seed();
  auto& o = r.o;
  o.date = 101000;
  o.add(Record{other, "a", Record::DATABASE, 1024, 7});
  const auto tombstone = key(NamespaceKey{other, true});
  Reports reports;
  BucketMaintenance io(r.names, reports, 500);
  auto run = [&] {
    std::string cursor;
    do {
      cursor = io.jobs.sweep("a", cursor, 100).wait(wait);
    } while (!cursor.empty());
  };
  run();
  run();
  check(!o.data.contains(tombstone), "marked an unsettled introduction");
  auto m = o.revision(1);
  m.revision = 2;
  o.seed(m);
  const auto pending = dataPrefix(other) + "upload";
  o.uploads[pending] = "id";
  run();
  check(!o.data.contains(tombstone) && o.uploads.contains(pending), "ignored open multipart upload");
  o.uploads.erase(pending);
  run();
  run();
  check(o.count("write " + tombstone) == 1 && o.count("stop " + other) == 1 &&
      o.data.contains(reg) && !o.data.contains(mark) && o.data.contains(prefix + "data"),
      "lost orphan history or touched a mapped namespace");
}

void sweep(kj::WaitScope& wait) {
  Rig r;
  r.seed();
  auto& o = r.o;
  o.date = 101000;
  Reports reports;
  BucketMaintenance io(r.names, reports, 500);
  auto m = o.revision(1);
  m.revision = 2;
  auto script = module("a", "export default {}"), unused = module("a", "unused");
  auto tree = package("a", {{{"main.js", "esm", script.key.hash, script.bytes.size()}}, {}, 0});
  VersionDefinition v;
  v.versionId = "one";
  v.compatibilityDate = "2025-01-01";
  v.mainModule = "main.js";
  v.contentHash = tree.key.hash;
  auto code = definition("a", "site", v);
  m.workers["site"].versions["one"] = {code.key.hash, 1};
  o.seed(m);
  for (const auto& item: {script, tree, code, unused}) o.data[key(item.key)] = item.bytes;
  auto run = [&] {
    std::string page;
    do {
      page = io.jobs.sweep("a", page, 100).wait(wait);
    } while (!page.empty());
  };
  check(io.latestReferences(script.key).wait(wait) && !io.latestReferences(unused.key).wait(wait),
      "wrong transitive reference");
  run();
  check(reports.unused == std::vector<std::pair<CodeKey, uint64_t>>{{unused.key, 100000}} &&
      reports.deleted.empty() && reports.missing.empty() && o.data.contains(key(unused.key)),
      "wrong age, report or content deletion");
  o.data.erase(key(unused.key));
  o.data.erase(reg);
  o.data.erase(key(script.key));
  failed(wait, io.latestReferences(code.key));
  run();
  check(reports.deleted == std::vector<std::string>{db} && reports.missing == std::vector<CodeKey>{script.key},
      "missing version or namespace report");
}
}  // namespace

int main() {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  pages(wait);
  retained(wait);
  orphans(wait);
  sweep(wait);
}
