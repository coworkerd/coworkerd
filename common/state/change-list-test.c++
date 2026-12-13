#include "change-list.h"

#include <kj/debug.h>

#include <algorithm>
#include <iostream>
#include <set>
#include <stdexcept>
#include <utility>

namespace {
using namespace coworkerd;
using namespace coworkerd::state;
using Staged = ChangeReader::Staged;

const std::string a(16, 'a'), b(16, 'b'), ns(64, 'c');

void check(bool ok, const char* what) {
  if (!ok) throw std::runtime_error(what);
}

template <typename F>
void rejects(F operation, const char* what) {
  try {
    operation();
  } catch (const kj::Exception&) {
    return;
  } catch (const std::invalid_argument&) {
    return;
  }
  throw std::runtime_error(what);
}

Change edit(uint64_t revision, std::string id = "hot") {
  return {{{std::move(id), revision}}, {}, {}};
}

struct Bucket final: ChangeBucket {
  struct Object {
    std::string bytes;
    uint64_t modified;
  };
  std::map<std::string, Object> objects;
  std::vector<std::string> gets, removes;
  std::vector<std::pair<std::string, std::string>> creates;
  uint64_t now = 100;
  unsigned pages = 0;
  bool loseReply = false, delay = false, emptyFirst = false, unreadable = false;
  std::function<void()> beforeRead;
  std::function<void(unsigned)> onPage;

  void put(ChangeKey at, Change change, uint64_t modified = 100) {
    objects[key(at)] = {encodeChange(change), modified};
  }

  kj::Promise<bool> createOnce(std::string name, std::string bytes) override {
    creates.emplace_back(name, bytes);
    KJ_REQUIRE(!delay, "create still in flight");
    bool created = objects.emplace(name, Object{bytes, now}).second;
    KJ_REQUIRE(!loseReply, "create reply lost");
    co_return created;
  }
  kj::Promise<std::optional<std::string>> read(std::string name) override {
    gets.push_back(name);
    if (beforeRead) std::exchange(beforeRead, {})();
    KJ_REQUIRE(!unreadable, "read failed");
    if (!objects.contains(name)) co_return std::nullopt;
    co_return objects.at(name).bytes;
  }
  kj::Promise<ObjectListingPage> listPage(std::string prefix, uint32_t limit, std::string token) override {
    check(prefix == changesPrefix() && limit, "wrong listing");
    ++pages;
    if (onPage) onPage(pages);
    ObjectListingPage page;
    page.dateUnixMs = now;
    if (token.empty() && emptyFirst) {
      page.nextToken = "empty";
      co_return page;
    }
    auto it = objects.upper_bound(token == "empty" ? "" : token);
    while (it != objects.end() && page.objects.size() < limit) {
      page.objects.push_back({it->first, it->second.modified, {}, 0, now});
      ++it;
    }
    if (it != objects.end()) page.nextToken = page.objects.back().key;
    co_return page;
  }
  kj::Promise<void> remove(std::string name) override {
    removes.push_back(name);
    objects.erase(name);
    return kj::READY_NOW;
  }
};

// Neighboring catalog. Facts are independent of the change list, and
// the same reader is used for a direct fetch and a requested refresh.
struct Catalog {
  Cursor facts, loaded;
  std::map<std::string, bool> hosts;
  std::set<std::string> stopped;
  std::vector<std::string> reads;
  unsigned rechecks = 0;
  bool fail = false;
  std::function<void()> duringRecheck;

  uint64_t direct(const std::string& id) {
    reads.push_back(id);
    return facts.at(id);
  }
  kj::Promise<void> operator()(Changes changes) {
    KJ_REQUIRE(!fail, "refresh failed");
    if (changes.recheckLoaded) {
      ++rechecks;
      hosts.clear();
      for (auto& [id, revision] : loaded) revision = direct(id);
      if (duringRecheck) std::exchange(duringRecheck, {})();
    }
    for (auto& change : changes.entries) {
      for (auto& id : change.deletedNamespaces) stopped.insert(id);
      for (auto& host : change.claimedHostnames) hosts.erase(host);
      for (auto& [id, revision] : change.revisions) {
        if (loaded.contains(id) && revision > loaded.at(id)) loaded[id] = direct(id);
      }
    }
    co_return;
  }
};

void codec() {
  Change original{{{"z", 1}, {"a", UINT64_MAX}}, {ns}, {"a.example", "b.example"}};
  auto bytes = encodeChange(original);
  check(decodeChange(bytes) == original, "change codec lost data");
  check(bytes.starts_with(R"({"format":1,"revisions":{"a":"18446744073709551615","z":"1"})"),
      "noncanonical change");
  check(decodeChange(bytes.substr(0, bytes.size() - 1) + R"(,"future":false})") == original,
      "unknown field rejected");
  for (auto bad : {"", "{}", "[]", "null", "{\"format\":1}"})
    check(!decodeChange(bad), "accepted incomplete change");
  auto replace = [&](std::string from, std::string to) {
    auto invalid = bytes;
    invalid.replace(invalid.find(from), from.size(), to);
    check(!decodeChange(invalid), "accepted invalid change field");
  };
  replace("\"format\":1", "\"format\":2");
  replace("\"format\":1", "\"format\":1,\"format\":1");
  replace("\"z\"", "\"a\"");
  replace("\"z\"", "\"A\"");
  replace("\"z\"", "\"z\\u0000bad\"");
  for (auto invalid : {"1", "\"0\"", "\"01\"", "\"1a\"", "\"\"", "\"18446744073709551616\""})
    replace("\"1\"", invalid);
  replace(ns, "unknown");
  replace("a.example", "A.example");
  replace("\"a.example\"", "false");
  replace("claimedHostnames", "omitted");
  rejects([] { encodeChange(edit(0)); }, "wrote revision zero");
  rejects([] { encodeChange(edit(1, "a/b")); }, "wrote invalid tenant");
  rejects([] { encodeChange({{}, {"bad"}, {}}); }, "wrote invalid namespace");
  rejects([] { encodeChange({{}, {}, {"bad"}}); }, "wrote invalid hostname");
}

void append(kj::WaitScope& wait) {
  Bucket bucket;
  PagedChangeStore store(bucket, 1);
  ChangeWriter writer(store);
  Change one{{{"hot", 1}}, {ns}, {"a.example"}};
  bucket.delay = true;
  rejects([&] { writer.append(one).wait(wait); }, "acknowledged an absent create");
  auto sent = bucket.creates.front();
  bucket.delay = false;
  rejects([&] { writer.append(edit(2)).wait(wait); }, "reassigned uncertain position");
  check(bucket.creates.size() == 1, "sent another body before resolution");
  bucket.objects.emplace(sent.first, Bucket::Object{sent.second, 100});
  auto first = writer.append(one).wait(wait);
  check(bucket.creates.back() == sent && first.sequence == 1 && key(first) == sent.first,
      "retry changed bytes or position");
  check(sent.first == writerPrefix(first.writer) + "00000000000000000001", "wrong sequence width");
  bucket.loseReply = true;
  auto second = writer.append(edit(2)).wait(wait);
  check(second.writer == first.writer && second.sequence == 2, "lost reply advanced incorrectly");
  bucket.loseReply = false;
  for (auto different : {edit(1), Change{one.revisions, {}, one.claimedHostnames},
           Change{one.revisions, one.deletedNamespaces, {}}, Change{{{"hot", 2}}, {ns}, {"a.example"}}})
    rejects([&] { appendChange(store, first, different).wait(wait); }, "accepted different content");
  ChangeWriter restarted(store);
  auto fresh = restarted.append(edit(3)).wait(wait);
  check(fresh.writer != first.writer && fresh.sequence == 1, "writer identity reused after restart");

  auto count = bucket.creates.size();
  rejects([&] { writer.announceClaim("a.example", false).wait(wait); }, "announced losing claim");
  auto claim = kj::newPromiseAndFulfiller<bool>();
  auto held = writer.announceClaim("a.example", kj::mv(claim.promise));
  check(!held.poll(wait) && bucket.creates.size() == count, "announced before conditional create");
  claim.fulfiller->fulfill(true);
  auto claimed = held.wait(wait);
  check(claimed.sequence == 3 && store.read(claimed).wait(wait) == Change{{}, {}, {"a.example"}},
      "confirmed claim did not produce its own entry");
}

void pages(kj::WaitScope& wait) {
  Bucket bucket;
  bucket.emptyFirst = true;
  PagedChangeStore store(bucket, 1);
  bucket.put({a, 1}, edit(1), 90);
  bucket.put({a, 2}, edit(2), 91);
  bucket.put({a, 3}, edit(3), 1);
  bucket.put({b, 1}, edit(4), 92);
  bucket.put({b, 2}, edit(5), 0);
  bucket.put({b, 3}, edit(6), 1);
  auto foreign = writerPrefix(a) + "unknown";
  bucket.objects[foreign] = {"", 1};
  auto start = startAtHeads(store).wait(wait);
  check(start == Cursor{{a, 3}, {b, 3}} && bucket.gets.empty() && bucket.pages == 8,
      "startup replayed history or missed a page");
  bucket.pages = 0;
  bucket.onPage = [&](unsigned page) { bucket.now = page >= 6 ? 102 : 100; };
  store.prune(10).wait(wait);
  check(bucket.removes == std::vector{key(ChangeKey{a, 1}), key(ChangeKey{b, 1})},
      "pruning crossed a retained entry or used the wrong page clock");
  check(store.firstKept().wait(wait) == Cursor{{a, 2}, {b, 2}} && bucket.objects.contains(foreign),
      "pruned a name outside the expired prefixes");
  bucket.put({a, 4}, edit(7), 1);
  auto next = advance(store, start, 1).wait(wait);
  check(next.entries == std::vector{edit(7)} && !next.recheckLoaded && next.through.at(a) == 4,
      "restart did not follow by name");
  bucket.objects.clear();
  bucket.put({b, 7}, edit(8));
  bucket.put({b, 8}, edit(9));
  auto late = advance(store, {}, 1).wait(wait);
  check(late.entries == std::vector{edit(8)} && late.entryKeys == std::vector{ChangeKey{b, 7}} &&
      late.through.at(b) == 7 && late.recheckLoaded,
      "late writer skipped first kept entry");
  bucket.objects.clear();
  bucket.put({a, UINT64_MAX}, edit(10));
  check(advance(store, {{a, UINT64_MAX}}, 1).wait(wait).entries.empty(), "cursor wrapped");
}

void orders(kj::WaitScope& wait) {
  // A and B each reserve two positions. Their conditional creates may
  // arrive in either order. Interleave two single-entry reader ticks.
  std::string order = "1234rr";
  unsigned count = 0;
  do {
    Bucket bucket;
    PagedChangeStore store(bucket, 1);
    Catalog catalog;
    catalog.facts = catalog.loaded = {{"hot", 1}};
    ChangeReader reader(store, startAtHeads(store).wait(wait), std::ref(catalog));
    auto poll = [&] {
      auto previous = reader.applied();
      auto old = catalog.loaded;
      reader.poll(1, true, false).wait(wait);
      for (auto& [writer, through] : reader.applied()) {
        check(through >= previous[writer] && through <= 2, "cursor moved backwards or past head");
        if (through) {
          check(bucket.objects.contains(key(ChangeKey{writer, through})), "acknowledged another writer");
          auto expected = (writer == a ? 1 : 3) + through;
          check(catalog.loaded.at("hot") >= expected, "reported before refresh");
        }
      }
      check(catalog.loaded.at("hot") >= old.at("hot"), "older read replaced a newer manifest");
    };
    for (auto event : order) {
      if (event == 'r') {
        poll();
      } else {
        auto index = static_cast<uint64_t>(event - '1');
        auto revision = index + 2;
        catalog.facts["hot"] = std::max(catalog.facts.at("hot"), revision);
        appendChange(store, {index < 2 ? a : b, index % 2 + 1}, edit(revision)).wait(wait);
      }
    }
    for (int i = 0; i < 4; ++i) poll();
    check(reader.applied() == Cursor{{a, 2}, {b, 2}} && catalog.loaded == catalog.facts,
        "two-writer history diverged from direct reads");
    ++count;
  } while (std::next_permutation(order.begin(), order.end()));
  check(count == 360, "missing delivery orders");
}

void loadRace(kj::WaitScope& wait) {
  Bucket bucket;
  PagedChangeStore store(bucket, 1);
  bucket.put({a, 1}, edit(1));
  Catalog catalog;
  catalog.facts = {{"hot", 1}};
  catalog.hosts = {{"miss.example", false}, {"hit.example", true}, {"untouched.example", false}};
  ChangeReader reader(store, startAtHeads(store).wait(wait), std::ref(catalog));
  auto gate = kj::newPromiseAndFulfiller<void>();
  std::vector<Cursor> captures;
  std::vector<uint64_t> published;
  auto load = reader.load("hot", [&](Cursor before) -> kj::Promise<Staged> {
    captures.push_back(before);
    auto captured = catalog.direct("hot");
    if (captures.size() == 1) co_await gate.promise;
    co_return Staged{captured, [&, captured] {
      published.push_back(captured);
      catalog.loaded["hot"] = captured;
    }};
  });
  check(!load.poll(wait) && captures == std::vector{Cursor{{a, 1}}}, "positions captured after first read");
  catalog.facts["hot"] = 2;
  bucket.put({b, 1}, {{{"hot", 2}, {"cold", 7}}, {ns}, {"miss.example", "hit.example"}});
  auto poll = reader.poll(2, true, false);
  check(!poll.poll(wait) && reader.pending() && reader.pending()->through.at(b) == 1 &&
      reader.applied() == Cursor{{a, 1}}, "loading tenant counted as applied");
  check(catalog.stopped.contains(ns) && !catalog.hosts.contains("hit.example") &&
      !catalog.hosts.contains("miss.example") && catalog.hosts.contains("untouched.example"),
      "did not act on deletion or invalidate cached hit and miss");
  rejects([&] { reader.poll(2, true, false).wait(wait); }, "overlapping poll admitted");
  gate.fulfiller->fulfill();
  load.wait(wait);
  poll.wait(wait);
  check(published == std::vector<uint64_t>{2} && captures.size() == 2 &&
      catalog.reads == std::vector<std::string>{"hot", "hot"},
      "late first read escaped or cold tenant fetched");
  check(reader.applied() == Cursor{{a, 1}, {b, 1}} && !reader.pending(), "load progress not released");

  bucket.put({a, 2}, edit(1));
  bucket.put({a, 3}, edit(2, "cold"));
  bucket.put({b, 2}, edit(7, "cold"));
  auto pages = bucket.pages;
  reader.poll(1, false, false).wait(wait);
  reader.poll(1, false, false).wait(wait);
  check(reader.applied() == Cursor{{a, 2}, {b, 2}} && bucket.pages == pages &&
      catalog.loaded.at("hot") == 2 && catalog.reads.size() == 2, "unfair named reads or stale publication");
}

void stale(kj::WaitScope& wait) {
  Bucket bucket;
  PagedChangeStore store(bucket, 1);
  Catalog catalog;
  ChangeReader reader(store, {}, std::ref(catalog));
  auto gate = kj::newPromiseAndFulfiller<void>();
  bool published = false;
  unsigned reads = 0;
  auto load = reader.load("hot", [&](Cursor) -> kj::Promise<Staged> {
    if (++reads == 1) co_await gate.promise;
    co_return Staged{1, [&] { published = true; }};
  });
  check(!load.poll(wait), "load completed before its reply");
  bucket.put({a, 1}, edit(4));
  bucket.put({a, 2}, edit(2));
  auto poll = reader.poll(2, true, false);
  check(!poll.poll(wait), "applied before in-flight revision check");
  gate.fulfiller->fulfill();
  rejects([&] { load.wait(wait); }, "published a stale reread");
  rejects([&] { poll.wait(wait); }, "failed load acknowledged");
  check(!published && reader.applied().empty() && reader.pending(), "failed read lost work");
  reader.poll(2, false, false).wait(wait);
  check(reader.applied() == Cursor{{a, 2}}, "retry failed after cancelled load");
}

void claimDuringLoad(kj::WaitScope& wait) {
  Bucket bucket;
  PagedChangeStore store(bucket, 1);
  Catalog catalog;
  ChangeReader reader(store, {}, std::ref(catalog));
  auto gate = kj::newPromiseAndFulfiller<void>();
  unsigned reads = 0, published = 0;
  auto load = reader.load("hot", [&](Cursor) -> kj::Promise<Staged> {
    auto version = ++reads;
    if (version == 1) co_await gate.promise;
    co_return Staged{1, [&, version] { published = version; }};
  });
  check(!load.poll(wait), "load completed before claim");
  bucket.put({a, 1}, {{}, {}, {"host.example"}});
  auto poll = reader.poll(1, true, false);
  check(!poll.poll(wait), "claim at unchanged revision missed an in-flight load");
  gate.fulfiller->fulfill();
  load.wait(wait);
  poll.wait(wait);
  check(published == 2, "claim-only change used stale proof");
}

void deferred(kj::WaitScope& wait) {
  Bucket bucket;
  PagedChangeStore store(bucket, 1);
  Catalog catalog;
  ChangeReader reader(store, {}, std::ref(catalog));
  bucket.put({a, 1}, edit(1));
  bucket.put({b, 5}, edit(5));
  auto partial = advance(store, {}, 1).wait(wait);
  check(partial.observedHeads == Cursor{{a, 1}, {b, 5}}, "advance omitted deferred writer from listing");
  check(partial.through == Cursor{{a, 1}} && partial.entryKeys == std::vector{ChangeKey{a, 1}},
      "deferred offset exposed as progress");
  reader.poll(1, true, false).wait(wait);
  check(reader.applied() == Cursor{{a, 1}}, "unread writer reported");
  auto pages = bucket.pages;
  reader.poll(1, false, false).wait(wait);
  check(reader.applied() == Cursor{{a, 1}, {b, 5}} && bucket.pages == pages,
      "deferred writer forgotten before the next discovery");
  bucket.objects.clear();
  auto previous = catalog.rechecks;
  reader.poll(1, true, false).wait(wait);
  reader.poll(1, true, false).wait(wait);
  check(reader.applied().empty(), "vanished writer history accumulated");
  check(catalog.rechecks == previous + 1, "missing writer did not trigger exactly one recheck");
}

void independent(kj::WaitScope& wait) {
  for (unsigned limit : {1u, 2u}) {
    Bucket bucket;
    PagedChangeStore store(bucket, 1);
    bucket.put({a, 1}, edit(2, "left"));
    bucket.put({b, 1}, edit(3, "right"));
    auto mixed = advance(store, {}, 2).wait(wait);
    check(mixed.entryKeys == std::vector{ChangeKey{a, 1}, ChangeKey{b, 1}} &&
        mixed.entries == std::vector{edit(2, "left"), edit(3, "right")}, "wrong mixed attribution");
    bool failLeft = true;
    unsigned left = 0, right = 0;
    auto refresh = [&](Changes batch) -> kj::Promise<void> {
      check(!batch.recheckLoaded && batch.entries.size() == 1 && batch.entryKeys.size() == 1,
          "ordinary refresh coupled writers");
      auto& at = batch.entryKeys.front();
      check(batch.through == Cursor{{at.writer, at.sequence}}, "borrowed another writer's progress");
      if (at.writer == a) {
        ++left;
        check(batch.entries.front() == edit(2, "left"), "lost failed work");
        KJ_REQUIRE(!failLeft, "left unavailable");
      } else {
        ++right;
        check(at.writer == b && at.sequence == right && batch.entries.front() == edit(2 + right, "right"),
            "rotated writer has the wrong key or body");
      }
      co_return;
    };
    ChangeReader reader(store, {}, refresh);
    rejects([&] { reader.poll(limit, true, false).wait(wait); }, "hid failed writer");
    check(right == limit - 1, "healthy writer blocked in mixed batch");
    if (limit == 1) reader.poll(1, false, false).wait(wait);
    check(reader.applied() == Cursor{{b, 1}} && reader.pending()->through == Cursor{{a, 1}},
        "failed writer lost or healthy writer unacknowledged");
    bucket.put({b, 2}, edit(4, "right"));
    reader.poll(1, true, false).wait(wait);
    check(left == 1 && right == 2 && reader.applied() == Cursor{{b, 2}} &&
        reader.pending()->entryKeys == std::vector{ChangeKey{a, 1}}, "healthy writer retried its sibling");
    failLeft = false;
    bucket.objects.erase(key(ChangeKey{a, 1}));
    reader.poll(1, false, false).wait(wait);
    check(left == 2 && reader.applied() == Cursor{{a, 1}, {b, 2}} && !reader.pending(),
        "failed writer did not recover independently");
  }
}

void failedRecheck(kj::WaitScope& wait) {
  Bucket bucket;
  PagedChangeStore store(bucket, 1);
  bucket.put({a, 4}, edit(4, "left"));
  bucket.put({b, 1}, edit(1, "right"));
  bool unavailable = true;
  unsigned rechecks = 0;
  ChangeReader reader(store, {{a, 1}}, [&](Changes batch) -> kj::Promise<void> {
    if (batch.recheckLoaded) {
      ++rechecks;
      check(batch.through.at(a) == 4 && batch.through.at(b) == rechecks,
          "recovery moved a writer's boundary");
      KJ_REQUIRE(!unavailable, "failed recheck");
    } else {
      check(batch.through.size() == 1 && batch.through.contains(b), "gap acknowledged as normal work");
    }
    co_return;
  });
  rejects([&] { reader.poll(1, true, false).wait(wait); }, "hid failed recheck");
  check(reader.applied() == Cursor{{a, 1}, {b, 1}} && reader.pending()->recheckLoaded,
      "failed recheck lost progress or confirmed a gap");
  bucket.put({b, 2}, edit(2, "right"));
  reader.poll(1, false, false).wait(wait);
  check(reader.applied() == Cursor{{a, 1}, {b, 2}} && rechecks == 1, "recovery blocked healthy writer");
  unavailable = false;
  reader.poll(1, false, false).wait(wait);
  check(reader.applied() == Cursor{{a, 4}, {b, 2}} && !reader.pending() && rechecks == 2,
      "failed recovery was not retried");
}

void membership(kj::WaitScope& wait) {
  Bucket bucket;
  PagedChangeStore store(bucket, 1);
  const std::string c(16, 'c'), d(16, 'd');
  bucket.put({a, 1}, edit(1, "left"));
  bucket.put({b, 1}, edit(1));
  std::vector<Changes> calls;
  ChangeReader reader(store, {{b, 1}}, [&](Changes change) -> kj::Promise<void> {
    calls.push_back(change);
    KJ_REQUIRE(!change.through.contains(a), "left unavailable");
    co_return;
  });
  rejects([&] { reader.poll(1, true, false).wait(wait); }, "failed first entry confirmed");
  check(calls.size() == 1 && calls[0].observedHeads == Cursor{{a, 1}, {b, 1}},
      "ordinary discovery lost membership");
  bucket.objects.erase(key(ChangeKey{b, 1}));
  bucket.put({b, 4}, edit(4));
  bucket.put({c, 1}, edit(1, "right"));
  bucket.put({d, 1}, edit(1, "deferred"));
  reader.poll(1, true, false).wait(wait);
  check(calls.size() == 3 && !calls[1].observedHeads && calls[2].recheckLoaded &&
      calls[2].observedHeads == Cursor{{a, 1}, {b, 4}, {c, 1}, {d, 1}} &&
      calls[2].through == Cursor{{b, 4}, {c, 1}}, "writer set confused with progress");
  check(reader.applied() == calls[2].through && reader.pending()->through == Cursor{{a, 1}},
      "failed or deferred writer credited at recovery");
}

void rediscovery(kj::WaitScope& wait) {
  Bucket bucket;
  PagedChangeStore store(bucket, 1);
  auto absent = advance(store, {{a, 1}}, 1).wait(wait);
  check(absent.observedHeads && absent.observedHeads->empty() && absent.recheckLoaded,
      "empty discovery did not authorize retirement");
  std::vector<Changes> calls;
  ChangeReader reader(store, {{a, 1}}, [&](Changes batch) -> kj::Promise<void> {
    calls.push_back(batch);
    KJ_REQUIRE(calls.size() > 2, "recheck unavailable");
    co_return;
  });
  rejects([&] { reader.poll(1, true, false).wait(wait); }, "failed retirement confirmed");
  rejects([&] { reader.poll(1, false, false).wait(wait); }, "failed retry confirmed");
  for (auto& call : calls) {
    check(call.recheckLoaded && call.observedHeads == Cursor{} && call.through.empty(),
        "retry lost the complete empty discovery");
  }
  check(reader.applied() == Cursor{{a, 1}}, "retired before successful recheck");
  bucket.put({a, 2}, edit(2));
  reader.poll(1, true, false).wait(wait);
  check(calls.back().observedHeads == Cursor{{a, 2}} && calls.back().through == Cursor{{a, 1}} &&
      reader.applied() == Cursor{{a, 1}}, "stale retirement or unread head after rediscovery");
  reader.poll(1, false, false).wait(wait);
  check(calls.back().entryKeys == std::vector{ChangeKey{a, 2}} && !calls.back().observedHeads,
      "reappearing writer skipped its next entry");
  reader.poll(1, false, true).wait(wait);
  check(calls.back().recheckLoaded && !calls.back().observedHeads, "timer invented a discovery");
}

void recover(kj::WaitScope& wait) {
  Bucket bucket;
  PagedChangeStore store(bucket, 1);
  Catalog catalog;
  catalog.facts = catalog.loaded = {{"hot", 1}, {"other", 1}};
  ChangeReader reader(store, {{a, 1}}, std::ref(catalog));
  bucket.put({a, 2}, edit(2), 1);
  bucket.put({a, 3}, edit(3), 2);
  bucket.put({a, 4}, edit(2, "other"));
  bucket.put({a, 5}, edit(5, "cold"));
  store.prune(10).wait(wait);
  catalog.facts = {{"hot", 3}, {"other", 2}};
  catalog.duringRecheck = [&] {
    catalog.facts["hot"] = 4;
    bucket.put({a, 6}, edit(4));
  };
  reader.poll(1, true, false).wait(wait);
  check(catalog.rechecks == 1 && catalog.loaded == Cursor{{"hot", 3}, {"other", 2}} &&
      reader.applied() == Cursor{{a, 5}}, "pruned gap skipped recheck or wrong recovery boundary");
  reader.poll(1, false, false).wait(wait);
  check(catalog.loaded == catalog.facts && reader.applied().at(a) == 6, "lost concurrent change");

  bucket.put({a, 7}, edit(5));
  catalog.facts["hot"] = 5;
  bucket.beforeRead = [&] { bucket.objects.clear(); };
  reader.poll(1, true, false).wait(wait);
  check(catalog.rechecks == 2 && catalog.loaded == catalog.facts && reader.applied().at(a) == 7,
      "prune between listing and named read hid the gap");
  catalog.facts["other"] = 4;
  reader.poll(1, false, true).wait(wait);
  check(catalog.rechecks == 3 && catalog.loaded == catalog.facts && reader.applied().at(a) == 7,
      "loss of every hint bypassed periodic recheck or regressed progress");

  bucket.put({a, 8}, edit(6));
  catalog.facts["hot"] = 6;
  catalog.fail = true;
  rejects([&] { reader.poll(1, true, false).wait(wait); }, "ignored failed refresh");
  check(reader.pending() && reader.pending()->through.at(a) == 8 && reader.applied().at(a) == 7,
      "failed refresh reported as applied");
  bucket.objects.clear();
  catalog.fail = false;
  reader.poll(1, false, false).wait(wait);
  check(catalog.loaded == catalog.facts && reader.applied().at(a) == 8 && !reader.pending(),
      "did not retry pending work after loss");
  bucket.put({a, 9}, edit(7));
  bucket.unreadable = true;
  rejects([&] { reader.poll(1, true, false).wait(wait); }, "read error became absence");
  bucket.unreadable = false;
  bucket.objects[key(ChangeKey{a, 9})] = {"{}", 1};
  rejects([&] { reader.poll(1, true, false).wait(wait); }, "invalid entry became absence");
  check(reader.applied().at(a) == 8, "failed read advanced cursor");
}
}  // namespace

int main() {
  try {
    kj::EventLoop loop;
    kj::WaitScope wait(loop);
    codec();
    append(wait);
    pages(wait);
    orders(wait);
    loadRace(wait);
    recover(wait);
    independent(wait);
    failedRecheck(wait);
    membership(wait);
    rediscovery(wait);
    stale(wait);
    deferred(wait);
    claimDuringLoad(wait);
    std::cout << "change list passed, including 360 delivery orders\n";
  } catch (const std::exception& e) {
    std::cerr << e.what() << '\n';
    return 1;
  }
}
