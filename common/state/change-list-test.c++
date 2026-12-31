#include "change-list.h"
#include "bucket-marker.h"

#include <kj/debug.h>

#include <algorithm>
#include <format>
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
  std::string badRead;
  bool failList = false, failDelete = false, stallCreate = false, refuse = false;
  std::function<void()> beforeRead;
  kj::Promise<void>* delayedDelete = nullptr;
  kj::Promise<void>* delayedRead = nullptr;
  kj::Promise<void>* delayedCreate = nullptr;
  std::function<void(unsigned)> onPage;
  std::function<void(const std::string&)> beforeRange;
  bool cycle = false, expiredOnRepeat = false;
  bool manyWriters = false, repeatAtEnd = false, cycleInSeek = false, repeatAfterSkip = false;
  bool reuseAfterSkip = false, resumed = false, emptySeek = false;
  unsigned emptySeekPages = 0;

  uint64_t storeTime() const override { return now; }

  void put(ChangeKey at, Change change, uint64_t modified = 100) {
    objects[key(at)] = {encodeChange(change), modified};
  }

  kj::Promise<bool> createOnce(std::string name, std::string bytes) override {
    creates.emplace_back(name, bytes);
    if (stallCreate) co_await kj::Promise<void>(kj::NEVER_DONE);
    if (auto gate = std::exchange(delayedCreate, nullptr)) co_await *gate;
    else if (refuse) failStorage("connection refused before dispatch");
    bool created = !delay && objects.emplace(name, Object{bytes, now}).second;
    if (delay || loseReply) {
      auto error = storageFailure(kj::Exception::Type::FAILED, kj::str("no create reply"));
      markWriteOutcomeUnknown(error);
      kj::throwFatalException(kj::mv(error));
    }
    co_return created;
  }
  kj::Promise<std::optional<std::string>> read(std::string name) override {
    gets.push_back(name);
    if (auto gate = std::exchange(delayedRead, nullptr)) co_await *gate;
    if (beforeRead) std::exchange(beforeRead, {})();
    if (unreadable || name == badRead) failStorage("read failed");
    if (!objects.contains(name)) co_return std::nullopt;
    co_return objects.at(name).bytes;
  }
  kj::Promise<ObjectListingPage> listPage(std::string prefix, uint32_t limit,
      std::string token, std::string after) override {
    check((prefix == changesPrefix() || prefix == writerPrefix(a) || prefix == writerPrefix(GLOBAL_WRITER)) && limit &&
        (token.empty() || after.empty()), "wrong listing");
    if (failList) failStorage("listing failed");
    ++pages;
    if (repeatAfterSkip) check(pages <= 10, "continued past the repeated page after a seek");
    if (onPage) onPage(pages);
    if (beforeRange) beforeRange(after);
    ObjectListingPage page;
    page.dateUnixMs = now;
    if (manyWriters) {
      // The same opaque tokens may be issued by independent ranges.
      check(limit == 1 && pages <= 131074, "walk exceeded writer population");
      if (!after.empty()) {
        check(after == key(ChangeKey{std::format("{:016x}", pages - 1), 1}),
            "range did not continue from its last key");
      } else if (pages > 1) {
        check(token == std::to_string(1 + (pages - 2) % 4096), "lost a continuation");
      }
      if (pages <= 131073) {
        page.objects.push_back({key(ChangeKey{std::format("{:016x}", pages), 1}), now, {}, 0, now});
        page.nextToken = std::to_string(1 + (pages - 1) % 4096);
      } else {
        page.objects.push_back({key(ChangeKey{b, 1}), 1, {}, 0, now});
        if (repeatAtEnd) page.nextToken = "1";
      }
      co_return page;
    }
    if (emptySeek && prefix == writerPrefix(a) && (after == key(ChangeKey{a, 8}) || !token.empty())) {
      check(token == (emptySeekPages ? std::to_string(emptySeekPages) : ""), "lost empty seek page");
      if (emptySeekPages < 100000) {
        page.nextToken = std::to_string(++emptySeekPages);
        co_return page;
      }
      token.clear();
      after = key(ChangeKey{a, 8});
      emptySeek = false;
    }
    if ((reuseAfterSkip || repeatAfterSkip) && prefix == changesPrefix()) {
      if (after == key(ChangeKey{a, MAX_COUNTER})) {
        resumed = true;
        if (!repeatAfterSkip) page.objects.push_back({key(ChangeKey{b, 1}), 1, {}, 0, now});
        page.nextToken = key(ChangeKey{a, 1});
        co_return page;
      }
      if (resumed) {
        check(token == key(ChangeKey{a, 1}), "did not use the new listing's token");
        resumed = false;
        if (repeatAfterSkip) {
          page.objects.push_back({key(ChangeKey{b, 1}), 1, {}, 0, now});
          page.nextToken = token;
          co_return page;
        }
        token = key(ChangeKey{b, 1});
      }
    }
    if (cycleInSeek && prefix == writerPrefix(a)) {
      check(pages <= 11, "tail probe continued past a cycle");
      page.nextToken = token == "A" ? "B" : "A";
      co_return page;
    }
    if (cycle) {
      check(pages <= 3, "read past a repeated continuation");
      check(token == (pages == 1 ? "" : pages == 2 ? "A" : "B"), "lost continuation");
      page.nextToken = pages == 2 ? "B" : "A";
      if (pages == 3 && expiredOnRepeat)
        page.objects.push_back({key(ChangeKey{a, 2}), 1, {}, 0, now});
      co_return page;
    }
    if (token.empty() && after.empty() && emptyFirst) {
      page.nextToken = "empty";
      co_return page;
    }
    auto it = objects.upper_bound(token.empty() ? after : token == "empty" ? "" : token);
    if (prefix != changesPrefix() && it != objects.end() && !it->first.starts_with(prefix))
      co_return page;
    while (it != objects.end() && page.objects.size() < limit) {
      page.objects.push_back({it->first, it->second.modified, {}, 0, now});
      ++it;
    }
    // The flat listing can deliberately include a foreign test name.
    if (it != objects.end() && (prefix == changesPrefix() || it->first.starts_with(prefix)))
      page.nextToken = page.objects.back().key;
    co_return page;
  }
  kj::Promise<void> remove(std::string name) override {
    if (auto gate = std::exchange(delayedDelete, nullptr)) co_await *gate;
    if (failDelete) failStorage("delete failed");
    removes.push_back(name);
    objects.erase(name);
  }
};

void staleTailSearch(kj::WaitScope& wait) {
  Bucket bucket;
  GlobalChangeLog log(bucket);
  const auto at = [](uint64_t n) { return ChangeKey{GLOBAL_WRITER, n}; };
  const Change old{{{"other", 1}}, {}, {}};
  const Change update{{{"target", 2}}, {}, {}};
  for (unsigned i = 1; i <= 8001; ++i) bucket.put(at(i), old);
  // The bounded search already observed 8001. During its final page
  // another writer publishes twice and the retained prefix moves.
  bool paused = false;
  bucket.beforeRange = [&](const std::string& after) {
    if (paused || after != key(at(MAX_COUNTER))) return;
    paused = true;
    bucket.now += CHANGE_RETENTION_MS + 1;
    bucket.objects.clear();
    bucket.put(at(8003), old, bucket.now);
  };
  auto receipt = newChangeWriter();
  log.publish(receipt, update).wait(wait);
  unsigned seen = 0;
  ChangeReader reader(log, {{GLOBAL_WRITER, 8003}}, [&](Changes part) {
    if (part.entries == std::vector<Change>{update}) ++seen;
    return kj::Promise<void>(kj::READY_NOW);
  });
  reader.consume(log, 8).wait(wait);
  check(paused && receipt == at(8004) && seen == 1 && reader.reach().complete,
      "confirmed an invisible notice behind a reader after a long tail search");
}

void globalSequence(kj::WaitScope& wait) {
  Bucket bucket;
  GlobalChangeLog one(bucket), two(bucket);
  const auto at = [](uint64_t n) { return ChangeKey{GLOBAL_WRITER, n}; };
  const Change same{{{"tenant", 1}}, {}, {}};
  // The second writer publishes identical bytes at the exact position
  // the first is trying. Both need distinct, consecutive receipts.
  auto gate = kj::newPromiseAndFulfiller<void>();
  bucket.delayedCreate = &gate.promise;
  auto first = newChangeWriter(), second = newChangeWriter();
  auto blocked = one.publish(first, same);
  check(!blocked.poll(wait), "did not race two writers");
  two.publish(second, same).wait(wait);
  gate.fulfiller->fulfill();
  blocked.wait(wait);
  check(first == at(2) && second == at(1) && bucket.objects.size() == 2,
      "a collision shared the other writer's receipt");

  // An old writer can sleep through the entire retained prefix. Even a
  // successful late create at 2 cannot certify the new publication.
  bucket.now += CHANGE_RETENTION_MS;
  bucket.objects.clear();
  bucket.put(at(40), same, bucket.now);
  auto resumed = newChangeWriter();
  two.publish(resumed, same).wait(wait);
  check(resumed == at(41) && bucket.objects.contains(key(resumed)), "acknowledged an expired position");

  // The prefix is large enough to require the bounded tail search.
  for (uint64_t i = 42; i <= 11000; ++i) bucket.put(at(i), same);
  bucket.pages = 0;
  check(one.heads().wait(wait) == Cursor{{GLOBAL_WRITER, 11000}} && bucket.pages <= 44,
      "large retained prefix lost its tail");
  unsigned delivered = 0;
  ChangeReader reader(one, {{GLOBAL_WRITER, 10997}}, [&](Changes part) {
    delivered += part.entries.size();
    return kj::Promise<void>(kj::READY_NOW);
  });
  const auto pages = bucket.pages;
  bucket.badRead = key(at(11000));
  rejects([&] { reader.consume(one, 128).wait(wait); }, "treated a failed GET as end of log");
  check(delivered == 2 && reader.applied().at(GLOBAL_WRITER) == 10999 && !reader.reach().complete,
      "a failed GET lost the verified prefix or advanced beyond it");
  bucket.badRead.clear();
  reader.consume(one, 128).wait(wait);
  check(reader.reach().complete && delivered == 3 && reader.applied().at(GLOBAL_WRITER) == 11000 &&
      bucket.pages == pages && bucket.gets.back() == key(at(11001)), "failed position not retried by name");
  bucket.put(at(MAX_COUNTER), same);
  GlobalChangeLog full(bucket);
  auto last = newChangeWriter();
  rejects([&] { full.publish(last, same).wait(wait); }, "wrapped the global sequence");
}

// Neighboring catalog. Facts are independent of the change list, and
// the same reader is used for a direct fetch and a requested refresh.
struct Catalog {
  Cursor facts, loaded;
  std::map<std::string, bool> hosts;
  std::set<std::string> stopped, deleted;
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
      stopped.insert(deleted.begin(), deleted.end());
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
  ChangeKey next{a, MAX_COUNTER};
  auto last = takeChangePosition(next);
  check(last.writer == a && last.sequence == MAX_COUNTER && next.writer != a &&
      next.sequence == 1, "change writer did not rotate");
  auto first = takeChangePosition(next);
  check(first.writer == next.writer && first.sequence == 1 && next.sequence == 2,
      "rotated writer skipped its first position");

  Change original{{{"z", 1}, {"a", MAX_COUNTER}}, {ns}, {"a.example", "b.example"}};
  auto bytes = encodeChange(original);
  check(decodeChange(bytes) == original, "change codec lost data");
  check(bytes.starts_with(R"({"format":2,"revisions":{"a":"9999999999","z":"1"})"),
      "noncanonical change");
  check(decodeChange(bytes.substr(0, bytes.size() - 1) + R"(,"future":false,"future":true})") == original,
      "unknown field rejected");
  for (auto bad : {"", "{}", "[]", "null", "{\"format\":2}"})
    check(!decodeChange(bad), "accepted incomplete change");
  auto replace = [&](std::string from, std::string to) {
    auto invalid = bytes;
    invalid.replace(invalid.find(from), from.size(), to);
    check(!decodeChange(invalid), "accepted invalid change field");
  };
  replace("\"format\":2", "\"format\":1");
  replace("\"format\":2", "\"format\":2,\"format\":2");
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

void cancelledDelivery(kj::EventLoop& loop, kj::WaitScope& wait) {
  for (bool readBack : {false, true}) {
    bool cancelledAfterConfirmation = false;
    for (unsigned turns = 0; turns <= 16; ++turns) for (bool explicitRetry : {false, true}) {
      Bucket bucket;
      PagedChangeStore store(bucket, 1);
      ChangeWriter writer(store);
      auto gate = kj::newPromiseAndFulfiller<void>();
      bucket.delayedCreate = &gate.promise;
      bucket.loseReply = readBack;
      {
        auto a1 = writer.append(edit(1, "left"));
        check(!a1.poll(wait), "create did not suspend");
        gate.fulfiller->fulfill();
        loop.run(turns);
      }
      bucket.loseReply = false;
      store.prune(0).wait(wait);
      if (explicitRetry && !bucket.removes.empty()) {
        auto reads = bucket.gets.size();
        try {
          auto received = writer.retryPending().wait(wait);
          if (received.sequence == 1 && bucket.creates.size() == 1 && bucket.gets.size() == reads)
            cancelledAfterConfirmation = true;
        } catch (const kj::Exception& error) {
          // Past delivery there is no pending call to retry.
          if (isStorageFailure(error)) throw;
        }
      }
      auto next = writer.append(edit(2, "right")).wait(wait);
      check(next.sequence == 2 && store.read(next).wait(wait) == edit(2, "right"),
          "cancellation stranded the next deployment");
    }
    check(cancelledAfterConfirmation, "did not cover a pruned confirmed dispatch");
  }
}

void overlappingRetries(kj::WaitScope& wait) {
  Bucket bucket;
  PagedChangeStore store(bucket, 1);
  auto retry = [&] { return appendChange(store, {a, 1}, edit(1)); };
  bucket.delay = true;
  rejects([&] { retry().wait(wait); }, "delayed write confirmed");
  bucket.delay = false;
  auto gate = kj::newPromiseAndFulfiller<void>();
  bucket.delayedCreate = &gate.promise;
  auto first = retry();
  check(!first.poll(wait), "missing suspended retry");
  bucket.refuse = true;
  auto other = retry();
  check(!other.poll(wait) && bucket.creates.size() == 2, "overlapping retry sent a second PUT");
  rejects([&] { appendChange(store, {a, 1}, edit(2)).wait(wait); }, "shared a different retry body");
  gate.fulfiller->fulfill();
  first.wait(wait);
  store.prune(0).wait(wait);
  check(bucket.objects.empty(), "confirmed hint still present");
  other.wait(wait);
  check(bucket.creates.size() == 2 && bucket.gets.size() == 1, "retry lost the confirmed result after pruning");

  bucket.refuse = false;
  auto delayed = kj::newPromiseAndFulfiller<void>();
  bucket.delayedCreate = &delayed.promise;
  auto second = [&] { return appendChange(store, {a, 2}, edit(2)); };
  auto survivor = [&] {
    auto cancelled = second();
    check(!cancelled.poll(wait), "missing cancellable retry");
    auto joined = second();
    check(!joined.poll(wait), "retry did not join suspended create");
    return joined;
  }();
  delayed.fulfiller->fulfill();
  survivor.wait(wait);
  check(bucket.creates.size() == 3 && store.read({a, 2}).wait(wait) == edit(2),
      "cancelling first waiter lost a sibling or duplicated a create");

  // Simulate the allocator reaching the end while a reply is missing.
  // The dispatch log still has a contiguous prefix for each writer.
  const ChangeKey pending{a, 3};
  bucket.delay = true;
  rejects([&] { appendChange(store, pending, edit(3)).wait(wait); }, "confirmed delayed position");
  auto sent = bucket.creates.back();
  bucket.delay = false;
  ChangeKey cursor{a, MAX_COUNTER};
  takeChangePosition(cursor);
  auto fresh = takeChangePosition(cursor);
  appendChange(store, fresh, edit(4)).wait(wait);
  appendChange(store, pending, edit(3)).wait(wait);
  check(bucket.creates.back() == sent && store.read(fresh).wait(wait) == edit(4) &&
      store.read(pending).wait(wait) == edit(3), "retry crossed writer rotation");
}

void dispatchOutcomes(kj::WaitScope& wait) {
  Bucket bucket;
  PagedChangeStore store(bucket, 1);
  ChangeWriter writer(store);
  auto expectFailure = [&](bool uncertain) {
    auto reads = bucket.gets.size();
    try {
      if (bucket.creates.empty()) writer.append(edit(1)).wait(wait);
      else writer.retryPending().wait(wait);
    } catch (const kj::Exception& error) {
      check(isStorageFailure(error) && isWriteOutcomeUnknown(error) == uncertain,
          "confused refusal with an uncertain append");
      check(bucket.gets.size() == reads + 1 && bucket.objects.empty(), "did not check missing append");
      return;
    }
    check(false, "unconfirmed publication reported success");
  };
  bucket.refuse = true;
  expectFailure(false);
  bucket.unreadable = true;
  expectFailure(false);
  bucket.unreadable = bucket.refuse = false;
  bucket.delay = true;
  expectFailure(true);
  bucket.delay = false;
  bucket.refuse = true;
  expectFailure(true);
  bucket.refuse = false;
  check(writer.retryPending().wait(wait).sequence == 1, "changed position on refused dispatch");
}

void append(kj::WaitScope& wait) {
  Bucket bucket;
  PagedChangeStore store(bucket, 1);
  ChangeWriter writer(store);
  Change one{{{"hot", 1}}, {ns}, {"a.example"}};
  bucket.delay = true;
  bool unknown = false;
  try {
    writer.append(one).wait(wait);
  } catch (const kj::Exception& error) {
    unknown = isStorageFailure(error) && isWriteOutcomeUnknown(error);
  }
  check(unknown, "lost the storage and uncertain outcome details");
  auto sent = bucket.creates.front();
  rejects([&] { writer.append(edit(2)).wait(wait); }, "reassigned uncertain position");
  check(bucket.creates.size() == 2 && bucket.creates.back() == sent, "sent another body before resolution");
  bucket.delay = false;
  bucket.objects.emplace(sent.first, Bucket::Object{sent.second, 100});
  auto first = writer.retryPending().wait(wait);
  check(bucket.creates.back() == sent && first.sequence == 1 && key(first) == sent.first,
      "retry changed bytes or position");
  bucket.loseReply = true;
  auto second = writer.append(edit(2)).wait(wait);
  check(second.writer == first.writer && second.sequence == 2, "lost reply advanced incorrectly");
  bucket.loseReply = false;
  for (auto different : {edit(1), Change{one.revisions, {}, one.claimedHostnames},
           Change{one.revisions, one.deletedNamespaces, {}}, Change{{{"hot", 2}}, {ns}, {"a.example"}}})
    rejects([&] { appendChange(store, first, different).wait(wait); }, "accepted different content");
  bucket.objects.at(sent.first).bytes += ' ';
  rejects([&] { appendChange(store, first, one).wait(wait); }, "accepted unequal bytes");
  bucket.objects.at(sent.first).bytes = sent.second;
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

void delayedEdit(kj::WaitScope& wait) {
  Bucket bucket;
  PagedChangeStore store(bucket, 2);
  ChangeWriter writer(store);
  Catalog catalog;
  catalog.facts = catalog.loaded = {{"left", 1}, {"right", 1}};
  ChangeReader reader(store, {}, std::ref(catalog));
  auto gate = kj::newPromiseAndFulfiller<void>();
  auto finishLeft = [&]() -> kj::Promise<ChangeKey> {
    co_await gate.promise;
    catalog.facts["left"] = 2;
    co_return co_await writer.append(edit(2, "left"));
  };
  auto left = finishLeft();
  check(!left.poll(wait), "left edit finished early");
  for (uint64_t n : {2, 3}) {
    catalog.facts["right"] = n;
    auto at = writer.append(edit(n, "right")).wait(wait);
    check(at.sequence == n - 1, "unconfirmed left edit reserved a position");
    if (n == 2) store.prune(0).wait(wait);
  }
  reader.poll(1, true, false).wait(wait);
  check(catalog.loaded == catalog.facts && catalog.rechecks == 1 && reader.applied().size() == 1 &&
      reader.applied().begin()->second == 2,
      "gap recovery covered an unconfirmed edit");
  gate.fulfiller->fulfill();
  auto last = left.wait(wait);
  reader.poll(1, false, false).wait(wait);
  check(last.sequence == 3 && reader.applied() == Cursor{{last.writer, 3}} && catalog.loaded == catalog.facts,
      "late commit had no independent announcement");
}

void publicationOrder(kj::WaitScope& wait) {
  Bucket bucket;
  PagedChangeStore store(bucket, 1);
  Catalog catalog;
  catalog.facts = catalog.loaded = {{"left", 1}, {"right", 1}};
  ChangeReader reader(store, {}, std::ref(catalog));
  catalog.facts["right"] = 2;
  rejects([&] { appendChange(store, {a, 2}, edit(2, "right")).wait(wait); },
      "sent a successor before the first publication");
  reader.poll(2, true, false).wait(wait);
  check(reader.applied().empty() && bucket.creates.empty(), "acknowledged an uncommitted predecessor");
  catalog.facts["left"] = 2;
  bucket.delay = true;
  rejects([&] { appendChange(store, {a, 1}, edit(2, "left")).wait(wait); }, "delayed append confirmed");
  bucket.delay = false;
  rejects([&] { appendChange(store, {a, 1}, edit(2, "right")).wait(wait); }, "unresolved body reassigned");
  appendChange(store, {a, 2}, edit(2, "right")).wait(wait);
  reader.poll(2, true, false).wait(wait);
  check(reader.applied().at(a) == 2 && catalog.loaded == catalog.facts,
      "late predecessor reported before its tenant changed");
  appendChange(store, {a, 1}, edit(2, "left")).wait(wait);

  ChangeWriter writer(store);
  catalog.facts["left"] = 3;
  bucket.stallCreate = true;
  {
    auto first = writer.append(edit(3, "left"));
    check(!first.poll(wait), "missing append delay");
    rejects([&] { writer.append(edit(4, "right")).wait(wait); }, "overlapping append admitted");
  }
  bucket.stallCreate = false;
  auto retried = writer.retryPending().wait(wait);
  check(retried.sequence == 1 && store.read(retried).wait(wait) == edit(3, "left"),
      "cancellation reassigned pending content");
  bucket.loseReply = bucket.unreadable = true;
  rejects([&] { writer.announceClaim("site.example", true).wait(wait); }, "lost read-back accepted");
  bucket.loseReply = bucket.unreadable = false;
  reader.poll(4, true, false).wait(wait);
  catalog.hosts["site.example"] = false;
  auto claim = writer.announceClaim("site.example", true).wait(wait);
  reader.poll(4, false, false).wait(wait);
  check(claim.sequence == 3 && !catalog.hosts.contains("site.example"),
      "second claim reused a consumed announcement");
}

void blockedSibling(kj::WaitScope& wait) {
  Bucket bucket;
  PagedChangeStore store(bucket, 2);
  auto first = kj::newPromiseAndFulfiller<void>();
  auto slow = kj::newPromiseAndFulfiller<void>();
  bool refreshing = false;
  ChangeReader reader(store, {}, [&](Changes batch) -> kj::Promise<void> {
    if (batch.through.contains(a)) {
      refreshing = true;
      co_await slow.promise;
    }
  });
  unsigned stages = 0, published = 0;
  auto stage = [&](Cursor) -> kj::Promise<Staged> {
    auto revision = ++stages;
    if (revision == 1) co_await first.promise;
    co_return Staged{revision, [&, revision] { published = revision; }};
  };
  auto load = reader.load("right", stage);
  check(!load.poll(wait), "missing delayed read");
  rejects([&] { reader.load("right", stage).wait(wait); }, "duplicate load admitted");
  bucket.put({a, 1}, edit(2, "left"));
  bucket.put({b, 1}, edit(2, "right"));
  auto poll = reader.poll(2, true, false);
  check(!poll.poll(wait) && refreshing, "first writer was not held");
  first.fulfiller->fulfill();
  load.wait(wait);
  check(stages == 2 && published == 2 && reader.applied().empty(), "slow writer exposed stale sibling load");
  slow.fulfiller->fulfill();
  poll.wait(wait);
}

void failures(kj::WaitScope& wait) {
  Bucket bucket;
  PagedChangeStore store(bucket, 1);
  Catalog catalog;
  catalog.facts = catalog.loaded = {{"left", 1}, {"right", 1}};
  ChangeReader reader(store, {{a, 1}, {b, 1}}, std::ref(catalog));
  bucket.badRead = key(ChangeKey{b, 2});
  for (uint64_t n : {2, 3}) {
    catalog.facts["left"] = catalog.facts["right"] = n;
    bucket.put({a, n}, edit(n, "left"));
    rejects([&] { reader.poll(2, false, true).wait(wait); }, "hid unreadable hint");
    check(reader.applied() == Cursor{{a, n}, {b, 1}} && catalog.loaded == catalog.facts &&
        catalog.rechecks == n - 1, "bad GET blocked a healthy writer or timer");
  }
  bucket.badRead.clear();
  bucket.failList = true;
  rejects([&] { reader.poll(2, true, true).wait(wait); }, "listing failure became an empty set");
  check(catalog.rechecks == 3 && reader.applied() == Cursor{{a, 3}, {b, 1}},
      "failed LIST advanced progress or suppressed the timer");
  rejects([&] { store.prune(0).wait(wait); }, "prune ignored failed LIST");
  bucket.failList = false;
  bucket.failDelete = true;
  rejects([&] { store.prune(0).wait(wait); }, "ignored failed DELETE");
  bucket.failDelete = false;
  bucket.now = 0;
  store.prune(0).wait(wait);
  check(bucket.removes.empty(), "pruned without a page clock");

  bucket.now = 200;
  auto gate = kj::newPromiseAndFulfiller<void>();
  bucket.delayedDelete = &gate.promise;
  auto pruning = store.prune(50);
  check(!pruning.poll(wait), "first pruner did not pause");
  PagedChangeStore other(bucket, 1);
  other.prune(50).wait(wait);
  check(store.createOnce({a, 2}, edit(2, "left")).wait(wait), "second pruner left expired copy");
  gate.fulfiller->fulfill();
  pruning.wait(wait);
  check(!bucket.objects.contains(key(ChangeKey{a, 2})), "late retry renewed an outstanding delete");
  bucket.put({a, 2}, edit(2, "left"), 200);
  bucket.put({a, 3}, edit(3, "left"), 1);
  bucket.removes.clear();
  store.prune(50).wait(wait);
  check(bucket.removes.empty(), "fresh scan deleted young retry or passed its prefix");
}

void tailAndFairness(kj::WaitScope& wait) {
  Bucket bucket;
  PagedChangeStore store(bucket, 2);
  Catalog catalog;
  catalog.facts = catalog.loaded = {{"left", 1}, {"right", 1}};
  ChangeReader reader(store, {}, std::ref(catalog));
  bucket.put({a, 1}, edit(1, "left"));
  bucket.put({a, 2}, edit(2, "right"));
  catalog.facts["right"] = 2;
  reader.poll(1, true, false).wait(wait);
  bucket.objects.clear();
  bucket.put({a, 1}, edit(1, "left"));
  reader.poll(1, true, false).wait(wait);
  check(catalog.rechecks == 1 && catalog.loaded == catalog.facts && reader.applied().at(a) == 2,
      "missed a previously visible tail");
  bucket.put({b, 1}, edit(2, "right"));
  Cursor through;
  for (uint64_t n = 1; n <= 4; ++n) {
    bucket.put({a, n}, edit(n, "left"));
    through = advance(store, through, 1).wait(wait).through;
  }
  check(through.contains(b) && through.at(b) == 1, "advance starved a writer");
}

void churn(kj::WaitScope& wait) {
  Bucket bucket;
  PagedChangeStore store(bucket, 2);
  unsigned rechecks = 0;
  ChangeReader reader(store, {}, [&](Changes batch) -> kj::Promise<void> {
    if (batch.recheckLoaded) {
      ++rechecks;
      KJ_REQUIRE(false, "resident unavailable");
    }
    co_return;
  });
  for (unsigned n = 1; n <= 80; ++n) {
    bucket.objects.clear();
    auto id = std::format("{:016x}", n);
    bucket.put({id, 1}, edit(n));
    if (n == 1) reader.poll(1, true, false).wait(wait);
    else rejects([&] { reader.poll(1, true, false).wait(wait); }, "failed recovery concealed");
    check(reader.applied().size() <= 2 && reader.applied().contains(id) &&
        (!reader.pending() || reader.pending()->through.size() <= 1),
        "failed recovery accumulated expired writers");
  }
  check(rechecks == 79 && reader.pending()->recheckLoaded, "lost full recheck obligation");

  ChangeReader stuck(store, {}, [](Changes) -> kj::Promise<void> {
    KJ_FAIL_REQUIRE("both refresh and recovery unavailable");
  });
  for (unsigned n = 1; n <= 80; ++n) {
    bucket.objects.clear();
    bucket.put({std::format("{:016x}", n), 1}, edit(n));
    rejects([&] { stuck.poll(1, true, false).wait(wait); }, "lost failed refresh");
    auto pending = stuck.pending();
    check(pending && !pending->entries.empty() && pending->entries.size() <= 2,
        "failed refresh retained expired bodies");
  }
}

// One writer's second hint is valid and the other's is `bytes`, which
// this reader recovers as a gap; `swap` gives the gap to the first writer.
void olderPolicy(kj::WaitScope& wait, const std::string& bytes, bool swap = false) {
  auto& valid = swap ? b : a;
  auto& later = swap ? a : b;
  Bucket bucket;
  PagedChangeStore store(bucket, 1);
  Catalog catalog;
  catalog.facts = {{"left", 2}, {"right", 2}};
  catalog.loaded = {{"left", 1}, {"right", 1}};
  // Ordinary deliveries, each as its source key and change.
  std::vector<std::pair<ChangeKey, Change>> delivered;
  ChangeReader reader(store, {{a, 1}, {b, 1}}, [&](Changes batch) -> kj::Promise<void> {
    if (batch.recheckLoaded) {
      check(batch.entries.empty() && batch.through == Cursor{{a, 2}, {b, 2}},
          "consumed an unsupported body or lost its recovery boundary");
    } else {
      check(batch.entryKeys.size() == batch.entries.size(), "entry without its source");
      for (size_t i = 0; i < batch.entries.size(); ++i) delivered.emplace_back(batch.entryKeys[i], batch.entries[i]);
    }
    co_await catalog(std::move(batch));
  });
  bucket.put({valid, 2}, edit(2, "left"));
  bucket.objects[key(ChangeKey{later, 2})] = {bytes, bucket.now};
  reader.poll(2, false, true).wait(wait);
  check(reader.applied() == Cursor{{a, 2}, {b, 2}} && catalog.loaded == catalog.facts &&
      catalog.rechecks == 1 && !reader.pending(), "old size policy blocked a healthy writer or timer");
  check(delivered == std::vector{std::pair{ChangeKey{valid, 2}, edit(2, "left")}},
      "the valid second hint was not delivered, or the unsupported one was");
  catalog.facts["right"] = 3;
  bucket.put({later, 3}, edit(3, "right"));
  reader.poll(2, false, false).wait(wait);
  check(reader.applied().at(later) == 3 && catalog.loaded == catalog.facts, "could not resume oversized hint");
  check(delivered == std::vector{std::pair{ChangeKey{valid, 2}, edit(2, "left")},
      std::pair{ChangeKey{later, 3}, edit(3, "right")}}, "the hint after the gap was not delivered");
}

void bounds(kj::WaitScope& wait) {
  Bucket bucket;
  rejects([&] { PagedChangeStore invalid(bucket, 0); }, "accepted zero page size");
  rejects([&] { PagedChangeStore invalid(bucket, 1, 0); }, "accepted zero page budget");
  rejects([&] { PagedChangeStore invalid(bucket, 1001); }, "accepted oversized page");
  PagedChangeStore store(bucket, 2, 2);
  rejects([&] { advance(store, {}, 0).wait(wait); }, "accepted zero read budget");
  Change large;
  for (unsigned n = 0; n < MAX_CHANGE_ITEMS; ++n) large.revisions[std::to_string(n)] = 1;
  auto encoded = encodeChange(large);
  check(decodeChange(encoded) == large, "rejected legal hint at item limit");
  auto at = encoded.find("\"revisions\":{") + std::string_view("\"revisions\":{").size();
  encoded.insert(at, R"("extra":"1",)");
  check(!decodeChange(encoded), "accepted excess entries");
  for (bool swap : {false, true}) olderPolicy(wait, encoded, swap);
  large.claimedHostnames = {"site.example"};
  rejects([&] { encodeChange(large); }, "counted collections separately");
  large.claimedHostnames.clear();
  large.revisions["extra"] = 1;
  rejects([&] { appendChange(store, {a, 1}, large).wait(wait); }, "oversized deployment sent");
  check(bucket.creates.empty(), "oversized deployment reached the bucket");
  auto padded = encodeChange(edit(1)) + std::string(MAX_CHANGE_BYTES, ' ');
  check(!decodeChange(padded), "accepted oversize JSON");
  // A version past 2^64 - 1 is still a later version, not a damaged hint.
  // A later version may also nest deeper than this reader decodes, with
  // its version before or after that field.
  auto nested = std::string(80, '[') + R"({"a\"[":["]"]})" + std::string(80, ']');
  for (bool swap : {false, true}) {
    olderPolicy(wait, padded, swap);
    olderPolicy(wait, R"({"format":18446744073709551616})", swap);
    olderPolicy(wait, R"({"format":1,"extension":)" + nested + "}", swap);
    olderPolicy(wait, R"({"extension":)" + nested + R"(,"f\u006frmat" : 3e0 })", swap);
  }

  Cursor heads;
  for (unsigned i = 1; i <= 40; ++i) {
    auto writer = std::format("{:016x}", i);
    bucket.put({writer, 1}, edit(1));
    heads[writer] = 1;
  }
  ChangeReader idle(store, heads, [](Changes) -> kj::Promise<void> {
    KJ_FAIL_REQUIRE("incomplete discovery or spurious refresh");
  });
  for (unsigned i = 0; i < 10; ++i) {
    idle.poll(1, true, false).wait(wait);
    check(bucket.pages == (i + 1) * 2 && bucket.gets.size() <= (i + 1) * 8, "poll exceeded I/O budget");
  }
  check(std::set<std::string>(bucket.gets.begin(), bucket.gets.end()).size() == 40,
      "idle probes did not rotate");
  PagedChangeStore activeStore(bucket, 40);
  unsigned memberships = 0, calls = 0;
  ChangeReader active(activeStore, {}, [&](Changes batch) -> kj::Promise<void> {
    ++calls;
    if (batch.observedHeads) {
      ++memberships;
      check(*batch.observedHeads == heads, "delivered a partial membership");
    }
    co_return;
  });
  active.poll(40, true, false).wait(wait);
  check(calls == 40 && memberships == 1 && active.applied() == heads, "quadratic writer-set delivery");

  bool fail = true;
  std::set<std::string> retried;
  ChangeReader behind(activeStore, {}, [&](Changes batch) -> kj::Promise<void> {
    KJ_REQUIRE(!fail, "refresh unavailable");
    retried.insert(batch.entryKeys.front().writer);
    co_return;
  });
  rejects([&] { behind.poll(40, true, false).wait(wait); }, "lost failures");
  fail = false;
  for (unsigned i = 1; i <= 40; ++i) {
    behind.poll(1, false, false).wait(wait);
    check(retried.size() == i, "unbounded retry work");
  }
  check(behind.applied() == heads, "retry rotation lost a writer");
}

void movingTail(kj::WaitScope& wait) {
  for (bool prune : {false, true}) {
    Bucket bucket;
    bucket.put({a, 1}, edit(1));
    bucket.put({b, 1}, edit(1));
    // At each next LIST only the newest A and B1 exist. On startup a
    // competing pruner removes A. In the other order prune itself does.
    bucket.onPage = [&](unsigned page) {
      check(page <= 74, "followed an endlessly moving tail");
      if (page == 1) return;
      auto erased = bucket.objects.erase(key(ChangeKey{a, page - 1}));
      check(erased == (prune ? 0u : 1u), "pruner did not remove the previous A");
      bucket.put({a, page}, edit(page));
      check(bucket.objects.size() == 2, "unexpected live history");
    };
    PagedChangeStore store(bucket, 1);
    if (prune) {
      store.prune(0).wait(wait);
      check(!bucket.objects.contains(key(ChangeKey{b, 1})) && bucket.objects.size() == 1,
          "busy writer hid B from pruning");
    } else {
      auto heads = startAtHeads(store).wait(wait);
      check(heads.at(b) == 1 && heads.at(a) >= 1 && heads.at(a) <= bucket.pages,
          "busy writer hid B from startup");
    }
  }
}

void sparseScan(kj::WaitScope& wait) {
  Bucket bucket;
  for (uint64_t n = 1; n <= 8; ++n) bucket.put({a, n}, edit(n));
  bucket.put({a, MAX_COUNTER}, edit(9));
  bucket.put({b, 1}, edit(1), 1);
  PagedChangeStore store(bucket, 1, 1);
  bucket.cycleInSeek = true;
  bool failed = false;
  try {
    for (unsigned n = 0; n < 11; ++n)
      check(!store.discoverStep().wait(wait), "premature writer set");
  } catch (const kj::Exception& error) {
    failed = isStorageFailure(error);
  }
  check(failed && bucket.pages == 11, "tail probe accepted a repeated empty page");
  bucket.cycleInSeek = false;
  auto window = store.discover().wait(wait);
  check(window.first == Cursor{{a, 1}, {b, 1}} && window.heads == Cursor{{a, MAX_COUNTER}, {b, 1}},
      "sparse writer tail search skipped an entry");
  bucket.pages = 0;
  bucket.repeatAfterSkip = true;
  rejects([&] { store.prune(1).wait(wait); }, "accepted a repeat in the new listing");
  check(bucket.pages == 10 && bucket.removes.empty() && bucket.objects.contains(key(ChangeKey{b, 1})),
      "deleted an expired key from a repeated page");
  bucket.repeatAfterSkip = false;
  store.prune(0).wait(wait);
  check(bucket.objects.size() == 1 && bucket.objects.contains(key(ChangeKey{a, MAX_COUNTER})),
      "bounded prune did not advance to a sibling");
  store.prune(0).wait(wait);
  check(bucket.objects.empty(), "next prune did not resume expired prefix");

  ListingProgress bounded{ListingProgress::Scope::INCREMENTAL};
  for (unsigned i = 0; i < 131072; ++i) bounded.advance(std::to_string(i));
  rejects([&] { bounded.advance("overflow"); }, "incremental guard has no memory bound");
}

void independentRanges(kj::WaitScope& wait) {
  Bucket bucket;
  for (uint64_t n = 1; n <= 8; ++n) bucket.put({a, n}, edit(n));
  bucket.put({b, 1}, edit(1));
  bucket.put({b, 2}, edit(2));
  PagedChangeStore store(bucket, 1, 25000);
  bucket.reuseAfterSkip = true;
  check(startAtHeads(store).wait(wait) == Cursor{{a, 8}, {b, 2}},
      "independent listing could not reuse an opaque token");
  bucket.reuseAfterSkip = false;

  // Corrupt the last digit of a real key. This sorts beyond every
  // valid sequence and is returned even for a seek near MAX_COUNTER.
  auto overflow = key(ChangeKey{a, MAX_COUNTER});
  overflow.push_back('0');
  bucket.objects[overflow] = {"", 1};
  check(startAtHeads(store).wait(wait) == Cursor{{a, 8}, {b, 2}},
      "unknown tail name blocked another writer");

  auto extra = key(ChangeKey{a, 8});
  extra.push_back('x');
  bucket.objects[extra] = {"", 1};
  bucket.put({a, 9}, edit(9));
  bucket.emptySeek = true;
  bucket.pages = 0;
  for (unsigned i = 1; i <= 4; ++i)
    check(!store.discoverStep().wait(wait) && bucket.pages == i * 25000,
        "truncated tail search lost its budget or published a partial set");
  auto window = store.discoverStep().wait(wait);
  check(window && window->heads == Cursor{{a, 9}, {b, 2}} && bucket.emptySeekPages == 100000,
      "empty or unknown page hid the next valid key");
}

void longScan(kj::WaitScope& wait) {
  Bucket bucket;
  for (uint64_t n = 1; n <= 100000; ++n)
    bucket.objects.emplace(key(ChangeKey{a, n}), Bucket::Object{"", bucket.now});
  bucket.put({b, 1}, edit(2), 1);
  PagedChangeStore store(bucket, 1, 5);
  Cursor heads{{a, 100000}, {b, 1}};
  check(startAtHeads(store).wait(wait) == heads && bucket.gets.empty() && bucket.pages <= 73,
      "startup lost the late writer or enumerated its predecessor's history");

  bucket.pages = 0;
  Catalog catalog;
  ChangeReader reader(store, {{a, 100000}}, std::ref(catalog));
  do {
    auto before = bucket.pages;
    reader.poll(1, true, false).wait(wait);
    check(bucket.pages <= before + 5 && bucket.pages <= 73, "writer search exceeded discovery budget");
    if (!reader.applied().contains(b))
      check(reader.applied() == Cursor{{a, 100000}}, "partial long discovery published a position");
  } while (!reader.applied().contains(b));
  check(reader.applied() == heads, "discovery stopped at the bulk limit");
  bucket.pages = 0;
  store.prune(10).wait(wait);
  check(bucket.removes == std::vector{key(ChangeKey{b, 1})} && bucket.pages <= 9,
      "pruning enumerated all of A before reaching B");

  bucket.pages = 0;
  bucket.removes.clear();
  bucket.objects.clear();
  bucket.manyWriters = true;
  {
    PagedChangeStore startup(bucket, 1);
    auto result = startAtHeads(startup).wait(wait);
    check(result.size() == 131074 && result.at(b) == 1 && bucket.pages == 131074,
        "startup lost a writer beyond the digest budget");
  }

  bucket.pages = 0;
  PagedChangeStore wide(bucket, 1, 25000);
  for (unsigned i = 1; i <= 5; ++i)
    check(!wide.discoverStep().wait(wait) && bucket.pages == i * 25000,
        "published an incomplete writer range");
  {
    auto window = wide.discoverStep().wait(wait);
    check(window && window->first.size() == 131074 && window->heads == window->first &&
        window->heads.at(b) == 1 && bucket.pages == 131074, "lost writers across range boundaries");
  }
  bucket.pages = 0;
  bucket.repeatAtEnd = true;
  bool failed = false;
  try {
    store.prune(10).wait(wait);
  } catch (const kj::Exception& error) {
    failed = isStorageFailure(error);
  }
  check(failed && bucket.pages == 131074 && bucket.removes.empty(), "forgot the last range continuation");
  bucket.pages = 0;
  bucket.repeatAtEnd = false;
  store.prune(10).wait(wait);
  check(bucket.removes == std::vector{key(ChangeKey{b, 1})}, "pruning stopped at the bulk limit");
}

// What a poll reports to the freshness bound of the partner grants.
void reach(kj::WaitScope& wait) {
  Bucket bucket;
  PagedChangeStore store(bucket, 1000);
  Catalog catalog;
  ChangeReader reader(store, {}, std::ref(catalog));
  auto poll = [&](uint32_t limit = 8) {
    try {
      reader.poll(limit, true, false).wait(wait);
    } catch (const kj::Exception&) {}
    return std::pair{reader.reach().ended, reader.reach().complete};
  };
  const std::pair complete{true, true}, partial{true, false}, walking{false, false};
  for (uint64_t n: {1, 2, 3}) bucket.put({a, n}, edit(n));
  check(poll(2) == partial, "stopped short of a known head and counted");
  check(poll(2) == complete && poll(2) == complete, "a complete poll did not count");
  bucket.failList = true;
  check(poll() == partial && !reader.reach().missed, "a failed listing counted");
  bucket.failList = false;
  bucket.put({a, 4}, {{}, {ns}, {}});
  bucket.badRead = key(ChangeKey{a, 4});
  check(poll() == partial && !reader.reach().missed, "a failed read of a deletion counted");
  bucket.badRead.clear();
  catalog.fail = true;
  check(poll() == partial, "an unapplied deletion counted");
  catalog.fail = false;
  check(poll() == complete && catalog.stopped.contains(ns), "a retried deletion did not count");
  // A hole counts for nothing and is reported. The NEXT poll counts again,
  // although nobody has read what the lost entry said, here a deletion.
  const std::string lost(64, 'e');
  bucket.put({a, 5}, {{}, {lost}, {}});
  bucket.put({a, 6}, edit(6));
  bucket.objects.erase(key(ChangeKey{a, 5}));
  check(poll() == partial && reader.reach().missed && catalog.rechecks == 1, "a poll with a hole counted");
  while (reader.applied().at(a) < 6) poll();
  check(poll() == complete && !reader.reach().missed && !catalog.stopped.contains(lost), "no recovery from a hole");

  // One page a poll: the walk is complete only in its last poll.
  Bucket paged;
  PagedChangeStore slow(paged, 1, 1);
  ChangeReader walker(slow, {{a, 3}}, std::ref(catalog));
  for (uint64_t n: {1, 2, 3}) paged.put({a, n}, edit(n));
  auto step = [&] {
    walker.poll(8, true, false).wait(wait);
    return std::pair{walker.reach().ended, walker.reach().complete};
  };
  check(step() == walking && step() == walking && step() == complete, "wrong end of a walk over several polls");
}

void repeatedContinuation(kj::WaitScope& wait) {
  for (bool expired : {false, true}) {
    Bucket bucket;
    PagedChangeStore store(bucket, 1, 1);
    Catalog catalog;
    ChangeReader reader(store, {}, std::ref(catalog));
    bucket.put({a, 2}, edit(2), 1);
    bucket.cycle = true;
    bucket.expiredOnRepeat = expired;
    for (bool prune : {false, true}) {
      bucket.pages = 0;
      bool failed = false;
      try {
        if (prune) store.prune(10).wait(wait);
        else for (int i = 0; i < 3; ++i) reader.poll(1, true, false).wait(wait);
      } catch (const kj::Exception& error) {
        failed = isStorageFailure(error);
      }
      check(failed && bucket.pages == 3, prune ? "prune accepted A-B-A" : "discovery accepted A-B-A");
      check(bucket.removes.empty() && bucket.gets.empty() && !reader.pending() &&
          reader.applied().empty() && !catalog.rechecks, "processed or published an incomplete scan");
    }
    bucket.cycle = false;
    reader.poll(1, true, false).wait(wait);
    check(reader.applied() == Cursor{{a, 2}}, "failed discovery poisoned its successor");
    store.prune(10).wait(wait);
    check(bucket.removes == std::vector{key(ChangeKey{a, 2})}, "failed prune poisoned its successor");
  }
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
  auto foreign = key(ManifestKey{"other", 1});
  bucket.objects[foreign] = {"", 1};
  auto start = startAtHeads(store).wait(wait);
  check(start == Cursor{{a, 3}, {b, 3}} && bucket.gets.empty() && bucket.pages == 8,
      "startup replayed history or missed a page");
  bucket.pages = 0;
  bucket.onPage = [&](unsigned page) { bucket.now = page >= 5 ? 102 : 100; };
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
  bucket.put({a, MAX_COUNTER}, edit(10));
  check(advance(store, {{a, MAX_COUNTER}}, 1).wait(wait).entries.empty(), "cursor wrapped");
}

void futureHint(kj::WaitScope& wait) {
  Bucket bucket;
  PagedChangeStore store(bucket, 2);
  Catalog catalog;
  catalog.facts = {{"new", 1}, {"left", 1}, {"right", 1}};
  catalog.loaded = {{"left", 1}, {"right", 1}};
  catalog.hosts = {{"hit.example", true}, {"miss.example", false}};
  catalog.deleted.insert(ns);
  unsigned rechecks = 0;
  ChangeReader reader(store, {}, [&](Changes batch) -> kj::Promise<void> {
    if (batch.recheckLoaded) {
      check(batch.entries.empty() && batch.through == Cursor{{a, 1}, {b, 1}},
          "consumed unknown body or moved recovery target");
      KJ_REQUIRE(++rechecks != 1, "temporary recheck failure");
    }
    co_await catalog(std::move(batch));
  });
  auto gate = kj::newPromiseAndFulfiller<void>();
  unsigned stages = 0;
  auto load = reader.load("new", [&](Cursor) -> kj::Promise<Staged> {
    auto revision = catalog.direct("new");
    if (++stages == 1) co_await gate.promise;
    co_return Staged{revision, [&, revision] { catalog.loaded["new"] = revision; }};
  });
  check(!load.poll(wait), "missing first load");
  catalog.facts["new"] = catalog.facts["left"] = catalog.facts["right"] = 2;
  auto future = encodeChange(edit(999, "new"));
  future.replace(future.find(":2,"), 3, ":3,");
  bucket.objects[key(ChangeKey{a, 1})] = {future, bucket.now};
  bucket.put({b, 1}, edit(2, "right"));
  rejects([&] { reader.poll(2, true, false).wait(wait); }, "hid failed future hint recovery");
  check(reader.applied() == Cursor{{b, 1}} && catalog.loaded.at("right") == 2 &&
      reader.pending() && reader.pending()->through == Cursor{{a, 1}} &&
      reader.pending()->entries.empty() && catalog.hosts.size() == 2 && rechecks == 1,
      "future version blocked sibling or credited failed recheck");
  auto retry = reader.poll(1, false, true);
  check(!retry.poll(wait) && reader.applied() == Cursor{{b, 1}} && catalog.hosts.empty() &&
      catalog.stopped.contains(ns), "recovery skipped active namespaces, caches or loading tenant");
  gate.fulfiller->fulfill();
  load.wait(wait);
  retry.wait(wait);
  check(stages == 2 && catalog.loaded == catalog.facts && reader.applied() == Cursor{{a, 1}, {b, 1}} &&
      !reader.pending(), "future hint recovery did not converge");
  reader.poll(1, false, true).wait(wait);
  check(rechecks == 3, "timer stalled after future hint");
  catalog.facts["left"] = 3;
  bucket.put({a, 2}, edit(3, "left"));
  reader.poll(2, false, false).wait(wait);
  check(reader.applied() == Cursor{{a, 2}, {b, 1}} && catalog.loaded == catalog.facts &&
      bucket.objects.contains(key(ChangeKey{a, 1})), "waited for unsupported hint to expire");

  // The marker collaborator refuses the bucket before serving an
  // incompatible read. Only a local hint version has gap semantics.
  for (auto reason : {BucketError::FORMAT, BucketError::UNKNOWN_FEATURE}) {
    bucket.beforeRead = [reason] { KJ_FAIL_REQUIRE("bucket check stopped the reader", int(reason)); };
    auto count = bucket.gets.size();
    rejects([&] { reader.poll(2, false, true).wait(wait); }, "ignored bucket refusal");
    check(bucket.gets.size() == count + 1 && rechecks == 3 && !reader.pending(),
        "treated a bucket incompatibility as a disposable hint");
  }
}

struct Errors final: kj::ExceptionCallback {
  std::vector<std::string> messages;
  void logMessage(kj::LogSeverity severity, const char*, int, int, kj::String&& text) override {
    if (severity == kj::LogSeverity::ERROR) messages.emplace_back(text.cStr());
  }
};

// Section 7.1: the hint's version is compared by its token before rounding.
// Any version but 2 is recovered past. One that is not a positive integer
// is also logged and counted as damaged.
void versionTokens(kj::WaitScope& wait) {
  Bucket bucket;
  PagedChangeStore store(bucket, 1);
  Errors errors;
  const auto bytes = encodeChange(edit(1, "left"));
  const auto name = key(ChangeKey{a, 1});
  auto lookup = [&](std::string format) {
    auto copy = bytes;
    copy.replace(copy.find(R"("format":2)"), 10, R"("format":)" + format);
    bucket.objects[name] = {copy, bucket.now};
    return store.lookup({a, 1}).wait(wait);
  };
  for (auto one : {"2.0", "2e0", "20e-1"}) {
    auto hint = lookup(one);
    check(hint.change == decodeChange(bytes) && !hint.unsupported && !hint.damaged, "version 2 in another spelling");
  }
  for (auto later : {"3.0", "3e0", "0.5e1", "9999999999", "18446744073709551616", "1e400"}) {
    auto hint = lookup(later);
    check(hint.unsupported && !hint.change && !hint.damaged, "later version not recovered as a gap");
  }
  check(store.damagedEntries() == 0 && errors.messages.empty(), "reported a later version as damaged");
  uint64_t count = 0;
  for (auto damaged : {"0", "-0", "-2", "2.5", "1.00000000000000001", "2.0000000000000001", "1e-400"}) {
    auto hint = lookup(damaged);
    check(hint.unsupported && !hint.change && hint.damaged && store.damagedEntries() == ++count &&
        errors.messages.size() == count && errors.messages.back().contains("damaged change-list entry") &&
        errors.messages.back().contains(name), "damaged version not recovered, logged and counted");
  }
  // The body after a damaged version is discarded unread.
  auto deep = lookup(R"(0,"extension":)" + std::string(80, '[') + std::string(80, ']'));
  check(deep.unsupported && deep.damaged && store.damagedEntries() == ++count, "decoded a damaged body");
  // The version is checked whatever the size: past the size limit, zero
  // is still damaged, while version 2 or a later version is only a gap.
  auto padded = [&](std::string head) {
    bucket.objects[name] = {head + std::string(MAX_CHANGE_BYTES, ' '), bucket.now};
    return store.lookup({a, 1}).wait(wait);
  };
  auto oversized = padded(R"({"format":0})");
  check(oversized.unsupported && !oversized.change && oversized.damaged && store.damagedEntries() == ++count &&
      errors.messages.size() == count && errors.messages.back().contains(name),
      "an oversized damaged version was not logged and counted");
  for (auto head : {bytes, std::string(R"({"format":1})")}) {
    auto gap = padded(head);
    check(gap.unsupported && !gap.change && !gap.damaged && store.damagedEntries() == count &&
        errors.messages.size() == count, "an oversized hint was reported as damaged");
  }
  // Spellings outside the JSON grammar leave an entry that does not decode.
  for (auto invalid : {"1.", "01"}) rejects([&] { lookup(invalid); }, "read an invalid version");
  // Version 2 keeps the depth bound, and a repeated version is invalid.
  rejects([&] { lookup(R"(2,"extension":)" + std::string(80, '[') + std::string(80, ']')); }, "version 2 too deep");
  rejects([&] { lookup(R"(2,"format":1)"); }, "repeated version");
  // A failed GET stays an error, never a gap or a damaged entry.
  lookup("0");
  ++count;
  bucket.badRead = name;
  rejects([&] { lookup("0"); }, "failed read of a damaged entry");
  check(store.damagedEntries() == count && errors.messages.size() == count, "counted invalid or unread entries");
}

// Section 7.1: a damaged entry holds no later deployment by its writer.
// Advance that writer's cursor only after recovery from current facts. A
// failed recheck holds that writer alone, and the retry continues after it.
void damagedHint(kj::WaitScope& wait) {
  Bucket bucket;
  PagedChangeStore store(bucket, 2);
  Catalog catalog;
  Errors errors;
  catalog.facts = catalog.loaded = {{"left", 1}, {"right", 1}};
  bucket.put({a, 1}, edit(1, "left"));
  bucket.put({b, 1}, edit(1, "right"));
  unsigned rechecks = 0;
  std::vector<Change> delivered;
  ChangeReader reader(store, startAtHeads(store).wait(wait), [&](Changes batch) -> kj::Promise<void> {
    if (batch.recheckLoaded) {
      check(batch.entries.empty() && batch.through.at(b) == 2, "consumed the damaged body or moved its target");
      KJ_REQUIRE(++rechecks != 1, "temporary recheck failure");
    } else {
      delivered.insert(delivered.end(), batch.entries.begin(), batch.entries.end());
    }
    co_await catalog(std::move(batch));
  });
  catalog.facts = {{"left", 2}, {"right", 2}};
  auto damaged = encodeChange(edit(2, "right"));
  damaged.replace(damaged.find(R"("format":2)"), 10, R"("format":2.5)");
  bucket.objects[key(ChangeKey{b, 2})] = {damaged, bucket.now};
  bucket.put({a, 2}, edit(2, "left"));
  rejects([&] { reader.poll(2, false, false).wait(wait); }, "hid the failed recovery of a damaged entry");
  check(reader.applied() == Cursor{{a, 2}, {b, 1}} && delivered == std::vector{edit(2, "left")} &&
      catalog.loaded == Cursor{{"left", 2}, {"right", 1}} && reader.pending() &&
      reader.pending()->through == Cursor{{b, 2}} && rechecks == 1,
      "A2 waited for the recovery, or B advanced before it");
  check(store.damagedEntries() == 1 && errors.messages.size() == 1 &&
      errors.messages.back().contains(key(ChangeKey{b, 2})), "damaged entry not logged and counted");
  catalog.facts["right"] = 3;
  bucket.put({b, 3}, edit(3, "right"));
  reader.poll(2, false, true).wait(wait);
  check(reader.applied() == Cursor{{a, 2}, {b, 2}} && catalog.loaded == catalog.facts && rechecks == 2 &&
      !reader.pending() && delivered.size() == 1, "retry did not recover from current facts");
  reader.poll(2, false, false).wait(wait);
  check(reader.applied() == Cursor{{a, 2}, {b, 3}} && delivered == std::vector{edit(2, "left"), edit(3, "right")} &&
      store.damagedEntries() == 1 && errors.messages.size() == 1, "B3 not delivered after the recovery");
}

void lifecycleOrders(kj::WaitScope& wait) {
  // A starts a confirmed edit's append and loses the request. D retries
  // it. Between L and C a new writer appears during a cancellable load.
  // Restart S follows cancellation. The poll R, expiry P and total loss
  // X may occur anywhere, including between the two dispatches.
  std::string order = "ACDLPRSX";
  unsigned count = 0;
  do {
    if (order.find('A') > order.find('D') || order.find('L') > order.find('C') ||
        order.find('C') > order.find('S')) continue;
    Bucket bucket;
    PagedChangeStore store(bucket, 1);
    Catalog catalog;
    catalog.loaded = {{"left", 1}, {"right", 1}};
    catalog.facts = catalog.loaded;
    catalog.facts["first"] = 1;
    appendChange(store, {a, 1}, edit(1, "left")).wait(wait);
    auto restart = [&] {
      return std::make_unique<ChangeReader>(store, startAtHeads(store).wait(wait), std::ref(catalog));
    };
    auto reader = restart();
    std::optional<kj::Promise<void>> load;
    auto stage = [&](Cursor) -> kj::Promise<Staged> {
      auto captured = catalog.direct("first");
      co_await kj::Promise<void>(kj::NEVER_DONE);
      co_return Staged{captured, [&, captured] { catalog.loaded["first"] = captured; }};
    };
    for (char event : order) {
      switch (event) {
        case 'A': {
          catalog.facts["left"] = 2;
          bucket.stallCreate = true;
          auto attempt = appendChange(store, {a, 2}, edit(2, "left"));
          check(!attempt.poll(wait), "append completed before cancellation");
          bucket.stallCreate = false;
          break;
        }
        case 'D': appendChange(store, {a, 2}, edit(2, "left")).wait(wait); break;
        case 'L':
          load.emplace(reader->load("first", stage));
          check(!load->poll(wait), "first load did not block");
          catalog.facts["first"] = catalog.facts["right"] = 2;
          appendChange(store, {b, 1}, edit(2, "first")).wait(wait);
          appendChange(store, {b, 2}, edit(2, "right")).wait(wait);
          break;
        case 'C':
          load.reset();
          check(!catalog.loaded.contains("first"), "cancelled load published");
          break;
        case 'S':
          reader = restart();
          for (auto& [id, revision] : catalog.facts) catalog.loaded[id] = catalog.direct(id);
          break;
        case 'R': {
          auto poll = reader->poll(4, true, false);
          if (poll.poll(wait)) poll.wait(wait);
          else check(load && reader->pending(), "blocked poll lost pending load");
          break;
        }
        case 'P':
          bucket.now += 10;
          store.prune(10).wait(wait);
          break;
        case 'X': bucket.objects.clear(); break;
      }
      for (auto& [writer, seq] : reader->applied()) {
        check(seq >= 1 && seq <= 2, "invalid reported position");
        if (seq == 2) {
          auto id = writer == a ? "left" : "right";
          check(catalog.loaded.at(id) == catalog.facts.at(id), "acknowledged stale tenant before restart");
        }
        if (writer == b) check(!load, "acknowledged pending first read");
      }
    }
    reader->poll(4, true, true).wait(wait);
    check(!reader->pending() && catalog.loaded == catalog.facts, "lifecycle diverged from direct reads");
    ++count;
  } while (std::next_permutation(order.begin(), order.end()));
  check(count == 3360, "missing lifecycle orders");
}


void orders(kj::WaitScope& wait) {
  // Each fact precedes dispatch. The four dispatched writes can arrive
  // in any order, interleaved with two single-entry reader ticks.
  std::string order = "1234rr";
  unsigned count = 0;
  do {
    Bucket bucket;
    PagedChangeStore store(bucket, 1);
    Catalog catalog;
    const std::string ids[] = {"left", "right", "red", "blue"};
    for (auto& id : ids) {
      catalog.loaded[id] = 1;
      catalog.facts[id] = 2;
    }
    ChangeReader reader(store, startAtHeads(store).wait(wait), std::ref(catalog));
    auto poll = [&] {
      auto previous = reader.applied();
      auto old = catalog.loaded;
      reader.poll(1, true, false).wait(wait);
      for (auto& [writer, through] : reader.applied()) {
        check(through >= previous[writer] && through <= 2, "cursor moved backwards or past head");
        if (through) {
          check(bucket.objects.contains(key(ChangeKey{writer, through})), "acknowledged another writer");
          for (size_t i = 0; i < through; ++i) {
            auto& id = ids[(writer == a ? 0 : 2) + i];
            check(catalog.loaded.at(id) == catalog.facts.at(id), "reported before refresh");
          }
        }
      }
      for (auto& id : ids) check(catalog.loaded.at(id) >= old.at(id), "manifest moved backwards");
    };
    for (auto event : order) {
      if (event == 'r') {
        poll();
      } else {
        auto index = static_cast<uint64_t>(event - '1');
        bucket.put({index < 2 ? a : b, index % 2 + 1}, edit(2, ids[index]));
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
  rejects([&] { reader.poll(2, false, true).wait(wait); }, "overlapping poll admitted");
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

void twoAbsences(kj::WaitScope& wait) {
  Bucket bucket;
  PagedChangeStore store(bucket, 1, 1);
  std::vector<Changes> calls;
  bool allow = false;
  ChangeReader reader(store, {{a, 7}}, [&](Changes batch) -> kj::Promise<void> {
    calls.push_back(batch);
    KJ_REQUIRE(allow, "recheck unavailable");
    co_return;
  });
  auto fails = [&] {
    rejects([&] { reader.poll(1, true, false).wait(wait); }, "unexpected recovery");
    check(reader.pending() && reader.pending()->recheckLoaded, "lost the full recheck");
  };
  fails();
  check(calls.size() == 1 && calls.back().observedHeads == Cursor{} &&
      reader.applied() == Cursor{{a, 7}}, "one absence retired a writer");
  bucket.failList = true;
  fails();
  check(calls.size() == 1 && reader.applied() == Cursor{{a, 7}}, "failed listing counted");
  bucket.failList = false;
  bucket.emptyFirst = true;
  fails();
  check(calls.size() == 2 && reader.applied() == Cursor{{a, 7}}, "partial listing counted");
  fails();
  check(calls.size() == 3 && calls.back().observedHeads == Cursor{} &&
      reader.applied().empty(), "second complete absence did not retire the cursor");

  bucket.emptyFirst = false;
  bucket.put({a, 8}, edit(8));
  auto gate = kj::newPromiseAndFulfiller<void>();
  bucket.delayedRead = &gate.promise;
  auto poll = reader.poll(1, true, false);
  check(!poll.poll(wait) && !bucket.delayedRead && bucket.gets.back() == key(ChangeKey{a, 8}) &&
      reader.pending()->recheckLoaded && reader.applied().empty() && calls.size() == 3,
      "rediscovery alone acknowledged 8");
  gate.fulfiller->fulfill();
  rejects([&] { poll.wait(wait); }, "exact read skipped the pending recheck");
  check(reader.applied().empty() && reader.pending()->recheckLoaded &&
      calls.back().entryKeys == std::vector{ChangeKey{a, 8}}, "recovery lost the first kept entry");
  allow = true;
  reader.poll(1, false, false).wait(wait);
  check(reader.applied() == Cursor{{a, 8}} && !reader.pending(), "recovery did not settle at 8");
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
    versionTokens(wait);
    staleTailSearch(wait);
    globalSequence(wait);
    damagedHint(wait);
    dispatchOutcomes(wait);
    overlappingRetries(wait);
    cancelledDelivery(loop, wait);
    append(wait);
    publicationOrder(wait);
    blockedSibling(wait);
    failures(wait);
    delayedEdit(wait);
    futureHint(wait);
    tailAndFairness(wait);
    churn(wait);
    bounds(wait);
    pages(wait);
    reach(wait);
    repeatedContinuation(wait);
    movingTail(wait);
    sparseScan(wait);
    independentRanges(wait);
    longScan(wait);
    orders(wait);
    loadRace(wait);
    recover(wait);
    independent(wait);
    failedRecheck(wait);
    membership(wait);
    rediscovery(wait);
    twoAbsences(wait);
    stale(wait);
    deferred(wait);
    claimDuringLoad(wait);
    lifecycleOrders(wait);
    std::cout << "change list passed, including 360 delivery and 3360 lifecycle orders\n";
  } catch (const std::exception& e) {
    std::cerr << e.what() << '\n';
    return 1;
  }
}
