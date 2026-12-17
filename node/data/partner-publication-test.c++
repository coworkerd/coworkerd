#include "partner-publication.h"

namespace {
using namespace coworkerd;
using namespace coworkerd::data;
const Database db{{std::string(64, 'a'), std::string(64, 'b')}, 0};
const Term term{WRITE_GENERATION, 7};
const Shard shard{db.object.namespaceId, 0};
const AlarmHint due{shard, db.object.objectId, term, 3, 0};
const FileKey file{db, {File::SMALL_LOG, 2, 3, term}};

template <class F>
void reject(F fn) {
  try { fn(); } catch (const kj::Exception&) { return; }
  KJ_FAIL_REQUIRE("accepted an unproved partner upload");
}

struct Store final: HintStore {
  PartnerNamespace state{PartnerNamespace::REGISTERED, 1};
  bool registered = true, deleted = false, unknown = false, failed = false;
  size_t checks = 0, hints = 0, creates = 0, probes = 0;
  CreateResult result{true, 200};
  std::optional<ListedObject> present;
  std::function<void()> onCheck, onHint, onCreate, onHead;
  std::string name;
  ObjectResponse mark{404, "<Error><Code>NoSuchKey</Code></Error>"};
  std::string facet;
  size_t marks = 0;
  std::function<void()> onMark;
  PartnerFacetReads<Store> reads{*this};
  kj::Promise<void>* hold = nullptr;
  kj::Promise<void>* holdPut = nullptr;
  kj::Promise<void>* holdProbe = nullptr;
  kj::Promise<ObjectResponse> get(std::string key) {
    ++marks;
    KJ_REQUIRE(key == facet && checks >= marks);
    auto served = mark;
    if (hold) co_await *std::exchange(hold, nullptr);
    co_await kj::yield();
    if (onMark) onMark();
    co_return served;
  }

  bool namespaceDeleted(const std::string& ns) const override {
    KJ_REQUIRE(ns == shard.namespaceId);
    return deleted;
  }
  kj::Promise<void> createOnce(AlarmHint hint) override {
    ++hints;
    KJ_REQUIRE(hint == due);
    if (onHint) onHint();
    co_return;
  }
  kj::Promise<CreateResult> createOnce(std::string key, std::string bytes) {
    ++creates;
    KJ_REQUIRE(bytes == "wal");
    name = std::move(key);
    if (onCreate) onCreate();
    if (holdPut) co_await *std::exchange(holdPut, nullptr);
    if (unknown || failed) {
      auto error = KJ_EXCEPTION(DISCONNECTED, "lost write");
      if (unknown) markWriteOutcomeUnknown(error);
      kj::throwFatalException(kj::mv(error));
    }
    co_return result;
  }
  kj::Promise<std::optional<ListedObject>> headObject(std::string key) {
    KJ_REQUIRE(key == name);
    ++probes;
    if (onHead) onHead();
    if (holdProbe) co_await *std::exchange(holdProbe, nullptr);
    co_return present;
  }
  kj::Promise<ObjectListingPage> list(Shard, std::string) override { KJ_UNREACHABLE; }
  kj::Promise<bool> latest(Shard, Term) override { KJ_UNREACHABLE; }
  kj::Promise<void> remove(AlarmHint) override { KJ_UNREACHABLE; }

  PartnerPublication<Store>::Access access() {
    return {[this]() -> kj::Promise<void> {
      ++checks;
      co_await kj::yield();
      if (onCheck) onCheck();
    }, [this] { return registered; }, [this] { return state; }};
  }
};

void liveCallbacks(kj::WaitScope& wait, bool hintFirst) {
  Store store;
  auto calls = std::make_shared<PartnerPublications>();
  auto hint = kj::newPromiseAndFulfiller<void>();
  auto create = kj::newPromiseAndFulfiller<void>();
  auto access = store.access();
  access.publications = calls;
  access.check = [&] { return kj::mv(hint.promise); };
  PartnerPublication<Store> root(store.reads, store, db, shard, term, 3, access);
  auto facet = file;
  facet.database.number = 4;
  store.facet = key(FacetKey{facet.database, true});
  access.check = [&] { ++store.checks; return kj::mv(create.promise); };
  PartnerPublication<Store> child(store.reads, store, facet.database, shard, term, 3, access);
  auto put = kj::newPromiseAndFulfiller<void>();
  auto probe = kj::newPromiseAndFulfiller<void>();
  if (hintFirst) {
    store.holdPut = &put.promise;
    store.holdProbe = &probe.promise;
    store.result = {false, 409};
    store.present = ListedObject{key(facet), 0, "\"exact\"", 5};
  }
  auto a = root.ensureHint(due);
  auto b = child.createSmallLog(facet, "wal");
  auto joined = calls->join();
  KJ_REQUIRE(!joined.poll(wait) && !calls->idle(), "missing partner publication");
  create.fulfiller->fulfill();
  if (hintFirst) {
    hint.fulfiller->fulfill();
    a.wait(wait);
    KJ_REQUIRE(!joined.poll(wait) && !calls->idle() && store.creates == 1, "missed partner PUT");
    put.fulfiller->fulfill();
    KJ_REQUIRE(!joined.poll(wait) && !calls->idle() && store.probes == 1, "missed conflict probe");
    probe.fulfiller->fulfill();
    b.wait(wait);
    joined.wait(wait);
    KJ_REQUIRE(calls->idle());
    return;
  }
  b.wait(wait);
  KJ_REQUIRE(!joined.poll(wait) && !calls->idle() && store.creates == 1, "missed partner hint");
  hint.fulfiller->fulfill();
  a.wait(wait);
  joined.wait(wait);
  KJ_REQUIRE(calls->idle() && store.hints == 1);
}

void boundaries(kj::WaitScope& wait) {
  Store store;
  using Writer = PartnerPublication<Store>;
  Writer writer(store.reads, store, db, shard, term, 3, store.access());
  auto send = [&] { writer.createSmallLog(file, "wal").wait(wait); };
  auto hint = [&] { writer.ensureHint(due).wait(wait); };
  reject(send);
  for (int i = 0; i < 6; ++i) {
    auto bad = due;
    switch (i) {
      case 0: bad.dueUnixMs = 1; break;
      case 1: ++bad.term.number; break;
      case 2: ++bad.shard.number; break;
      case 3: bad.commit = 0; break;
      case 4: bad.objectId[0] = 'e'; break;
      case 5: ++bad.term.generation; break;
    }
    reject([&] { writer.ensureHint(bad).wait(wait); });
  }
  KJ_REQUIRE(!store.hints && !store.creates);
  hint();
  auto earlier = file;
  earlier.file.end = 2;
  reject([&] { writer.createSmallLog(earlier, "wal").wait(wait); });
  reject(send);
  KJ_REQUIRE(store.hints == 1 && !store.creates);
  hint();
  send();
  KJ_REQUIRE(store.creates == 1 && !store.probes && store.name == key(file) && store.checks == 3);
  reject(send);
  for (int i = 0; i < 7; ++i) {
    hint();
    auto bad = file;
    std::string bytes = "wal";
    switch (i) {
      case 0: ++bad.database.number; break;
      case 1: ++bad.file.term.number; break;
      case 2: bad.file.kind = File::MERGED_LOG; break;
      case 3: bad.file.start = 4; break;
      case 4: bytes += '4'; break;
      case 5: bytes.clear(); break;
      case 6: bad.file.previousCut = term; break;
    }
    reject([&] { writer.createSmallLog(bad, bytes).wait(wait); });
  }
  KJ_REQUIRE(store.creates == 1 && !store.probes);
  auto facet = file;
  facet.database.number = 4;
  store.facet = key(FacetKey{facet.database, true});
  Writer other(store.reads, store, facet.database, shard, term, 3, store.access());
  auto prior = store.hints;
  reject([&] { other.ensureHint(due).wait(wait); });
  other.createSmallLog(facet, "wal").wait(wait);
  KJ_REQUIRE(store.creates == 2 && store.hints == prior && store.name == key(facet));
  auto outside = shard;
  outside.number = 1;
  reject([&] { Writer wrong(store.reads, store, db, outside, term, 3, store.access()); });
  auto future = term;
  ++future.generation;
  reject([&] { Writer wrong(store.reads, store, db, shard, future, 3, store.access()); });
}

void authority(kj::WaitScope& wait) {
  for (int i = 0; i < 8; ++i) {
    Store store;
    PartnerPublication<Store> writer(store.reads, store, db, shard, term, 3, store.access());
    auto hint = [&] { writer.ensureHint(due).wait(wait); };
    auto send = [&] { writer.createSmallLog(file, "wal").wait(wait); };
    if (!i) {
      store.onCheck = [&] { store.state.status = PartnerNamespace::MARKED_DELETED; };
      reject(hint);
      KJ_REQUIRE(!store.hints);
    } else if (i == 1) {
      store.onHint = [&] { store.deleted = true; };
      reject(hint);
      store.deleted = false;
      reject(send);
    } else {
      hint();
      store.onCheck = [&] {
        if (i == 2) store.registered = false;
        if (i == 3) store.state.status = PartnerNamespace::UNVERIFIED;
        if (i == 4) store.state.shardCount = 2;
        if (i == 5) store.deleted = true;
      };
      if (i == 6) store.onCreate = [&] { store.state.status = PartnerNamespace::REMOVED; };
      if (i == 7) {
        store.result = {false, 409};
        store.present = ListedObject{key(file), 0, "\"other\"", 5};
        store.onHead = [&] { store.registered = false; };
      }
      reject(send);
    }
    KJ_REQUIRE(store.creates == size_t(i >= 6) && store.probes == size_t(i == 7));
  }
}

void deletedFacet(kj::WaitScope& wait) {
  auto target = file;
  target.database.number = 8;
  for (int i = 0; i < 7; ++i) {
    Store store;
    store.facet = key(FacetKey{target.database, true});
    PartnerPublication<Store> writer(store.reads, store, target.database, shard, term, 3, store.access());
    auto send = [&] { writer.createSmallLog(target, "wal").wait(wait); };
    send();
    KJ_REQUIRE(store.marks == 1 && store.creates == 1 && store.name == key(target));
    store.onCheck = [&] {
      KJ_REQUIRE(store.marks == 1 && store.checks == 2);
      if (i == 0) store.mark = {200, ""};
      if (i == 1) store.mark = {404, "<Error><Code>NoSuchBucket</Code></Error>"};
      if (i == 2) store.mark = {404, ""};
      if (i == 3) store.mark = {503, ""};
    };
    store.onMark = [&] {
      if (i == 4) store.registered = false;
      if (i == 5) store.state.status = PartnerNamespace::MARKED_DELETED;
      if (i == 6) store.state.shardCount = 2;
    };
    reject(send);
    KJ_REQUIRE(store.marks == 2 && store.creates == 1 && !store.probes && !store.hints);
  }
}

void overlapping(kj::WaitScope& wait) {
  auto target = file;
  target.database.number = 8;
  for (unsigned i = 0; i < 6; ++i) {
    Store store;
    store.facet = key(FacetKey{target.database, true});
    PartnerPublication<Store> writer(store.reads, store, target.database, shard, term, 3, store.access());
    auto gate = kj::newPromiseAndFulfiller<void>();
    store.hold = &gate.promise;
    auto older = writer.createSmallLog(target, "wal");
    KJ_REQUIRE(!older.poll(wait) && store.marks == 1 && !store.creates);
    // Another term, or a finish answer, checks the exact name while
    // the older NoSuchKey is already served but not yet delivered.
    auto other = target;
    ++other.file.term.number;
    if (i == 1) ++other.database.number;
    if (i == 2) other.database.object.objectId.front() = 'd';
    if (i == 3) other.database.object.namespaceId.front() = 'c';
    store.facet = key(FacetKey{other.database, true});
    store.mark = {200, ""};
    if (i == 4) {
      PartnerPublication<Store> next(store.reads, store, other.database, shard, other.file.term, 3, store.access());
      reject([&] { next.createSmallLog(other, "wal").wait(wait); });
    } else {
      store.access().check().wait(wait);
      KJ_REQUIRE(store.reads.deleted(other.database).wait(wait));
    }
    store.access().check().wait(wait);
    if (i == 5) {
      store.mark = {503, ""};
      reject([&] { store.reads.deleted(other.database).wait(wait); });
    } else {
      KJ_REQUIRE(store.reads.deleted(other.database).wait(wait));
    }
    KJ_REQUIRE(store.marks == 3 && !store.creates);
    gate.fulfiller->fulfill();
    bool same = other.database == target.database;
    if (same) reject([&] { older.wait(wait); });
    else older.wait(wait);
    KJ_REQUIRE(store.creates == size_t(!same) && !store.probes);
  }
}

void uncertainty(kj::WaitScope& wait) {
  for (unsigned status: {409, 412, 503, 0, 400}) {
    Store store;
    PartnerPublication<Store> writer(store.reads, store, db, shard, term, 3, store.access());
    auto send = [&] {
      writer.ensureHint(due).wait(wait);
      writer.createSmallLog(file, "wal").wait(wait);
    };
    store.unknown = status == 503;
    store.failed = !status;
    store.result = {false, status};
    reject(send);
    KJ_REQUIRE(store.creates == 1);
    auto exact = ListedObject{key(file), 0, "\"other\"", 5};
    if (!status || status == 400) {
      store.present = exact;
      reject(send);
      KJ_REQUIRE(!store.probes);
      continue;
    }
    store.present = exact;
    store.present->key += "-other";
    reject(send);
    store.present = exact;
    store.present->size = 0;
    reject(send);
    store.present = exact;
    store.present->etag = "W/\"weak\"";
    reject(send);
    store.present = exact;
    send();
    KJ_REQUIRE(store.creates == 5 && store.probes == 5 && store.hints == 5);
  }
}
}  // namespace

int main() {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  boundaries(wait);
  liveCallbacks(wait, false);
  liveCallbacks(wait, true);
  authority(wait);
  deletedFacet(wait);
  overlapping(wait);
  uncertainty(wait);
}
