#include "owner-registration.h"
#include "owner-maintenance.h"
#include "commit-publication.h"
#include "owner-writes.h"
#include "writer-admission.h"

#include <random>
#include <stdexcept>

namespace {
using namespace coworkerd;
using namespace coworkerd::data;

const Database db{{std::string(64, 'a'), std::string(64, 'b')}, 7};
const FacetName binding{2, "child"};
const Shard shard{db.object.namespaceId, shardOf(db.object.objectId, 4)};
const Term term{WRITE_GENERATION, 3};
const TermRecord record{shard, term.number, {"owner", 3}, "instance", std::string(32, 'e'),
    "first", 1, Member{"old", 1}, 2, {}, 0};
const File cut{File::CUT, 1, 1, term};
const FileKey one{db, {File::SMALL_LOG, 1, 1, term}}, two{db, {File::SMALL_LOG, 2, 2, term}};

void expect(bool valid, const char* message) {
  if (!valid) throw std::runtime_error(message);
}
template <class F>
void reject(F f) {
  try { f(); } catch (const kj::Exception&) { return; }
  throw std::runtime_error("accepted unproved publication");
}

struct Disk final: OwnerIO {
  uint64_t now = 1;
  std::function<void()> onLatest;
  bool live = true, highest = true;
  std::optional<LiveFacet> registration;
  std::map<uint64_t, PublicationPoint> points;
  std::vector<kj::Own<kj::PromiseFulfiller<void>>> flushes;
  std::function<kj::Promise<void>()> check = [] { return kj::READY_NOW; };

  uint64_t recordBytes(const CommitFrames& c) const override { return c.frames.size() + 64; }
  bool openAndLeased(const TermRecord& r) const override { return live && r.number == record.number; }
  std::string oldPage(uint64_t, uint32_t) override { KJ_FAIL_REQUIRE("unverified recovery"); }
  uint64_t monotonicMs() const override { return now; }
  std::function<kj::Promise<void>()> retry;
  kj::Promise<void> waitUntil(uint64_t deadline) override {
    if (retry && deadline == 1001) return retry();
    return kj::NEVER_DONE;
  }
  kj::Promise<void> flush(const Commit& c) override {
    points.emplace(c.number, PublicationPoint{{db, term, c.number, 512, uint32_t(c.number)}, c.postChecksum});
    auto gate = kj::newPromiseAndFulfiller<void>();
    flushes.push_back(kj::mv(gate.fulfiller));
    return kj::mv(gate.promise);
  }
  kj::Promise<void> ensureFacet(Database database, Term epoch) override {
    KJ_REQUIRE(database == db && epoch == term);
    co_await check();
    registration = LiveFacet{db, term, binding};
  }
  kj::Promise<void> send(std::string, const Commit&, bool) override { KJ_FAIL_REQUIRE("no peers"); }
  void uploaded(std::string, const Database&, Term, uint64_t) override { KJ_FAIL_REQUIRE("no peers"); }
  PublicationHooks hooks() {
    return {[&] { return registration; }, [&](uint64_t n) {
      KJ_REQUIRE(points.contains(n), "not admitted by the owner");
      return points.at(n);
    },
      {}, {}, [&](Term epoch) -> kj::Promise<bool> {
        if (onLatest) onLatest();
        return highest && epoch == term;
      }, {}};
  }
};

struct Writer {
  std::vector<File> cuts;
  unsigned uploads = 0;
  kj::Promise<void> upload(FileKey, std::vector<File>) {
    ++uploads;
    co_return;
  }
  void firstOpen(std::span<const ListedObject>, const ReadPlan& plan) { cuts = plan.cutChain; }
};

struct Stream {
  Disk disk;
  ShardOpenings holder;
  std::unique_ptr<NodeUploadBudget> budget;
  RecoveredDatabase recovered;
  OwnerLog owner{db, record, recovered, {512, {}}, defaultPendingLimits(1000),
      disk, ltx::checksums(), *budget};
  OwnerPublication source{db, record, binding, recovered, holder, owner, disk, disk.hooks()};
  Writer writer;

  explicit Stream(uint64_t seed = 0, File answer = cut,
      std::unique_ptr<NodeUploadBudget> limit = makeNodeUploadBudget())
      : holder(shard, 4, answer.term), budget(std::move(limit)),
        recovered{seed, seed ? ltx::checksums().databaseChecksum(512, {}) : 0, 512, 0} {
    holder.answered({db, answer}, answer.term);
    if (answer.term != term) holder.partnersChanged(answer.term, term);
  }
  void open() {
    ReadPlan plan{};
    plan.cutChain = {cut};
    source.firstOpen(writer, {}, plan);
    expect(writer.cuts == plan.cutChain, "lost opener cut validator");
  }
  static CommitFrames payload(uint32_t n) {
    CommitFrames input{1000 + n, 512, std::string(24, 0)};
    input.frames[3] = input.frames[7] = char(n);
    std::mt19937 generator(n);
    for (unsigned i = 0; i < 512; ++i) input.frames.push_back(char(generator() & 255));
    return input;
  }
  kj::Promise<Confirmation> append(uint32_t n) {
    auto input = payload(n);
    auto ticket = std::get<Ticket>(owner.reserve(disk.recordBytes(input)));
    return owner.append(std::move(ticket), std::move(input), disk.now + 999);
  }
};

struct Entries {
  uint64_t format = 37;
  ObjectResponse entry{200, encodeFacet(binding, format)};
  ObjectResponse mark{404, "<Error><Code>NoSuchKey</Code></Error>"};
  std::optional<Term> request;
  bool grouped = false, stalled = false;
  unsigned pages = 0, reads = 0;

  kj::Promise<ObjectListingPage> listPage(std::string prefix, uint32_t, std::string cursor) {
    expect(prefix == facetIntentPrefix(db), "listed an unrelated object");
    ++pages;
    ObjectListingPage page;
    if (cursor.empty()) {
      page.objects.push_back({prefix + "future-extension"});
      page.nextToken = "p2";
    } else {
      expect(cursor == "p2", "wrong facet cursor");
      if (request) page.objects.push_back({key(FacetIntentKey{db, *request})});
      if (grouped) page.commonPrefixes.push_back(prefix + "partial/");
      if (stalled) page.nextToken = cursor;
    }
    return page;
  }
  kj::Promise<ObjectResponse> get(std::string path) {
    if (path == key(FacetKey{db, true})) return mark;
    expect(path == key(FacetKey{db, false}), "read another facet");
    ++reads;
    return entry;
  }
};

void verifyRegistration(kj::WaitScope& wait) {
  constexpr Term prior{WRITE_GENERATION, 2};
  for (std::string_view fault: {"parent", "name", "deleted", "late-mark", "pending", "newer", "wrong-format",
      "unavailable", "no-bucket", "grouped", "stalled", "expired", "superseded", "excluded", "ok"}) {
    Disk disk;
    Entries objects;
    ShardOpenings holder(shard, 4, prior);
    holder.answered({db, {File::CUT, 1, 1, prior}}, prior);
    holder.partnersChanged(prior, term);
    if (fault == "parent") objects.entry.bytes = encodeFacet({0, binding.name}, objects.format);
    if (fault == "name") objects.entry.bytes = encodeFacet({binding.parent, "other"}, objects.format);
    if (fault == "deleted") objects.mark = {200, ""};
    if (fault == "pending" || fault == "deleted") objects.request = prior;
    if (fault == "newer") objects.request = Term{WRITE_GENERATION, 4};
    if (fault == "excluded") objects.request = Term{WRITE_GENERATION, 1};
    if (fault == "wrong-format") objects.entry.bytes = encodeFacet(binding, objects.format + 1);
    if (fault == "unavailable") objects.entry = {503, {}};
    if (fault == "no-bucket") objects.mark.bytes = "<Error><Code>NoSuchBucket</Code></Error>";
    objects.stalled = fault == "stalled";
    objects.grouped = fault == "grouped";
    auto latest = [&](Term epoch) -> kj::Promise<bool> {
      expect(epoch == term, "verified the cut term instead of the current term");
      if (fault == "late-mark") objects.mark = {200, ""};
      if (fault == "expired") disk.live = false;
      return fault != "superseded";
    };
    RegisteredOwner owner(disk, objects, objects.format, holder, db, record, binding, latest);
    disk.registration = LiveFacet{db, term, binding};
    auto hooks = owner.bind(disk.hooks());
    expect(!hooks.registration(), "accepted a cached registration");
    reject([&] { owner.ensureFacet(db, prior).wait(wait); });
    reject([&] { owner.ensureFacet({db.object, 8}, term).wait(wait); });
    expect(!objects.pages, "read for a stale grant or sibling");
    auto result = kj::runCatchingExceptions([&] { owner.ensureFacet(db, term).wait(wait); });
    bool success = fault == "excluded" || fault == "ok";
    bool permanent = fault == "parent" || fault == "name" || fault == "deleted" || fault == "late-mark";
    expect((result == kj::none) == success && objects.pages == 2, "incorrect registration decision");
    KJ_IF_SOME(error, result) {
      expect(isFacetMismatch(error) == permanent, "wrong facet retry classification");
    }
    auto proof = hooks.registration();
    expect(bool(proof) == success, "leaked registration");
    if (proof) {
      expect(proof->database == db && proof->term == term && proof->name == binding, "foreign registration");
      holder.release();
      expect(!hooks.registration(), "proof outlived the lease");
    }
  }
}

void retryRegistration(kj::WaitScope& wait) {
  for (bool replaced: {false, true}) {
    Disk disk;
    Entries objects;
    objects.entry.status = 503;
    ShardOpenings holder(shard, 4, term);
    holder.answered({db, cut}, term);
    auto retry = kj::newPromiseAndFulfiller<void>();
    disk.retry = [&] { return kj::mv(retry.promise); };
    RegisteredOwner owner(disk, objects, objects.format, holder, db, record, binding, disk.hooks().latest);
    auto proof = owner.bind(disk.hooks()).registration;
    auto budget = makeNodeUploadBudget();
    OwnerLog log(db, record, {0, 0, 512, 0}, {512, {}}, defaultPendingLimits(1000),
        owner, ltx::checksums(), *budget);
    auto payload = Stream::payload(1);
    auto ticket = std::get<Ticket>(log.reserve(owner.recordBytes(payload)));
    auto answer = log.append(std::move(ticket), std::move(payload), 3000);
    disk.flushes.at(0)->fulfill();
    expect(!answer.poll(wait) && !proof() && objects.reads == 1 && log.unuploaded(0, 1).empty(),
        "store failure exposed a facet");
    objects.entry.status = 200;
    if (replaced) objects.entry.bytes = encodeFacet({binding.parent, "other"}, objects.format);
    retry.fulfiller->fulfill();
    if (replaced) {
      reject([&] { answer.wait(wait); });
      log.stopConfirming();
      reject([&] { (void)log.unuploaded(0, 1); });
      expect(!proof() && !log.drained(), "mismatch permitted publication");
    } else {
      expect(answer.wait(wait) == Confirmation::CONFIRMED && proof() && log.unuploaded(0, 1).size() == 1,
          "registration retry failed to expose the exact stream");
      log.uploaded(one);
      log.stopConfirming();
      expect(log.drained(), "debt remained after exact coverage");
    }
    expect(objects.reads == 2, "retry skipped or repeated a lookup");
  }
}

enum class Outcome { COMMITTED, ROLLED_BACK, RECOVERY_REQUIRED };

using Resolution = WriterRecovery::Outcome;
struct Recovery final: WriterRecovery {
  WriteCheck expected, reply;
  unsigned stops = 0, reads = 0;
  Resolution result = Resolution::UNKNOWN;
  kj::Promise<void>* stopping = nullptr;
  kj::Promise<void>* reading = nullptr;
  bool exclusive = false;
  explicit Recovery(WriteCheck check): expected(check), reply(check) {}
  kj::Promise<void> excludeWriter(WriteCheck check) override {
    ++stops;
    expect(expected == check, "stopped another writer");
    exclusive = false;
    if (stopping) co_await *std::exchange(stopping, nullptr);
    exclusive = true;
  }
  kj::Promise<Result> inspect(WriteCheck check) override {
    expect(exclusive && expected == check, "inspected before exclusion");
    ++reads;
    if (reading) co_await *std::exchange(reading, nullptr);
    co_return Result{reply, result};
  }
};

void writerSocket(kj::WaitScope& wait, SizeHistory& history, ObjectSize& sizes, GrowthAccount& growth,
    Stream& stream) {
  using namespace admission;
  auto encoder = ltxBlockEncoder(ltx::codec().outputFormat(), DEFAULT_ENCODED_SMALL_LOG_LIMIT);
  WriteCheck late;
  for (std::string_view mode: {"before", "after", "rollback", "refused", "revoked", "unknown",
      "changed", "foreign", "repeat", "early", "truncated", "version", "alarm", "flag", "absent"}) {
    OwnerWrites ledger(history, sizes, growth, stream.owner, PublicationPolicy(encoder),
        [](uint64_t frames) { return frames + 64; });
    bool current = mode != "refused";
    auto pipe = kj::newTwoWayPipe();
    auto server = serveWriterAdmission(*pipe.ends[0], ledger, db, [&] { return current; }).eagerlyEvaluate(nullptr);
    auto& client = *pipe.ends[1];
    KernelWrite offer{db, {29, 1}, 512, 0, 1, 1, 1};
    auto send = [&](Action action, bool shortWrite = false) {
      auto packet = encode(action, offer);
      if (mode == "version") ++packet[0];
      constexpr size_t alarmFlag = 3 + 16 + 6 * 4;
      if (mode == "flag") packet[alarmFlag] = 2;
      if (mode == "absent") packet[alarmFlag + 1] = 1;
      client.write(kj::arrayPtr(packet.data(), packet.size() - shortWrite)).wait(wait);
    };
    auto exchange = [&](Action action, Answer expected = Answer::ACCEPT) {
      send(action);
      Packet reply{};
      auto n = client.tryRead(reply.data(), reply.size(), reply.size()).wait(wait);
      auto original = encode(action, offer);
      original[2] = static_cast<kj::byte>(expected);
      expect(n == reply.size() && reply == original, "unbound admission response");
    };
    auto rejected = [&] {
      expect(server.poll(wait), "invalid packet received an answer");
      reject([&] { server.wait(wait); });
    };
    if (mode == "alarm") {
      offer.alarmDueUnixMs = 0;
      exchange(Action::PROPOSE, Answer::REFUSED);
      expect(ledger.empty() && !stream.owner.pending().bytes, "admitted a facet alarm on the socket");
      client.shutdownWrite();
      server.wait(wait);
      continue;
    }
    if (mode == "version" || mode == "truncated" || mode == "foreign" || mode == "flag" || mode == "absent") {
      if (mode == "foreign") ++offer.database.number;
      send(Action::PROPOSE, mode == "truncated");
      client.shutdownWrite();
      rejected();
      expect(ledger.empty() && !stream.owner.pending().bytes, "invalid packet reserved capacity");
      continue;
    }
    exchange(Action::PROPOSE, current ? Answer::ACCEPT : Answer::REFUSED);
    if (mode == "early" || mode == "changed") {
      if (mode == "changed") ++offer.finalPageCount;
      send(mode == "early" ? Action::COMMITTED : Action::LIVE);
      rejected();
    } else {
      if (mode == "revoked") current = false;
      if (mode != "before" && mode != "refused") exchange(Action::LIVE, current ? Answer::ACCEPT : Answer::REFUSED);
      if (mode == "repeat") {
        send(Action::LIVE);
        rejected();
      } else {
        if (mode == "unknown") exchange(Action::RECOVERY_REQUIRED);
        if (mode == "rollback" || mode == "revoked") exchange(Action::ROLLED_BACK);
        client.shutdownWrite();
        server.wait(wait);
      }
    }
    if (mode == "after" || mode == "unknown" || mode == "repeat") {
      auto check = ledger.interrupted();
      expect(ledger.fenced() && check && check->offer.attempt == offer.attempt &&
          check->offer.database == offer.database && check->term == term && check->before == 0 &&
          check->offer.firstFrame == 1 && check->offer.frameCount == 1 &&
          growth.reservedObjectBytes(db.object) == 512 && stream.owner.pending().bytes == 600,
          "lost possible publication after LIVE");
      Recovery recovery(check);
      auto run = [&](WriteCheck receipt) { return ledger.reconcile(receipt, recovery).wait(wait); };
      recovery.result = Resolution::EXCLUDED;
      if (late) {
        expect(late != check && late->offer.attempt == check->offer.attempt,
            "did not reuse the attempt number on a new socket");
        reject([&] { run(late); });
        expect(!recovery.stops, "accepted another connection's attempt");
        recovery.reply = late;
        reject([&] { run(check); });
        recovery.reply = check;
      }
      expect(ledger.interrupted() == check && run(check) == Resolution::EXCLUDED &&
          !ledger.interrupted(), "did not reconcile the original admission once");
      reject([&] { run(check); });
      late = check;
    }
    expect(ledger.empty() && !stream.owner.pending().bytes && !growth.reservedObjectBytes(db.object) &&
        history.current().through == 0, "wrong interrupted admission accounting");
  }
}

void kernelWrites(kj::WaitScope& wait) {
  Stream s;
  s.open();
  Database root{db.object, 0};
  SizeHistory sibling({root, term, 2, 1, 512, 1});
  SizeHistory history({db, term, 1, 0, 512, 0});
  GrowthAccount growth({.objectBytes = 512});
  growth.bindNamespace(db.object.namespaceId, "tenant");
  bool authorized = true;
  ObjectSizeHooks hooks;
  hooks.current = [&](auto&, auto, auto) { return authorized; };
  hooks.facets = [](Object) -> kj::Promise<std::vector<Database>> { return std::vector{db}; };
  hooks.local = [&](auto&) { return std::vector{sibling.current(), history.current()}; };
  hooks.coldVersion = [&](auto& id) { return growth.coldVersion(id); };
  hooks.install = [&](const auto& object, auto, auto, auto charges) {
    growth.loadVerifiedObject(object, {{0, charges.at(0).currentBytes},
        {db.number, charges.at(db.number).currentBytes}});
  };
  hooks.update = [&](const Database& id, DatabaseCharge c) {
    return growth.databaseBytes(id) == c.currentBytes;
  };
  ObjectSize sizes(db.object, term, "tenant", std::move(hooks));
  auto encoder = ltxBlockEncoder(ltx::codec().outputFormat(), DEFAULT_ENCODED_SMALL_LOG_LIMIT);
  OwnerWrites writes(history, sizes, growth, s.owner, PublicationPolicy(encoder),
      [](uint64_t frames) { return frames + 64; });
  KernelWrite offer{db, {19, 1}, 512, 0, 1, 1, 1};
  auto next = [&]() { ++offer.attempt.sequence; return writes.propose(offer); };
  auto setter = offer;
  setter.alarmDueUnixMs = 0;
  expect(writes.propose(setter) == Refusal::TERM_INACTIVE && writes.empty(), "facet reserved an alarm");
  expect(writes.propose(offer) == Refusal::OBJECT_SIZE, "grew before complete verification");
  {
    OwnerWrites fresh(history, sizes, growth, s.owner, PublicationPolicy(encoder),
        [](uint64_t frames) { return frames + 64; }, OwnerWrites::Image::NEW_SQLITE_FILE);
    auto first = offer;
    auto tryFirst = [&] { ++first.attempt.sequence; return fresh.propose(first); };
    first.previousPageCount = 2;
    expect(tryFirst() == Refusal::RECORD_SIZE, "admitted an unexplained prior image");
    first.previousPageCount = 1;
    first.firstFrame = 2;
    expect(tryFirst() == Refusal::RECORD_SIZE, "mistook a WAL suffix for initialization");
    first.firstFrame = 1;
    first.finalPageCount = 2;
    expect(tryFirst() == Refusal::RECORD_SIZE, "first WAL cannot cover the image");
    first.finalPageCount = 1;
    expect(tryFirst() == Refusal::OBJECT_SIZE, "bootstrap header skipped the growth check");
  }
  sizes.prepare().wait(wait);
  expect(next() == Refusal::OBJECT_SIZE, "ignored root");
  auto shrink = growth.holdFinalBytes(root, 0);
  std::get<std::unique_ptr<GrowthHold>>(shrink)->commit();
  SizeHistory::Change drop(sibling, 512, 0);
  drop.commit();
  sizes.sizeChanged(sibling);
  expect(growth.objectBytes(db.object) == 0 && sizes.siblingReserve(root) == 0 &&
      sizes.siblingReserve(db) == 512 && next() == Refusal::OBJECT_SIZE,
      "lent a still recoverable page to a sibling");
  expect(sibling.confirmed(root, term, 2), "missing shrink proof");
  sizes.sizeChanged(sibling);
  writerSocket(wait, history, sizes, growth, s);
  {
    // A failed WAL write plus failed cleanup holds growth and the same
    // owner reservation across teardown, even without a reply to SQLite.
    OwnerWrites interrupted(history, sizes, growth, s.owner, PublicationPolicy(encoder),
        [](uint64_t bytes) { return bytes + 64; });
    KernelWrite growthAttempt{db, {17, 1}, 512, 0, 1, 1, 1};
    expect(!interrupted.propose(growthAttempt) &&
        interrupted.settle(growthAttempt.attempt, Outcome::RECOVERY_REQUIRED),
        "failed to retain interrupted growth");
    auto check = interrupted.interrupted();
    Recovery recovery(check);
    auto run = [&] { return interrupted.reconcile(check, recovery); };
    auto retained = [&] {
      expect(check && check == interrupted.interrupted() && interrupted.fenced() &&
          !interrupted.committedBytes() && !history.current().through &&
          growth.reservedObjectBytes(db.object) == 512 && s.owner.pending().bytes == 600,
          "released uncertain growth");
    };
    retained();
    {
      auto stop = kj::newPromiseAndFulfiller<void>();
      recovery.stopping = &stop.promise;
      auto pending = run();
      expect(!pending.poll(wait) && recovery.stops == 1 && !recovery.reads, "inspected a live writer");
      reject([&] { run().wait(wait); });
      retained();
      stop.fulfiller->reject(KJ_EXCEPTION(FAILED, "lost exclusion"));
      reject([&] { pending.wait(wait); });
      expect(!recovery.reads, "inspected after failed exclusion");
    }
    {
      auto gate = kj::newPromiseAndFulfiller<void>();
      recovery.reading = &gate.promise;
      recovery.result = Resolution::ADOPTED;
      {
        auto pending = run();
        expect(!pending.poll(wait) && recovery.reads == 1, "missing exclusive inspection");
        reject([&] { run().wait(wait); });
        retained();
      }
      gate.fulfiller->fulfill();
    }
    retained();
    recovery.result = Resolution::UNKNOWN;
    expect(run().wait(wait) == Resolution::UNKNOWN, "resolved unknown evidence");
    retained();
    recovery.result = Resolution::EXCLUDED;
    expect(run().wait(wait) == Resolution::EXCLUDED && !interrupted.interrupted() &&
        !growth.reservedObjectBytes(db.object) && !s.owner.pending().bytes,
        "did not return absent growth");
    reject([&] { run().wait(wait); });
  }
  expect(!next() && writes.live(offer.attempt) && growth.reservedObjectBytes(db.object) == 512,
      "missing admission holds");
  auto canceled = offer.attempt;
  authorized = false;
  expect(!writes.live(canceled), "kept a revoked grant");
  authorized = true;
  expect(writes.settle(canceled, Outcome::ROLLED_BACK) && writes.empty() &&
      !growth.reservedObjectBytes(db.object) && !s.owner.pending().bytes,
      "failed rollback");
  expect(writes.propose(offer) == Refusal::TERM_INACTIVE, "reused a canceled attempt");
  ++offer.previousPageCount;
  expect(next() == Refusal::RECORD_SIZE, "wrong previous size");
  --offer.previousPageCount;
  auto foreign = offer;
  ++foreign.database.number;
  ++foreign.attempt.sequence;
  expect(writes.propose(foreign) == Refusal::TERM_INACTIVE, "foreign database");
  foreign.database = db;
  ++foreign.attempt.open;
  expect(writes.propose(foreign) == Refusal::TERM_INACTIVE, "foreign SQLite open");
  OwnerWrites incompatible(history, sizes, growth, s.owner,
      PublicationPolicy(ltxBlockEncoder(32)), [](uint64_t bytes) { return bytes + 64; });
  expect(incompatible.propose(offer) == Refusal::RECORD_SIZE, "mismatched publication policy");
  expect(!next() && !writes.settle(canceled, Outcome::ROLLED_BACK), "stale decision");
  expect(!writes.live(canceled), "canceled check authorized a new attempt");
  expect(next() == Refusal::TERM_INACTIVE, "replaced a pending reservation");
  --offer.attempt.sequence;
  auto accepted = offer.attempt;
  expect(!writes.settle({20, accepted.sequence}, Outcome::COMMITTED) &&
      writes.settle(accepted, Outcome::COMMITTED) && !writes.settle(accepted, Outcome::ROLLED_BACK),
      "wrong attempt settled");
  expect(history.current().through == 1 && growth.objectBytes(db.object) == 512 &&
      growth.reservedObjectBytes(db.object) == 0, "missing local settlement");
  expect(!writes.interrupted(), "committed write requested a second settlement");
  auto data = s.payload(1);
  reject([&] { writes.take(canceled, 1, 512, data.frames); });
  reject([&] { writes.take(accepted, 2, 512, data.frames); });
  reject([&] { writes.take(accepted, 1, 1024, data.frames); });
  reject([&] { writes.take(accepted, 1, 512, data.frames.substr(1)); });
  reject([&] { writes.take(accepted, 1, 512, s.payload(2).frames); });
  auto batch = writes.deliveries(1, 1, 1, 512, data.frames);
  expect(batch.size() == 1 && batch.front().offer.attempt == accepted && batch.front().unixMs > 0 &&
      writes.committedBytes() == data.frames.size(),
      "missing committed prefix");
  reject([&] { writes.deliveries(1, 2, 2, 512, data.frames + data.frames); });
  reject([&] { writes.deliveries(1, 1, 1, 512, s.payload(2).frames); });
  reject([&] { writes.deliveries(2, 1, 1, 512, data.frames); });
  auto ticket = writes.take(accepted, 1, 512, data.frames);
  auto confirmation = s.owner.append(std::move(ticket), std::move(data), 1000);
  expect(!confirmation.poll(wait) && writes.empty(), "premature confirmation");
  s.disk.flushes.at(0)->fulfill();
  expect(confirmation.wait(wait) == Confirmation::CONFIRMED && s.disk.points.contains(1),
      "owner did not accept original ticket");
  s.source.published(one);

  sizes.deleting(Database{db.object, 44});
  expect(sizes.current(db, term) && !sizes.prepared(db), "blocked unrelated flat writes");
  for (bool survived: {false, true}) {
    OwnerWrites uncertain(history, sizes, growth, s.owner, PublicationPolicy(encoder),
        [](uint64_t bytes) { return bytes + 64; });
    auto id = WriteAttempt{survived ? 22u : 21u, 1};
    auto proposal = KernelWrite{db, id, 512, 1, 1, 2, 1};
    expect(!uncertain.propose(proposal) && uncertain.live(id), "missing WAL reservation");
    expect(uncertain.settle(id, Outcome::RECOVERY_REQUIRED) && uncertain.fenced() &&
        !uncertain.settle(id, Outcome::ROLLED_BACK) && !uncertain.live(id), "reused uncertain WAL");
    ++proposal.attempt.sequence;
    auto check = uncertain.interrupted();
    Recovery recovery(check);
    auto run = [&] { return uncertain.reconcile(check, recovery).wait(wait); };
    expect(check && check->before == 1 && check->term == term && check->offer.attempt == id &&
        uncertain.propose(proposal) == Refusal::TERM_INACTIVE && run() == Resolution::UNKNOWN &&
        s.owner.pending().bytes == 600 && history.current().through == 1, "lost uncertain hold");
    auto bytes = s.payload(1);
    reject([&] { uncertain.take(id, 2, 512, bytes.frames); });
    recovery.result = survived ? Resolution::ADOPTED : Resolution::EXCLUDED;
    expect(run() == recovery.result && !uncertain.interrupted() && uncertain.fenced() &&
        !uncertain.settle(id, Outcome::COMMITTED) &&
        uncertain.propose(proposal) == Refusal::TERM_INACTIVE, "kernel recovery was repeatable");
    reject([&] { run(); });
    if (survived) {
      auto recovered = uncertain.take(id, 2, 512, bytes.frames);
      auto reply = s.owner.append(std::move(recovered), std::move(bytes), 1000);
      s.disk.flushes.at(1)->fulfill();
      expect(reply.wait(wait) == Confirmation::CONFIRMED, "lost surviving WAL write");
      s.source.published(two);
    }
    expect(uncertain.empty() && !s.owner.pending().bytes &&
        history.current().through == (survived ? 2 : 1), "wrong settled WAL position");
  }
  sizes.deleting(db);
  expect(!sizes.current(db, term), "permitted a deleted database to keep writing");
}

void reopen() {
  Stream s(8, {File::CUT, 9, 9, term});
  // An already uploaded history has no old owner records. Rechecking
  // the live registration must still gate idle merge and snapshot.
  ReadPlan plan{};
  auto open = [&] { s.source.firstOpen(s.writer, {}, plan); };
  plan.through = 8;
  reject(open);
  plan.cutChain = {cut};
  reject(open);
  plan.cutChain = {{File::CUT, 9, 9, term}};
  plan.through = 7;
  reject(open);
  plan.through = 8;
  open();
  reject(open);
  auto ready = [&] { return s.source.prefixInBucket(db, term, 8); };
  expect(!ready(), "reopen skipped registration");
  reject([&] { s.source.snapshot(db, {}); });
  for (auto proof: {LiveFacet{{db.object, 8}, term, binding}, LiveFacet{db, {1, 2}, binding},
                    LiveFacet{db, term, {1, binding.name}}, LiveFacet{db, term, {binding.parent, "other"}}}) {
    s.disk.registration = proof;
    expect(!ready(), "another facet or term supplied registration");
  }
  s.disk.registration = LiveFacet{db, term, binding};
  expect(ready() && !s.source.prefixInBucket(db, term, 9), "wrong recovered prefix");
  s.holder.release();
  expect(!s.source.leaseValid(term) && !ready(), "released owner still publishing");
}

void survivingCut() {
  Term first{WRITE_GENERATION, 1}, prior{WRITE_GENERATION, 2};
  Stream s(8, {File::CUT, 4, 4, prior, first});
  ReadPlan plan{};
  plan.through = 8;
  plan.snapshot = File{File::SNAPSHOT, 1, 8, prior};
  plan.cutChain = {{File::CUT, 5, 5, prior, first}};
  reject([&] { s.source.firstOpen(s.writer, {}, plan); });
  // A pruned cut does not transfer its authority to the older visible head.
  plan.cutChain = {{File::CUT, 1, 1, first}};
  s.source.firstOpen(s.writer, {}, plan);
  expect(s.source.cutAnswered(db, term) && s.source.cutAnswered(db, prior) &&
      !s.source.cutAnswered(db, first), "replaced the answered cut with the visible head");
}

void released(kj::WaitScope& wait) {
  Stream s;
  s.open();
  auto gate = kj::newPromiseAndFulfiller<void>();
  s.disk.check = [&] { return kj::mv(gate.promise); };
  auto a = s.append(1);
  auto b = s.append(2);
  unsigned visits = 0;
  auto read = [&](FileKey file) { s.source.commits(file, [&](const Commit&) { ++visits; }); };
  s.disk.flushes.at(0)->fulfill();
  expect(!a.poll(wait) && !s.source.prefixInBucket(db, term, 0), "early registration");
  reject([&] { read(one); });
  gate.fulfiller->fulfill();
  expect(a.wait(wait) == Confirmation::CONFIRMED, "registered flush not confirmed");
  read(one);
  reject([&] { s.source.published(two); });
  reject([&] { s.source.published({db, {File::SMALL_LOG, 1, 2, term}}); });
  expect(visits == 1 && !b.poll(wait), "exposed an outstanding flush");
  s.disk.flushes.at(1)->fulfill();
  expect(b.wait(wait) == Confirmation::CONFIRMED, "missing local commit");
  s.disk.registration.reset();
  reject([&] { read(one); });
  s.disk.registration = LiveFacet{db, term, binding};
  s.source.published(one);
  s.source.published(one);
  expect(s.source.chainPageSize(db, 1) == 512 &&
      s.source.chainChecksum(db, 1) == s.disk.points.at(1).checksum &&
      s.owner.unuploaded(0, 2).size() == 1, "lost metadata after retiring the first record");
  ++s.disk.points.at(1).image.term.number;
  reject([&] { s.source.chainPageSize(db, 1); });
  s.owner.stopConfirming();
  s.disk.live = false;
  reject([&] { s.source.published(two); });
  s.disk.live = true;
  expect(!s.owner.drained(), "late receipt crossed the lease");
  // The completed listing supplies the exact second file after a lost PUT.
  s.source.published(two);
  expect(s.owner.drained() && s.source.prefixInBucket(db, term, 2), "listing did not release owner debt");
}

void listedSnapshot(kj::WaitScope& wait) {
  // Two records fit exactly. A sibling may borrow only the capacity
  // whose frames have actually left the owner's tail.
  constexpr uint64_t bytes = 24 + 512 + 64;
  Stream s(0, cut, makeNodeUploadBudget(2 * bytes));
  s.open();
  const Database sibling{db.object, 0};
  auto room = [&](uint64_t n) { return bool(s.budget->reserve(sibling, term, n)); };
  auto first = s.append(1);
  auto second = s.append(2);
  s.disk.flushes.at(0)->fulfill();
  expect(first.wait(wait) == Confirmation::CONFIRMED && !room(1), "wrong initial charge");
  FileKey answer{db, {File::SNAPSHOT, 1, 2, term}};
  reject([&] { s.source.published({db, {File::SNAPSHOT, 1, 3, term}}); });
  ++s.disk.points.at(2).image.term.number;
  reject([&] { s.source.published(answer); });
  --s.disk.points.at(2).image.term.number;
  s.disk.registration.reset();
  reject([&] { s.source.published(answer); });
  s.disk.registration = LiveFacet{db, term, binding};
  expect(!room(1) && !s.source.prefixInBucket(db, term, 1), "accepted unproved snapshot");
  s.source.published(answer);
  s.source.published(answer);
  expect(s.source.prefixInBucket(db, term, 2) && !second.poll(wait) &&
      room(bytes) && !room(bytes + 1), "lost coverage or refunded the pending flush");
  s.disk.flushes.at(1)->fulfill();
  expect(second.wait(wait) == Confirmation::CONFIRMED && room(2 * bytes) &&
      s.owner.unuploaded(0, 2).empty(), "snapshot did not settle the late flush");
  s.owner.stopConfirming();
  expect(s.owner.drained(), "snapshot left a live obligation");
}

struct Answers {
  std::vector<FileKey> sent;
  kj::PromiseFulfillerPair<void> first = kj::newPromiseAndFulfiller<void>();
  kj::PromiseFulfillerPair<void> second = kj::newPromiseAndFulfiller<void>();
  kj::Promise<void> create(FileKey file) {
    sent.push_back(file);
    return sent.size() == 1 ? kj::mv(first.promise) : kj::mv(second.promise);
  }
};

struct ConditionalStore: UploadStore {
  Answers& answers;
  explicit ConditionalStore(Answers& answers): answers(answers) {}
  uint64_t secondSize = 0;
  unsigned probes = 0;

  kj::Promise<CreateResult> createSmallLog(FileKey file, std::string bytes) override {
    expect(bytes.size() <= 696, "conditional request exceeded the old limit");
    auto decoded = ltx::codec().read(bytes.size(), [&](uint64_t offset, uint64_t size) {
      return bytes.substr(offset, size);
    }, [](uint32_t, std::string_view) {});
    expect(decoded.header.first == file.file.start && decoded.header.last == file.file.end,
        "wrong LTX range in split upload");
    if (file == two) secondSize = bytes.size();
    co_await answers.create(file);
    co_return CreateResult{true, 200};
  }
  kj::Promise<ObjectListingPage> list(Database, std::string) override { KJ_UNREACHABLE; }
  kj::Promise<std::optional<ListedObject>> probe(FileKey file) override {
    expect(file == two && secondSize && probes == 0, "unexpected split retry");
    ++probes;
    return std::optional<ListedObject>{{key(file), 1, "second", secondSize}};
  }
  kj::Promise<std::optional<ListedObject>> replacement(FileKey) override { KJ_UNREACHABLE; }
  kj::Promise<std::string> range(FileKey, uint64_t, uint64_t, std::string) override { KJ_UNREACHABLE; }
  kj::Promise<std::string> begin(FileKey) override { KJ_UNREACHABLE; }
  kj::Promise<std::string> part(FileKey, std::string, uint32_t, std::string) override { KJ_UNREACHABLE; }
  kj::Promise<void> complete(FileKey, std::string, std::vector<std::string> etags) override { KJ_UNREACHABLE; }
  kj::Promise<bool> abort(FileKey, std::string) override { KJ_UNREACHABLE; }
  kj::Promise<MultipartCandidates> multipart(Database, std::string,
      std::string) override { KJ_UNREACHABLE; }
  kj::Promise<void> remove(FileKey) override { KJ_UNREACHABLE; }
  kj::Promise<CreateResult> markFacetIntent(FacetIntentKey) override { KJ_UNREACHABLE; }
  kj::Promise<bool> facetIntentPresent(FacetIntentKey) override { KJ_UNREACHABLE; }
  kj::Promise<void> removeFacetIntent(FacetIntentKey) override { KJ_UNREACHABLE; }
  kj::Promise<CreateResult> markFacetDeleted(FacetKey) override { KJ_UNREACHABLE; }
  kj::Promise<bool> facetDeleted(FacetKey) override { KJ_UNREACHABLE; }
  kj::Promise<void> removeFacetObject(Database, std::string) override { KJ_UNREACHABLE; }
};

struct LiveStore final: ConditionalStore {
  using ConditionalStore::ConditionalStore;
  std::map<std::string, std::string> files{{key(FileKey{db, cut}), "cut"}};
  unsigned scans = 0;
  uint64_t date = 2000;
  std::string staged;
  std::function<void(FileKey)> onPart;
  std::vector<MultipartCandidate> abandoned;
  std::vector<std::string> aborted;

  kj::Promise<CreateResult> createSmallLog(FileKey file, std::string bytes) override {
    auto created = co_await ConditionalStore::createSmallLog(file, bytes);
    expect(files.emplace(key(file), std::move(bytes)).second, "replayed live small log");
    co_return created;
  }
  kj::Promise<ObjectListingPage> list(Database scope, std::string cursor) override {
    expect(scope == db && cursor.empty(), "wrong maintenance prefix");
    ++scans;
    ObjectListingPage page;
    for (auto& [path, body]: files) page.objects.push_back({path, 1000, "\"v\"", body.size(), date});
    co_return page;
  }
  kj::Promise<std::optional<ListedObject>> probe(FileKey file) override {
    auto path = key(file);
    if (!files.contains(path)) co_return std::nullopt;
    co_return ListedObject{path, 1000, "\"v\"", files.at(path).size(), date};
  }
  kj::Promise<std::optional<ListedObject>> replacement(FileKey file) override {
    return probe(file);
  }
  kj::Promise<std::string> range(FileKey file, uint64_t start, uint64_t size, std::string tag) override {
    expect(tag == "\"v\"", "unpinned merge");
    co_return files.at(key(file)).substr(start, size);
  }
  kj::Promise<std::string> begin(FileKey file) override {
    expect(!files.contains(key(file)) && staged.empty(), "overlapping compaction");
    co_return std::string("active");
  }
  kj::Promise<std::string> part(FileKey file, std::string id, uint32_t n, std::string body) override {
    expect(n == 1 && id == "active", "unknown part");
    if (onPart) onPart(file);
    staged = std::move(body);
    co_return std::string("etag");
  }
  kj::Promise<void> complete(FileKey file, std::string id, std::vector<std::string> tags) override {
    expect(id == "active" && tags == std::vector<std::string>{"etag"} &&
        files.emplace(key(file), std::exchange(staged, {})).second, "wrong completed upload");
    co_return;
  }
  kj::Promise<void> remove(FileKey file) override {
    expect(files.erase(key(file)) == 1, "wrong replacement victim");
    co_return;
  }
  kj::Promise<MultipartCandidates> multipart(Database scope, std::string name, std::string id) override {
    expect(scope == db && name.empty() && id.empty(), "unrelated multipart lookup");
    co_return MultipartCandidates{abandoned, {}, {}};
  }
  kj::Promise<bool> abort(FileKey file, std::string id) override {
    aborted.push_back(id);
    co_return true;
  }
};

constexpr UploadPolicy livePolicy{30000, 64, 32u << 20, 4u << 20, 300000, 0, 696};

void liveUploads(kj::WaitScope& wait) {
  constexpr uint64_t bytes = 24 + 512 + 64;
  Stream s(0, cut, makeNodeUploadBudget(2 * bytes));
  Answers answers;
  LiveStore store(answers);
  Uploader writer(db, term, livePolicy, store, s.source, ltx::codec(), bucketReadRules(), ltx::checksums());
  ReadPlan plan{};
  plan.cutChain = {cut};
  s.source.firstOpen(writer, {}, plan);
  kj::TimerImpl timer{kj::origin<kj::TimePoint>()};
  unsigned errors = 0;
  OwnerMaintenance task(s.source, writer, livePolicy, [] { return kj::READY_NOW; });
  task.start(timer, [&](kj::Exception&& e) { ++errors; KJ_LOG(ERROR, e); });
  auto advance = [&](unsigned ms) {
    s.disk.now += ms;
    timer.advanceTo(timer.now() + ms * kj::MILLISECONDS);
    wait.poll();
  };
  auto room = [&](uint64_t n) { return bool(s.budget->reserve({db.object, 0}, term, n)); };
  auto first = s.append(1);
  s.disk.flushes[0]->fulfill();
  expect(first.wait(wait) == Confirmation::CONFIRMED && !room(bytes + 1), "missing first charge");
  advance(29999);
  expect(answers.sent.empty(), "early timer");
  auto second = s.append(2);
  expect(!second.poll(wait) && !room(1), "missing pending owner debt");
  // This term check costs 5 ms. The next one is immediate.
  s.disk.onLatest = [&] { s.disk.now += 5; };
  advance(1);
  s.disk.onLatest = {};
  timer.advanceTo(timer.now() + 5 * kj::MILLISECONDS);
  expect(answers.sent == std::vector{one} && !room(1), "missed interval or premature refund");
  bool explicitTurn = false;
  auto pending = task.exclusive([&] { explicitTurn = true; return kj::READY_NOW; });
  expect(!pending.poll(wait) && !explicitTurn, "overlapping explicit publication");
  answers.first.fulfiller->fulfill();
  pending.wait(wait);
  expect(explicitTurn && room(bytes) && !room(bytes + 1) && !errors && store.scans == 1,
      "timer did not return just the published prefix to a sibling");
  s.disk.flushes[1]->fulfill();
  expect(second.wait(wait) == Confirmation::CONFIRMED, "live stream stopped confirming");
  advance(29995);
  expect(answers.sent == std::vector{one, two}, "lost next interval");
  task.stop();
  auto joined = task.join();
  advance(60000);
  expect(!joined.poll(wait) && !task.settled() && !room(bytes + 1), "join passed outstanding PUT");
  answers.second.fulfiller->fulfill();
  joined.wait(wait);
  expect(!errors && room(2 * bytes) && task.settled() && timer.nextEvent() == kj::none &&
      std::holds_alternative<Ticket>(s.owner.reserve(bytes)), "lost live upload or stopped admission");
}

// A logical clear can retain a schema page. Model that ordinary WAL
// rewrite, followed by another commit while a pinned read is being
// prepared. The read's actual page count and position decide eligibility.
void clearThenWrite(kj::WaitScope& wait) {
  enum Case { UNAVAILABLE, PARTIAL, GROW, ADVANCE };
  for (auto mode: {UNAVAILABLE, PARTIAL, GROW, ADVANCE}) {
    Stream s;
    Answers answers;
    LiveStore store(answers);
    auto policy = livePolicy;
    policy.snapshotFloorBytes = 1;
    policy.retentionMs = 10000;
    auto hooks = s.disk.hooks();
    auto pin = kj::newPromiseAndFulfiller<void>();
    bool requested = false;
    auto cleared = Stream::payload(1);
    cleared.frames[24] ^= 1;
    auto later = Stream::payload(mode == GROW ? 2 : 1);
    hooks.prepareSnapshot = [&](uint64_t position) -> kj::Promise<UploadSource::Snapshot> {
      expect(position == 2 && !requested, "wrong planned snapshot");
      requested = true;
      co_await pin.promise;
      if (mode == UNAVAILABLE) co_return UploadSource::Snapshot{};
      co_return [&](const UploadSource::Visit& visit) {
        visit({3, 0, 512, mode == GROW ? 2u : 1u, 1, 3, 0, 1003}, [&](const ltx::Page& emit) {
          if (mode == PARTIAL) return;
          if (mode == GROW) emit(1, std::string_view(cleared.frames).substr(24));
          emit(mode == GROW ? 2 : 1, std::string_view(later.frames).substr(24));
        });
      };
    };
    OwnerPublication source(db, record, binding, s.recovered, s.holder, s.owner, s.disk, hooks);
    Uploader writer(db, term, policy, store, source, ltx::codec(), bucketReadRules(), ltx::checksums());
    ReadPlan plan{};
    plan.cutChain = {cut};
    source.firstOpen(writer, {}, plan);
    auto append = [&](CommitFrames frames, uint32_t count) {
      auto ticket = std::get<Ticket>(s.owner.reserve(s.disk.recordBytes(frames)));
      auto answer = s.owner.append(std::move(ticket), std::move(frames), s.disk.now + 999);
      s.disk.points.rbegin()->second.image.pageCount = count;
      s.disk.flushes.back()->fulfill();
      expect(answer.wait(wait) == Confirmation::CONFIRMED, "ordinary clear/write did not commit");
    };
    append(Stream::payload(1), 1);
    append(cleared, 1);
    kj::TimerImpl timer{kj::origin<kj::TimePoint>()};
    unsigned errors = 0;
    OwnerMaintenance task(source, writer, policy, [] { return kj::READY_NOW; });
    task.start(timer, [&](kj::Exception&&) { ++errors; });
    auto advance = [&] {
      s.disk.now += 30000;
      timer.advanceTo(timer.now() + 30 * kj::SECONDS);
      wait.poll();
    };
    answers.first.fulfiller->fulfill();
    advance();
    FileKey prior{db, {File::SMALL_LOG, 1, 2, term}};
    expect(requested && !errors && store.files.contains(key(prior)), "clear bypassed ordinary upload");
    append(later, mode == GROW ? 2 : 1);
    if (mode == ADVANCE) {
      answers.second.fulfiller->fulfill();
      advance();
      expect(source.prefixInBucket(db, term, 3) && answers.sent.size() == 2,
          "snapshot blocked the next log");
    }
    pin.fulfiller->fulfill();
    wait.poll();
    task.stop();
    task.join().wait(wait);
    FileKey snapshot{db, {File::SNAPSHOT, 1, 3, term}};
    expect(errors == (mode == PARTIAL) && store.files.contains(key(prior)) &&
        store.files.contains(key(snapshot)) == (mode == ADVANCE), "unverified or incorrectly sized snapshot");
    if (mode != ADVANCE) {
      expect(store.files.size() == 2 && !source.prefixInBucket(db, term, 3),
          "failed image supplied coverage or removed history");
    }
  }
}

void idleCleanup(kj::WaitScope& wait) {
  Stream s;
  Answers answers;
  LiveStore store(answers);
  FileKey merged{db, {File::MERGED_LOG, 1, 1, term}};
  auto hooks = s.disk.hooks();
  hooks.abandoned = [&](const MultipartCandidate& item) {
    return item.key == merged && item.id == "old" && item.initiatedUnixMs == 1;
  };
  store.abandoned = {{merged, "old", 1}, {merged, "unknown", 1}};
  expect(!s.source.abandoned(store.abandoned[0]), "missing evidence authorized expiry");
  auto policy = livePolicy;
  policy.idleMs = 60000;
  policy.retentionMs = 10000;
  OwnerPublication source(db, record, binding, s.recovered, s.holder, s.owner, s.disk, hooks);
  Uploader writer(db, term, policy, store, source, ltx::codec(), bucketReadRules(), ltx::checksums());
  ReadPlan plan{};
  plan.cutChain = {cut};
  source.firstOpen(writer, {}, plan);
  kj::TimerImpl timer{kj::origin<kj::TimePoint>()};
  OwnerMaintenance task(source, writer, policy, [] { return kj::READY_NOW; });
  bool active = false;
  store.onPart = [&](FileKey file) {
    active = file == merged && task.active({file, "active", 0}) && !task.active({file, "other", 0});
  };
  unsigned errors = 0;
  task.start(timer, [&](kj::Exception&& e) { ++errors; KJ_LOG(ERROR, e); });
  auto tick = [&] {
    s.disk.now += 30000;
    timer.advanceTo(timer.now() + 30 * kj::SECONDS);
    wait.poll();
  };
  auto answer = s.append(1);
  s.disk.flushes.front()->fulfill();
  expect(answer.wait(wait) == Confirmation::CONFIRMED, "missing live write");
  answers.first.fulfiller->fulfill();
  tick();
  expect(!active && store.files.contains(key(one)), "early merge");
  tick();
  expect(active && !task.active({merged, "active", 0}) && store.files.contains(key(merged)) &&
      store.files.contains(key(one)) && store.aborted == std::vector<std::string>{"old"},
      "idle compaction, retention or multipart proof missing");
  store.abandoned.clear();
  store.date = 15000;
  tick();
  tick();
  task.stop();
  task.join().wait(wait);
  expect(!errors && !store.files.contains(key(one)) && store.files.contains(key(merged)) &&
      store.files.contains(key(FileKey{db, cut})), "idle sweep lost the replay chain");
}

void switchWriter(Stream& s, Uploader& writer, Answers& store, kj::WaitScope& wait) {
  ReadPlan plan{};
  plan.cutChain = {cut};
  s.source.firstOpen(writer, {}, plan);
  auto a = s.append(1);
  auto b = s.append(2);
  s.disk.flushes.at(0)->fulfill();
  expect(a.wait(wait) == Confirmation::CONFIRMED && !b.poll(wait), "missing outstanding flush");
  auto settled = kj::newPromiseAndFulfiller<void>();
  auto journal = kj::newPromiseAndFulfiller<void>();
  bool installed = false, stopped = false, closed = false, published = false;
  PublicationPath owners{
    [](PublicationSwitch::Check check) -> kj::Promise<bool> {
      expect(!check(600, 512, 536, false), "incompatible writer marked safe");
      return true;
    },
    [&] { s.owner.stopConfirming(); stopped = true; },
    [&] { return kj::mv(settled.promise); },
    [&] { return s.source.drain(writer, 2); },
    [&] { return s.owner.drained(); }};
  PublicationPath partners{
    [](PublicationSwitch::Check) -> kj::Promise<bool> { return false; },
    [&] { closed = true; },
    [&] { return kj::mv(journal.promise); },
    [&] { published = true; return kj::READY_NOW; },
    [&] { return published; }};
  NodePublicationSwitch gate{[] { return 1; }, std::move(owners), std::move(partners),
    [&](PublicationPolicy, uint64_t) { installed = true; }};
  auto change = gate.change(PublicationPolicy(ltxBlockEncoder({3, 0}, 695)), 80ull << 20);
  expect(!change.poll(wait) && stopped && !installed && store.sent.empty(), "skipped pending disk work");
  s.disk.flushes.at(1)->fulfill();
  wait.poll();
  settled.fulfiller->fulfill();
  expect(!change.poll(wait) && closed && !installed && store.sent.empty(), "missed late partner flush");
  journal.fulfiller->fulfill();
  expect(!change.poll(wait) && !installed && store.sent == std::vector{one}, "changed before first reply");
  store.first.fulfiller->fulfill();
  expect(!change.poll(wait) && !installed && !s.owner.drained() &&
      store.sent == std::vector{one, two}, "changed before second reply");
  store.second.fulfiller->fulfill();
  change.wait(wait);
  expect(installed && published && s.owner.drained() && b.wait(wait) == Confirmation::NOT_CONFIRMED,
      "missing upload or new confirmation after stop");
}

void drainAuthority(kj::WaitScope& wait) {
  Stream idle;
  idle.open();
  idle.owner.stopConfirming();
  idle.source.drain(idle.writer, 0).wait(wait);
  expect(idle.owner.drained() && !idle.disk.registration && !idle.writer.uploads,
      "required registration for an idle facet");
  Stream s;
  s.open();
  auto answer = s.append(1);
  s.disk.flushes.at(0)->fulfill();
  expect(answer.wait(wait) == Confirmation::CONFIRMED, "missing local registration");
  s.owner.stopConfirming();
  s.disk.highest = false;
  reject([&] { s.source.drain(s.writer, 1).wait(wait); });
  expect(!s.writer.uploads && !s.owner.drained(), "sent a stopped owner's log under a newer term");
}

void pendingFlush(kj::WaitScope& wait) {
  Stream s;
  Answers answers;
  ConditionalStore store(answers);
  UploadPolicy policy{30000, 64, 32u << 20, 4u << 20, 300000, 0, 696};
  Uploader writer(db, term, policy, store, s.source, ltx::codec(), bucketReadRules(), ltx::checksums());
  switchWriter(s, writer, answers, wait);
}

// Like the live writer, supply no historical index. A split must use
// the accepted first log's endpoint after the owner retires that row.
void splitPredecessor(kj::WaitScope& wait) {
  Stream s;
  auto hooks = s.disk.hooks();
  hooks.point = {};
  OwnerPublication source{db, record, binding, s.recovered, s.holder, s.owner, s.disk, hooks};
  Answers answers;
  ConditionalStore store(answers);
  UploadPolicy policy{30000, 64, 32u << 20, 4u << 20, 300000, 0, 696};
  Uploader writer(db, term, policy, store, source, ltx::codec(), bucketReadRules(), ltx::checksums());
  ReadPlan plan{};
  plan.cutChain = {cut};
  source.firstOpen(writer, {}, plan);
  auto first = s.append(1);
  auto second = s.append(2);
  s.disk.flushes.at(0)->fulfill();
  s.disk.flushes.at(1)->fulfill();
  expect(first.wait(wait) == Confirmation::CONFIRMED && second.wait(wait) == Confirmation::CONFIRMED,
      "missing confirmed split writes");
  s.owner.stopConfirming();
  {
    auto drain = source.drain(writer, 2);
    expect(!drain.poll(wait) && answers.sent == std::vector{one}, "expected first conditional PUT");
    answers.first.fulfiller->fulfill();
    expect(!drain.poll(wait) && answers.sent == std::vector{one, two} && s.owner.unuploaded(0, 2).size() == 1 &&
        source.chainChecksum(db, 1) == s.disk.points.at(1).checksum, "lost predecessor after first PUT");
    // The second PUT reached the store. Drop its answer.
  }
  source.drain(writer, 2).wait(wait);
  expect(s.owner.drained() && store.probes == 1 && answers.sent == std::vector{one, two},
      "retried an already published range");
  source.published(one);
  expect(source.chainPageSize(db, 2) == 512 && source.chainChecksum(db, 2) == s.disk.points.at(2).checksum,
      "duplicate moved the covered endpoint");
  reject([&] { source.chainChecksum(db, 1); });
  reject([&] { source.chainPageSize(db, 3); });
  reject([&] { source.chainChecksum({db.object, 0}, 2); });
  s.disk.live = false;
  reject([&] { source.chainPageSize(db, 2); });

  Stream returned(8, {File::CUT, 9, 9, term});
  auto live = returned.disk.hooks();
  live.point = {};
  OwnerPublication prior{db, record, binding, returned.recovered, returned.holder, returned.owner,
      returned.disk, live};
  plan.through = 8;
  plan.cutChain = {{File::CUT, 9, 9, term}};
  prior.firstOpen(returned.writer, {}, plan);
  reject([&] { prior.chainChecksum(db, 8); });
  returned.disk.registration = LiveFacet{db, term, binding};
  expect(prior.chainPageSize(db, 8) == 512 && prior.chainChecksum(db, 8) == returned.recovered.checksum,
      "missing recovered predecessor");
}
}  // namespace

int main() {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  reopen();
  survivingCut();
  released(wait);
  listedSnapshot(wait);
  liveUploads(wait);
  clearThenWrite(wait);
  idleCleanup(wait);
  verifyRegistration(wait);
  retryRegistration(wait);
  pendingFlush(wait);
  splitPredecessor(wait);
  drainAuthority(wait);
  kernelWrites(wait);
}
