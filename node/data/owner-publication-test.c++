#include "owner-registration.h"
#include "open-boundary.h"
#include "ox-local.h"
#include "state/manifest.h"
#include "upload-scratch.h"
#include "upload-test-policy.h"
#include "small-logs.h"
#include "owner-stream.h"
#include "commit-publication.h"
#include "owner-writes.h"
#include "writer-admission.h"

#include "support.h"

#include <kj/async-io.h>
#include <atomic>
#include <ctime>
#include <future>
#include <thread>
#include <sys/resource.h>
#include <fcntl.h>
#include <sys/wait.h>
#include <unistd.h>
#include <random>
#include <stdexcept>

namespace {
using namespace coworkerd;
using namespace coworkerd::data;
using coworkerd::data::Member;

const Database db{{std::string(64, 'a'), std::string(64, 'b')}, 7};
const FacetName binding{2, "child"};
const Shard shard{db.object.namespaceId, shardOf(db.object.objectId, 4)};
const Term term{3};
const TermRecord record{shard, term, {"owner", 3}, "instance", std::string(32, 'e'), {}, 0};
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
  std::function<void()> onLatest;
  bool live = true, highest = true;
  std::optional<LiveFacet> registration;
  std::map<uint64_t, PublicationPoint> points;
  std::vector<kj::Own<kj::PromiseFulfiller<void>>> flushes;
  std::function<kj::Promise<void>()> check = [] { return kj::READY_NOW; };

  uint64_t recordBytes(const CommitFrames& c) const override { return c.frames.size() + 64; }
  uint64_t leaseEnd = UINT64_MAX;
  Term leasedTerm = term;
  bool openAndLeased(const TermRecord& r) const override { return live && nowMs < leaseEnd && r.number == leasedTerm; }
  bool held = true;
  bool leaseHeld(const TermRecord& r) const override { return held && openAndLeased(r); }
  std::string recoveredPage;
  uint32_t recoveredPages = 1;
  std::string filler = std::string(512, 'x');
  std::string oldPage(uint64_t through, uint32_t page) override {
    KJ_REQUIRE(!points.empty() && through == points.rbegin()->first && page && page <= recoveredPages &&
        recoveredPage.size() == 512, "unverified recovery");
    return page == 1 ? recoveredPage : filler;
  }
  uint64_t nowMs = 1;
  uint64_t monotonicMs() const override { return nowMs; }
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
    PublicationHooks result{[&] { return registration; }, [&](uint64_t n) {
      KJ_REQUIRE(points.contains(n), "not admitted by the owner");
      return points.at(n);
    },
      {}, {}, [&](Term epoch) -> kj::Promise<bool> {
        if (onLatest) onLatest();
        return highest && epoch == leasedTerm;
      }, {}};
    result.cleanup.recordOnly = false;
    result.compactionAllowed = [] { return true; };
    return result;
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
    return owner.append(std::move(ticket), std::move(input), disk.nowMs + 999);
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
  constexpr Term prior{2};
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
    if (fault == "newer") objects.request = Term{4};
    if (fault == "excluded") objects.request = Term{1};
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
  bool current(const WriteCheck& check) const override { return exclusive && expected == check; }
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

// The caller supplies the process barrier and the exclusive image proof.
// Use real admission, size and upload reservations on both sides of them.
struct Restart {
  struct WallClock final: kj::Clock {
    int64_t ms = 100;
    mutable unsigned samples = 0;
    kj::Date now() const noexcept override {
      ++samples;
      return kj::UNIX_EPOCH + ms * kj::MILLISECONDS;
    }
  } clock;
  Stream stream{0, cut, makeNodeUploadBudget(1200)};
  SizeHistory history{{db, term, 1, 0, 512, 0}};
  GrowthAccount growth;
  ObjectSize sizes{db.object, term, "tenant", hooks()};
  OwnerWrites writes{history, sizes, growth, stream.owner,
      PublicationPolicy(ltxBlockEncoder(ltx::codec().outputFormat(), DEFAULT_ENCODED_SMALL_LOG_LIMIT)),
      [](uint64_t frames) { return frames + 64; }, OwnerWrites::Image::RECORDED, clock};
  WriterAdmission gate{writes};
  KernelWrite offer{db, {29, 1}, 512, 0, 1, 1, 1};
  WriteCheck check;
  WriterExit receipt;
  WriterRecovery::Result image;
  bool bound = true;
  unsigned exits = 0, inspections = 0;
  kj::Promise<void>* reaping = nullptr;
  kj::Promise<void>* reopening = nullptr;

  explicit Restart(kj::WaitScope& wait) {
    stream.open();
    growth.bindNamespace(db.object.namespaceId, "tenant");
    growth.setTenantQuota("tenant", 512);
    sizes.prepare().wait(wait);
  }

  ObjectSizeHooks hooks() {
    ObjectSizeHooks hooks;
    hooks.current = [](auto&, auto, auto) { return true; };
    hooks.facets = [](Object) -> kj::Promise<std::vector<Database>> { return std::vector{db}; };
    hooks.local = [&](auto&) {
      return std::vector{DatabaseSize{{db.object, 0}, term, 1, 0, 512, 0}, history.current()};
    };
    hooks.coldVersion = [&](auto& id) { return growth.coldVersion(id); };
    hooks.install = [&](auto& object, auto, auto, auto charges) {
      growth.loadVerifiedObject(object, {{0, charges.at(0).currentBytes},
          {db.number, charges.at(db.number).currentBytes}});
    };
    hooks.update = [&](const Database& id, DatabaseCharge c) {
      return growth.databaseBytes(id) == c.currentBytes;
    };
    return hooks;
  }

  void grant() {
    using namespace admission;
    expect(gate.propose(offer, true) == Answer::ACCEPT &&
        gate.answer(Action::LIVE, offer.attempt, true) == Answer::ACCEPT,
        "failed to stage a grant");
  }

  void interrupt(bool disconnect = true) {
    grant();
    if (disconnect) gate.disconnect();
    else gate.answer(admission::Action::RECOVERY_REQUIRED, offer.attempt, false);
    check = writes.interrupted();
    expect(check && check->offer.attempt == offer.attempt && writes.fenced(), "missing original ticket");
    receipt = {check};
    image = {check};
  }

  WriterRestart callbacks() {
    return {
      [&](WriteCheck original) -> kj::Promise<WriterExit> {
        ++exits;
        expect(original == check, "waited for another process");
        if (reaping) co_await *std::exchange(reaping, nullptr);
        co_return receipt;
      },
      [&](WriteCheck original) -> kj::Promise<WriterRecovery::Result> {
        ++inspections;
        expect(original == check, "inspected another attempt");
        if (reopening) co_await *std::exchange(reopening, nullptr);
        co_return image;
      },
      [&](const WriteCheck& original) { return bound && original == check; }
    };
  }

  kj::Promise<Resolution> run() { return reconcileWriterAdmission(writes, check, callbacks()); }

  void retained() {
    expect(!clock.samples, "sampled a write without proof");
    expect(writes.interrupted() == check && !writes.drainable() && !writes.committedBytes() &&
        !history.current().through && growth.reservedTenantBytes("tenant") == 512 &&
        stream.owner.pending().bytes == 600 && !stream.budget->reserve(db, term, 601),
        "lost a reservation without proof");
  }
};

void unsentTail(kj::WaitScope& wait) {
  Restart r(wait);
  // The reaped child's unread PROPOSE consumed the last page. Its reply
  // was skipped before write(), although the gate had already granted it.
  r.interrupt();
  r.receipt.unsent = r.offer.attempt;
  Database other{{db.object.namespaceId, std::string(64, 'c')}, 0};
  auto blocked = [&] { return std::get<Refusal>(r.growth.hold(other, 512)) == Refusal::QUOTA; };
  auto exit = kj::newPromiseAndFulfiller<void>();
  r.reaping = &exit.promise;
  auto pending = r.run();
  expect(!pending.poll(wait) && r.exits == 1 && !r.inspections && blocked(), "released before reap");
  reject([&] { r.run().wait(wait); });
  r.retained();
  exit.fulfiller->fulfill();
  expect(pending.wait(wait) == Resolution::EXCLUDED && r.exits == 1 && !r.inspections &&
      r.writes.drainable() && r.writes.fenced() && !r.writes.interrupted() &&
      !r.stream.owner.pending().bytes && !r.growth.reservedTenantBytes("tenant") &&
      !r.history.current().through && !r.clock.samples, "did not exclude the skipped grant");
  auto otherHold = r.growth.hold(other, 512);
  expect(std::holds_alternative<std::unique_ptr<GrowthHold>>(otherHold), "quota still blocked");
  auto upload = r.stream.budget->reserve(other, term, 1200);
  reject([&] { r.run().wait(wait); });
  ++r.offer.attempt.sequence;
  expect(upload && !r.stream.budget->reserve(other, term, 1) && blocked() &&
      r.writes.propose(r.offer) == Refusal::TERM_INACTIVE, "duplicate refund or live retired writer");
  r.stream.owner.stopConfirming();
  r.stream.source.drain(r.stream.writer, 0).wait(wait);
  expect(r.stream.owner.drained(), "unsent proposal blocked drain");
}

void staleExit(kj::WaitScope& wait) {
  Restart r(wait);
  r.interrupt();
  auto copy = std::make_shared<const InterruptedWrite>(*r.check);
  reject([&] { reconcileWriterAdmission(r.writes, copy, r.callbacks()).wait(wait); });
  expect(!r.exits, "reconstructed attempt reached the exit barrier");
  r.receipt = {copy, r.offer.attempt};
  reject([&] { r.run().wait(wait); });
  r.receipt = {r.check, WriteAttempt{r.offer.attempt.open + 1, r.offer.attempt.sequence}};
  reject([&] { r.run().wait(wait); });
  r.receipt = {r.check, WriteAttempt{r.offer.attempt.open, 2}};
  reject([&] { r.run().wait(wait); });
  r.receipt = {r.check};
  r.bound = false;
  reject([&] { r.run().wait(wait); });
  expect(!r.inspections, "inspected after a stale exit");
  r.retained();
  r.bound = true;
  auto exit = kj::newPromiseAndFulfiller<void>();
  r.reaping = &exit.promise;
  auto failed = r.run().eagerlyEvaluate(nullptr);
  wait.poll();
  exit.fulfiller->reject(KJ_EXCEPTION(DISCONNECTED, "old writer not excluded"));
  reject([&] { failed.wait(wait); });
  expect(!r.inspections, "inspected after failed exclusion");
  r.retained();
  r.image.outcome = Resolution::EXCLUDED;
  expect(r.run().wait(wait) == Resolution::EXCLUDED && r.inspections == 1 &&
      r.writes.drainable() && !r.clock.samples, "lost answer did not need exclusive inspection");
}

void cancelledExit(kj::WaitScope& wait) {
  Restart r(wait);
  r.interrupt();
  auto exit = kj::newPromiseAndFulfiller<void>();
  r.reaping = &exit.promise;
  {
    auto first = r.run();
    expect(!first.poll(wait) && r.exits == 1 && !r.inspections, "did not wait for exit");
  }
  r.retained();
  auto reopen = kj::newPromiseAndFulfiller<void>();
  r.reopening = &reopen.promise;
  auto retry = r.run();
  expect(!retry.poll(wait) && r.exits == 2 && r.inspections == 1, "retry missed the inspection");
  exit.fulfiller->fulfill();
  expect(!retry.poll(wait) && r.inspections == 1, "cancelled exit overtook retry");
  r.retained();
  reopen.fulfiller->reject(KJ_EXCEPTION(DISCONNECTED, "exclusive inspection failed"));
  reject([&] { retry.wait(wait); });
  r.retained();
  r.image.outcome = Resolution::EXCLUDED;
  expect(r.run().wait(wait) == Resolution::EXCLUDED && r.writes.drainable(),
      "failed inspection prevented retry");
}

void uncertainImage(kj::WaitScope& wait) {
  Restart r(wait);
  r.stream.disk.nowMs = 10;
  r.interrupt(false);
  r.receipt.unsent = r.offer.attempt;
  reject([&] { r.run().wait(wait); });
  expect(!r.inspections, "accepted an unsent claim after a kernel settlement");
  r.receipt.unsent.reset();
  expect(r.run().wait(wait) == Resolution::UNKNOWN && r.inspections == 1, "guessed a missing outcome");
  r.retained();
  r.image.outcome = Resolution::ADOPTED;
  r.image.check = std::make_shared<const InterruptedWrite>(*r.check);
  reject([&] { r.run().wait(wait); });
  r.image.check = r.check;
  for (bool cancel: {true, false}) {
    auto reopen = kj::newPromiseAndFulfiller<void>();
    r.reopening = &reopen.promise;
    {
      auto pending = r.run();
      expect(!pending.poll(wait), "did not wait for the exclusive image");
      r.retained();
      reject([&] { r.run().wait(wait); });
      if (!cancel) {
        r.bound = false;
        reopen.fulfiller->fulfill();
        reject([&] { pending.wait(wait); });
      }
    }
    if (cancel) reopen.fulfiller->fulfill();
    wait.poll();
    r.retained();
  }
  r.bound = true;
  r.stream.disk.nowMs = 80;
  r.clock.ms = 900;
  expect(r.run().wait(wait) == Resolution::ADOPTED && !r.writes.drainable() &&
      !r.writes.interrupted() && r.writes.committedBytes() == 536 && r.history.current().through == 1 &&
      r.growth.localTenantBytes("tenant") == 512 && !r.growth.reservedTenantBytes("tenant") &&
      r.stream.owner.pending().bytes == 600 && r.stream.owner.pending().oldestAgeMs == 70 &&
      r.stream.disk.flushes.empty() && r.clock.samples == 1,
      "adoption did not transfer just the original reservation");
  reject([&] { r.run().wait(wait); });
  auto payload = Stream::payload(1);
  r.clock.ms = 950;
  auto batch = r.writes.deliveries(1, 1, 1, 512, payload.frames);
  expect(batch.size() == 1 && batch[0].unixMs == 900 && r.clock.samples == 1,
      "explicit recovery lost its adoption time");
  payload.unixMs = batch[0].unixMs;
  auto ticket = r.writes.take(r.offer.attempt, 1, 512, payload.frames);
  auto reply = r.stream.owner.append(std::move(ticket), std::move(payload), 1000);
  expect(r.writes.drainable() && !reply.poll(wait), "adoption bypassed owner confirmation");
  r.stream.disk.flushes.at(0)->fulfill();
  expect(reply.wait(wait) == Confirmation::CONFIRMED, "original ticket could not confirm");
  r.stream.source.published(one);
}

void settlementClock(kj::WaitScope& wait) {
  Restart r(wait);
  r.grant();
  r.clock.ms = 200;
  r.gate.answer(admission::Action::COMMITTED, r.offer.attempt, true);
  expect(r.clock.samples == 1, "ordinary commit missed its settlement time");

  ++r.offer.attempt.sequence;
  ++r.offer.firstFrame;
  r.offer.previousPageCount = 1;
  r.clock.ms = 300;
  r.interrupt();
  r.clock.ms = 400;
  expect(r.run().wait(wait) == Resolution::UNKNOWN && r.clock.samples == 1,
      "sampled an interrupted or unverified write");

  auto reopen = kj::newPromiseAndFulfiller<void>();
  r.reopening = &reopen.promise;
  r.image.outcome = Resolution::ADOPTED;
  auto pending = r.run();
  expect(!pending.poll(wait) && r.clock.samples == 1, "sampled before recovery verified the commit");
  r.clock.ms = 500;
  reopen.fulfiller->fulfill();
  expect(pending.wait(wait) == Resolution::ADOPTED && r.clock.samples == 2,
      "missing recovery time");
  reject([&] { r.run().wait(wait); });

  auto frames = Stream::payload(1).frames;
  for (auto now: {600, 700}) {
    r.clock.ms = now;
    auto batch = r.writes.deliveries(1, 2, 2, 512, frames + frames);
    expect(batch.size() == 2 && batch[0].unixMs == 200 && batch[1].unixMs == 500 &&
        r.clock.samples == 2, "delivery lost the original settlement times");
  }
}

void clockHorizon(kj::WaitScope& wait) {
  Restart r(wait);
  r.grant();
  constexpr int64_t lastMs = INT64_MAX / 1000000;
  r.clock.ms = lastMs;
  r.gate.answer(admission::Action::COMMITTED, r.offer.attempt, true);
  auto batch = r.writes.deliveries(1, 1, 1, 512, Stream::payload(1).frames);
  expect(batch.size() == 1 && batch[0].unixMs == lastMs, "lost last whole clock millisecond");
}

void committedPrefix(kj::WaitScope& wait) {
  Restart r(wait);
  r.stream.disk.nowMs = 10;
  r.grant();
  auto first = r.offer.attempt;
  r.gate.answer(admission::Action::COMMITTED, first, true);
  ++r.offer.attempt.sequence;
  ++r.offer.firstFrame;
  r.offer.previousPageCount = 1;
  r.stream.disk.nowMs = 30;
  r.interrupt();
  r.receipt.unsent = r.offer.attempt;
  r.stream.disk.nowMs = 50;
  expect(r.check->before == 1 && r.stream.owner.pending().bytes == 1200 &&
      r.run().wait(wait) == Resolution::EXCLUDED && !r.writes.drainable() &&
      r.stream.owner.pending().bytes == 600 && r.writes.committedBytes() == 536 &&
      r.history.current().through == 1 && r.stream.owner.pending().oldestAgeMs == 40,
      "tail settlement consumed a committed predecessor");
  auto data = Stream::payload(1);
  auto ticket = r.writes.take(first, 1, 512, data.frames);
  expect(ticket && r.writes.drainable() && r.writes.fenced(), "lost the original delivery order");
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
  unsigned visits = 0;
  auto hooks = s.disk.hooks();
  hooks.snapshot = [&](const UploadSource::Visit& visit) {
    ++visits;
    visit({3, 0, 512, 0, 1, 8, 0, 1008}, [](const ltx::Page&) {});
  };
  OwnerPublication source(db, record, binding, s.recovered, s.holder, s.owner, s.disk, hooks);
  auto snapshot = [&] {
    source.snapshot(db, [](const ltx::Header& header, const ltx::Pages&) {
      expect(header.last == 8, "wrong reopened snapshot");
    });
  };
  ReadPlan plan{};
  auto open = [&] { source.firstOpen(s.writer, {}, plan); };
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
  auto ready = [&] { return source.prefixInBucket(db, term, 8); };
  expect(!ready(), "reopen skipped registration");
  reject(snapshot);
  for (auto proof: {LiveFacet{{db.object, 8}, term, binding}, LiveFacet{db, 2, binding},
                    LiveFacet{db, term, {1, binding.name}}, LiveFacet{db, term, {binding.parent, "other"}}}) {
    s.disk.registration = proof;
    reject(snapshot);
    expect(!ready(), "another facet or term supplied registration");
  }
  s.disk.registration = LiveFacet{db, term, binding};
  expect(ready() && !source.prefixInBucket(db, term, 9), "wrong recovered prefix");
  expect(!visits, "unregistered snapshot provider ran");
  snapshot();
  expect(visits == 1, "registered snapshot provider skipped");
  s.disk.held = false;
  expect(!source.leaseValid(term) && !ready(), "published while the lease is in doubt");
  s.disk.held = true;
  expect(source.leaseValid(term) && ready(), "a doubt ended the publication");
  s.holder.release();
  expect(!source.leaseValid(term) && !ready(), "released owner still publishing");
}

void survivingCut() {
  Term first{1}, prior{2};
  Stream s(8, {File::CUT, 4, 4, prior, first});
  ReadPlan plan{};
  plan.through = 8;
  plan.snapshot = File{File::SNAPSHOT, 1, 8, prior};
  plan.cutChain = {{File::CUT, 5, 5, prior, first}};
  reject([&] { s.source.firstOpen(s.writer, {}, plan); });
  // A pruned cut does not transfer its authority to the older visible head.
  plan.cutChain = {{File::CUT, 1, 1, first}};
  auto uncovered = plan;
  uncovered.snapshot.reset();
  reject([&] { s.source.firstOpen(s.writer, {}, uncovered); });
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
  bool retry = false;
  s.source.persistWith([&](const FileKey&, uint64_t) -> kj::Promise<void> {
    KJ_REQUIRE(std::exchange(retry, true), "coverage sync failed");
    co_return;
  });
  s.source.published(one);
  s.source.published(one);
  reject([&] { s.source.saveCoverage().wait(wait); });
  expect(!s.source.settledAt(1), "failed coverage sync offered for eviction");
  s.source.saveCoverage().wait(wait);
  expect(s.source.settledAt(1) && !s.source.settledAt(2), "wrong synced prefix");
  expect(s.source.chainPageSize(db, 1) == 512 &&
      s.source.chainChecksum(db, 1) == s.disk.points.at(1).checksum &&
      s.owner.unuploaded(0, 2).size() == 1, "lost metadata after retiring the first record");
  ++s.disk.points.at(1).image.term;
  reject([&] { s.source.chainPageSize(db, 1); });
  s.owner.stopConfirming();
  s.disk.live = false;
  reject([&] { s.source.published(two); });
  s.disk.live = true;
  expect(!s.owner.drained(), "late receipt crossed the lease");
  // The completed listing supplies the exact second file after a lost PUT.
  s.source.published(two);
  expect(!s.source.settledAt(2), "pending sync offered for eviction");
  s.source.saveCoverage().wait(wait);
  expect(s.owner.drained() && s.source.settledAt(2) && !s.source.settledAt(1),
      "listing did not release owner debt");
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
  ++s.disk.points.at(2).image.term;
  reject([&] { s.source.published(answer); });
  --s.disk.points.at(2).image.term;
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
    if (sent.size() > 2) return kj::READY_NOW;
    return sent.size() == 1 ? kj::mv(first.promise) : kj::mv(second.promise);
  }
};

struct ConditionalStore: UploadStore {
  Answers& answers;
  explicit ConditionalStore(Answers& answers): answers(answers) {}
  uint64_t limit = 696;
  uint64_t secondSize = 0;
  unsigned probes = 0;

  kj::Promise<CreateResult> createSmallLog(FileKey file, std::string bytes) override {
    expect(bytes.size() <= limit, "conditional request exceeded the old limit");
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

struct LiveStore: ConditionalStore {
  using ConditionalStore::ConditionalStore;
  std::map<std::string, std::string> files{{key(FileKey{db, cut}), "cut"}};
  std::vector<File> refetched;
  unsigned scans = 0;
  std::function<kj::Promise<void>()> beforeList;
  Database listed = db;
  uint64_t date = 2000;
  std::string staged;
  unsigned parts = 0, currentPart = 0;
  std::function<void(FileKey)> onPart;
  bool stallPart = false;
  std::function<kj::Promise<void>()> beforeSnapshot;
  unsigned heads = 0, expiryLists = 0;
  bool failExpiry = false;
  std::vector<MultipartCandidate> abandoned;
  std::vector<std::string> aborted;

  kj::Promise<CreateResult> createSmallLog(FileKey file, std::string bytes) override {
    auto created = co_await ConditionalStore::createSmallLog(file, bytes);
    expect(files.emplace(key(file), std::move(bytes)).second, "replayed live small log");
    co_return created;
  }
  kj::Promise<ObjectListingPage> list(Database scope, std::string cursor) override {
    expect(scope == listed && cursor.empty(), "wrong maintenance prefix");
    ++scans;
    if (beforeList) co_await beforeList();
    ObjectListingPage page;
    for (auto& [path, body]: files) page.objects.push_back({path, 1000, "\"v\"", body.size(), date});
    co_return page;
  }
  kj::Promise<std::optional<ListedObject>> probe(FileKey file) override {
    ++heads;
    auto path = key(file);
    if (!files.contains(path)) co_return std::nullopt;
    co_return ListedObject{path, 1000, "\"v\"", files.at(path).size(), date};
  }
  kj::Promise<std::optional<ListedObject>> replacement(FileKey file) override {
    return probe(file);
  }
  kj::Promise<std::string> range(FileKey file, uint64_t start, uint64_t size, std::string tag) override {
    if (!start) refetched.push_back(file.file);
    expect(tag == "\"v\"", "unpinned merge");
    co_return files.at(key(file)).substr(start, size);
  }
  kj::Promise<std::string> begin(FileKey file) override {
    expect(!files.contains(key(file)) && staged.empty(), "overlapping compaction");
    if (beforeSnapshot && file.file.kind == File::SNAPSHOT) co_await beforeSnapshot();
    co_return std::string("active");
  }
  kj::Promise<std::string> part(FileKey file, std::string id, uint32_t n, std::string body) override {
    expect(n == ++currentPart && id == "active", "unknown part");
    ++parts;
    if (onPart) onPart(file);
    if (stallPart) co_await kj::Promise<void>(kj::NEVER_DONE);
    staged += body;
    co_return std::string("etag");
  }
  kj::Promise<void> complete(FileKey file, std::string id, std::vector<std::string> tags) override {
    expect(id == "active" && tags == std::vector<std::string>(std::exchange(currentPart, 0), "etag") &&
        files.emplace(key(file), std::exchange(staged, {})).second, "wrong completed upload");
    co_return;
  }
  kj::Promise<void> remove(FileKey file) override {
    expect(files.erase(key(file)) == 1, "wrong replacement victim");
    co_return;
  }
  kj::Promise<MultipartCandidates> multipart(Database scope, std::string name, std::string id) override {
    expect(scope == db && name.empty() && id.empty(), "unrelated multipart lookup");
    ++expiryLists;
    if (failExpiry) KJ_FAIL_REQUIRE("multipart listing denied");
    co_return MultipartCandidates{abandoned, {}, {}};
  }
  kj::Promise<bool> abort(FileKey file, std::string id) override {
    aborted.push_back(id);
    if (id == "active") {
      staged.clear();
      currentPart = 0;
    }
    co_return true;
  }
};

constexpr UploadPolicy livePolicy{30000, 64, 32u << 20, 4u << 20, 300000, 0, 696};

// Opt-in measurements. Build the entire confirmed backlog before starting
// either clock. Immediate store replies exclude network and storage latency.
void ownerTiming(kj::WaitScope& wait, bool outage) {
  Answers answers;
  struct Sink final: ConditionalStore {
    using ConditionalStore::ConditionalStore;
    uint64_t puts = 0, through = 0, sent = 0;
    kj::Promise<CreateResult> createSmallLog(FileKey file, std::string bytes) override {
      KJ_REQUIRE(file.file.start == through + 1 && bytes.size() <= (68u << 20));
      through = file.file.end;
      sent += bytes.size();
      ++puts;
      return CreateResult{true, 200};
    }
  } store(answers);
  Disk disk;
  ShardOpenings holder(shard, 4, term);
  holder.answered({db, cut}, term);
  auto budget = makeNodeUploadBudget();
  RecoveredDatabase empty{0, 0, 4096, 0};
  OwnerLog log(db, record, empty, {4096, {}}, defaultPendingLimits(1000), disk, ltx::checksums(), *budget);
  OwnerPublication source(db, record, binding, empty, holder, log, disk, disk.hooks());
  auto policy = livePolicy;
  policy.singleRequestBytes = 68u << 20;
  Uploader writer(db, term, policy, store, source, ltx::codec(), bucketReadRules(), ltx::checksums());
  ReadPlan plan{};
  plan.cutChain = {cut};
  source.firstOpen(writer, {}, plan);
  uint32_t pages = outage ? 20480 : 2560, frames = outage ? 64 : 3;
  uint64_t recordBytes = frames * (4096 + 24) + 64;
  uint64_t commits = outage ? (4ull << 30) / recordBytes : 30000;
  std::mt19937 generator(948);
  uint32_t count = 0;
  for (uint64_t n = 0; n < commits; ++n) {
    CommitFrames input{int64_t(1001 + n), 4096, {}};
    input.frames.reserve(recordBytes);
    for (unsigned i = 0; i < frames; ++i) {
      auto page = uint32_t(1 + (n * frames + i) % pages);
      count = std::max(page, count);
      std::string frame(24, 0);
      frame[2] = char(page >> 8);
      frame[3] = char(page);
      if (i + 1 == frames) {
        frame[6] = char(count >> 8);
        frame[7] = char(count);
      }
      input.frames += frame;
      for (unsigned j = 0; j < 1024; ++j) {
        uint32_t word = generator();
        input.frames.append(reinterpret_cast<const char*>(&word), sizeof(word));
      }
    }
    auto ticket = std::get<Ticket>(log.reserve(recordBytes));
    auto answer = log.append(std::move(ticket), std::move(input), disk.nowMs + 999);
    disk.points.at(n + 1).image.pageSize = 4096;
    disk.points.at(n + 1).image.pageCount = count;
    disk.flushes.back()->fulfill();
    KJ_REQUIRE(answer.wait(wait) == Confirmation::CONFIRMED);
  }
  auto ns = [](clockid_t clock) {
    timespec t{};
    KJ_SYSCALL(clock_gettime(clock, &t));
    return int64_t(t.tv_sec) * 1000000000 + t.tv_nsec;
  };
  auto start = ns(CLOCK_MONOTONIC), cpu = ns(CLOCK_THREAD_CPUTIME_ID);
  writer.uploadDue(commits, Uploader::Trigger::INTERVAL).wait(wait);
  auto used = ns(CLOCK_THREAD_CPUTIME_ID) - cpu, elapsed = ns(CLOCK_MONOTONIC) - start;
  KJ_REQUIRE(store.through == commits);
  fprintf(stderr, "commits=%llu charged=%llu pages=%u PUTs=%llu sent=%llu owner_ms=%.3f elapsed_ms=%.3f\n",
      (unsigned long long)commits, (unsigned long long)(commits * recordBytes), pages,
      (unsigned long long)store.puts, (unsigned long long)store.sent, used / 1e6, elapsed / 1e6);
}


// Exercise the production registration and persistence adapters together.
struct Registry: Entries {
  Answers replies;
  LiveStore* store = nullptr;
  std::map<std::string, std::string> initial;
};
std::unique_ptr<UploadStore> makeUploadStore(Registry& objects, std::string) {
  auto store = std::make_unique<LiveStore>(objects.replies);
  objects.store = store.get();
  store->files.insert(objects.initial.begin(), objects.initial.end());
  return store;
}

void periodicOwner(kj::WaitScope& wait, bool delay) {
  Disk disk;
  Registry objects;
  ShardOpenings holder(shard, 4, term);
  holder.answered({db, cut}, term);
  std::vector<ListedObject> listing{{key(FileKey{db, cut})}};
  auto image = std::get<VerifiedHistory>(VerifiedHistory::resolve(db, listing, {}));
  auto bytes = ownerRecordBytes(536);
  auto budget = makeNodeUploadBudget(bytes);
  auto sync = kj::newPromiseAndFulfiller<void>();
  unsigned saves = 0, errors = 0;
  WriteOwnerFile write = [&](OwnerAction action) -> kj::Promise<void> {
    if (auto* answer = std::get_if<OwnerCoverage>(&action)) {
      expect(answer->previous + 1 == answer->accepted.file.end, "wrong coverage predecessor");
      if (++saves == 1 && delay) co_await sync.promise;
    }
  };
  OwnerStreamFor<Registry> stream(image, record, binding, holder, objects,
      {objects.format, std::string(32, 'b')}, disk, *budget, defaultPendingLimits(1000),
      livePolicy, disk.hooks(), {{0, 0, 512, 0}, {512, {}}}, listing, {}, write);
  auto& owner = stream.owner();
  auto append = [&](unsigned number) {
    auto ticket = std::get<Ticket>(owner.reserve(bytes));
    auto result = owner.append(std::move(ticket), Stream::payload(number), disk.nowMs + 999);
    wait.poll();
    disk.flushes.back()->fulfill();
    expect(result.wait(wait) == Confirmation::CONFIRMED, "owner failed to confirm");
  };
  kj::TimerImpl timer{kj::origin<kj::TimePoint>()};
  auto& task = stream.startMaintenance(timer, [&](kj::Exception&&) { ++errors; });
  auto advance = [&](unsigned seconds) {
    disk.nowMs += 1000 * seconds;
    timer.advanceTo(timer.now() + seconds * kj::SECONDS);
    wait.poll();
  };
  auto& replies = objects.replies;
  replies.first.fulfiller->fulfill();
  replies.second.fulfiller->fulfill();
  append(1);
  expect(!stream.cacheReady(), "unuploaded append offered for eviction");
  if (delay) {
    auto room = [&](uint64_t n) { return bool(budget->reserve({db.object, 0}, term, n)); };
    advance(30);
    expect(!stream.cacheReady(), "pending coverage sync offered for eviction");
    expect(saves == 1 && replies.sent == std::vector{one} && !room(1),
        "credit returned before directory sync");
    sync.fulfiller->reject(KJ_EXCEPTION(FAILED, "coverage sync failed"));
    wait.poll();
    expect(!stream.cacheReady() && errors == 1 && !room(1), "failed sync released credit or cache");
    advance(30);
    expect(saves == 2 && errors == 1 && replies.sent == std::vector{one} &&
        room(bytes) && !room(bytes + 1), "coverage retry lost credit or repeated PUT");
  } else {
    advance(1);
    stream.publish(one).wait(wait);
    advance(1);
    append(2);
    advance(28);
    expect(replies.sent == std::vector{one, two}, "explicit PUT skipped periodic restore point");
    advance(10);
    append(3);
    advance(20);
    FileKey third{db, {File::SMALL_LOG, 3, 3, term}};
    expect(!errors && saves == 3 && replies.sent == std::vector{one, two, third},
        "lost off-cycle publication boundary");
  }
  // This fixture appends directly to OwnerLog, bypassing the writer's
  // size history. Even a completed upload cannot prove a different tip.
  expect(!stream.cacheReady(), "mismatched owner and image offered for eviction");
  stream.stop();
  expect(!stream.cacheReady(), "stopped writer still offered for eviction");
  task.join().wait(wait);
}

// Re-plan the raw store, including every superseded log. Verify the
// selected chain from the encoded bytes, without the live owner's index.
VerifiedHistory coldHistory(const std::map<std::string, std::string>& files, uint64_t expected,
    bool snapshot = false, bool report = true, const Disk* disk = nullptr, const Database& target = db) {
  std::vector<ListedObject> listing;
  std::vector<uint64_t> pages(disk ? disk->recoveredPages : 1);
  auto checksum = ltx::databaseChecksum(512, {});
  for (auto& [path, bytes]: files) listing.push_back({path, 1000, "\"v\"", bytes.size(), 2000});
  auto history = std::get<VerifiedHistory>(VerifiedHistory::resolve(target, listing,
      [&](const FileKey& id, auto&) {
    const auto& body = files.at(key(id));
    auto decoded = ltx::read(body.size(), [&](uint64_t offset, uint64_t count) {
      return body.substr(offset, count);
    }, [&](uint32_t page, std::string_view bytes) {
      expect(page == 1 ? bytes == Stream::payload(id.file.end).frames.substr(24) : disk && bytes == disk->filler,
          "wrong replayed page");
      auto next = ltx::pageChecksum(page, bytes);
      checksum = ltx::replacePage(checksum, std::exchange(pages.at(page - 1), next), next);
    });
    auto& h = decoded.header;
    expect(h.first == id.file.start && h.last == id.file.end && h.pageSize == 512 &&
        h.pageCount == pages.size(), "wrong merge range");
    return AppliedFile{{true, h.preChecksum, decoded.trailer.postChecksum, checksum},
        h.pageSize, h.pageCount, decoded.index.size(), h.timestampMs};
  }));
  auto& plan = history.plan();
  expect(plan.through == expected && plan.snapshot.has_value() == snapshot &&
      history.fileEnds().size() == plan.logs.size() + unsigned(snapshot),
      "incomplete replay boundaries");
  if (report) fprintf(stderr, "cold through=%llu selected=%zu excluded=%zu cuts=%zu listed=%zu peak=%zu\n",
      (unsigned long long)expected, plan.logs.size(), plan.excluded.size(), plan.cutChain.size(),
      listing.size(), plan.peakWorkingRecords);
  return history;
}

void testSettings() {
  KJ_REQUIRE(!testDeleteAlarmCandidates(nullptr) && testDeleteAlarmCandidates("1"));
  for (auto raw: {"0", "", "true", "01", "1 ", "2"}) KJ_REQUIRE(!testDeleteAlarmCandidates(raw));
  KJ_REQUIRE(!testUploadTipOnly(nullptr) && !testUploadTipOnly("0") && testUploadTipOnly("1"));
  for (auto raw: {"", "true", "01", "1 ", "2"}) reject([&] { testUploadTipOnly(raw); });
  KJ_REQUIRE(!testUploadPolicy(nullptr));
  auto p = testUploadPolicy("1000,3,4096,1,5000,0");
  KJ_REQUIRE(p.has_value() && p->intervalMs == 1000 && p->mergeCount == 3 && p->mergeBytes == 4096 &&
      p->snapshotFloorBytes == 1 && p->idleMs == 5000 && p->retentionMs == 0);
  for (auto raw: {"", "1,2,3,4,5", "1,2,3,4,5,6,", "1,2,3,4,5,-1", "0,2,3,4,5,6",
       "1,1,3,4,5,6", "1,2,0,4,5,6", "18446744073709551615,2,3,4,5,6"}) {
    reject([&] { testUploadPolicy(raw); });
  }
}

kj::Promise<UploadSource::Snapshot> overwriteSnapshot(uint64_t n) {
  co_return [n](const UploadSource::Visit& visit) {
    visit({3, 0, 512, 1, 1, n, 0, 0}, [n](const ltx::Page& emit) {
      emit(1, Stream::payload(n).frames.substr(24));
    });
  };
}

// Use the same bucket for the lazy reader, the serving gate and the uploader.
// The opening cut stays listed when the renewed owner's snapshot excludes it.
struct ReopenStore final: OpenStore {
  LiveStore& store;
  ProbeSlot& slot;
  mutable OpenScratch scratch{8 << 20, 4 << 20};
  ReopenStore(LiveStore& store, ProbeSlot& slot): store(store), slot(slot) {}
  ListingSpace listingSpace() const override { return {scratch, "tenant"}; }
  kj::Promise<ObjectListingPage> list(Database scope, std::string cursor) override {
    return store.list(scope, std::move(cursor));
  }
  kj::Promise<bool> latest(Term epoch) override { return epoch == slot.term; }
  kj::Promise<bool> facetDeleted(FacetKey) override { return false; }
  kj::Promise<FacetOpening> beforeFirstCut() override { return FacetOpening::MAY_CHOOSE_CUT; }
  kj::Promise<CreateResult> createCutOnce(FileKey id) override {
    KJ_REQUIRE(id.database == store.listed && store.files.emplace(key(id), "cut").second);
    return CreateResult{true, 200};
  }
  kj::Promise<std::optional<ltx::Metadata>> read(
      FileKey id, ListedObject item, const ltx::Codec& codec, ltx::Page emit) override {
    auto& bytes = store.files.at(item.key);
    KJ_REQUIRE(key(id) == item.key && item.size == bytes.size());
    return std::optional(codec.read(bytes.size(), [&](auto at, auto size) { return bytes.substr(at, size); }, emit));
  }
};

void renewedOpening(kj::WaitScope& wait, std::string_view kind) {
  using Registration = state::NamespaceRegistration;
  const bool d1 = kind == "d1";
  Database target{db.object, kind == "facet" ? db.number : 0};
  if (d1) target.object.objectId = state::databaseRootId(target.object.namespaceId);
  Registration space{target.object.namespaceId, "tenant", d1 ? Registration::DATABASE : Registration::CLASS, 4, 1};
  auto grant = record;
  grant.shard.number = shardOf(target.object.objectId, space.shards);
  const Term prior{2};
  ShardOpenings holder(grant.shard, space.shards, prior);
  ProbeSlot slot;
  slot.term = prior;
  Answers answers;
  answers.first.fulfiller->fulfill();
  answers.second.fulfiller->fulfill();
  LiveStore store(answers);
  store.listed = target;
  store.files = {{key(FileKey{target, {File::CUT, 1, 1, 1}}), "cut"}};
  ReopenStore reader(store, slot);
  auto& codec = ltx::codec();
  auto format = codec.outputFormat();
  auto page = Stream::payload(10).frames.substr(24);
  std::vector<uint64_t> pages{ltx::pageChecksum(1, page)};
  auto& log = store.files[key(FileKey{target, {File::SMALL_LOG, 1, 10, 1}})];
  codec.write({format.version, format.flags, 512, 1, 1, 10, 0, 1010}, ltx::databaseChecksum(512, pages),
      [&](const ltx::Page& emit) { emit(1, page); }, [&](std::string_view chunk) { log += chunk; });

  auto marker = [] { return kj::READY_NOW; };
  OpenBoundary first(target, prior, holder, slot, marker);
  auto initial = first.select(reader).wait(wait);
  const File answer{File::CUT, 11, 11, prior, Term{1}};
  KJ_REQUIRE(initial.plan.through == 10 && holder.answeredCut(target) == answer);
  auto opened = measureDatabase(reader, slot, target, prior, Handoff::SAME_PROCESS,
      bucketReadRules(), codec).wait(wait);
  KJ_REQUIRE(opened.cut == answer && opened.position.through == 10);
  holder.partnersChanged(prior, term);
  slot.term = term;
  auto dir = kj::newInMemoryDirectory(kj::systemPreciseCalendarClock());
  RecoveryJournal journal(*dir, target, term);
  const File snapshot{File::SNAPSHOT, 1, 10, term}, merged{File::MERGED_LOG, 11, 12, term};
  enum Phase { RENEWED, IDLE, MERGED };
  for (auto phase: {RENEWED, IDLE, MERGED}) {
    slot.evict();
    auto measured = measureDatabase(reader, slot, target, term, Handoff::SAME_PROCESS,
        bucketReadRules(), codec).wait(wait);
    OpenBoundary gate(target, term, holder, slot, marker);
    auto selected = gate.select(reader).wait(wait);
    auto through = phase == MERGED ? 12u : 10u;
    auto history = coldHistory(store.files, through, phase != RENEWED, false, nullptr, target);
    const auto& plan = history.plan();
    KJ_REQUIRE(measured.cut == answer && measured.position.through == through &&
        measured.position.checksum == history.checksum() && selected.plan.logs == plan.logs);
    if (phase != RENEWED) {
      KJ_REQUIRE(plan.snapshot == snapshot && store.files.contains(key(FileKey{target, answer})) &&
          plan.outsideChain == std::vector{answer});
    }
    if (phase == MERGED) {
      KJ_REQUIRE(plan.logs == std::vector{merged});
    }
    if (phase == IDLE) {
      auto other = target;
      ++other.number;
      reject([&] { journal.reopen(space, {other, answer}, history); });
      auto newer = answer;
      newer.term = term + 1;
      reject([&] { journal.reopen(space, {target, newer}, history); });
    }
    journal.reopen(space, {target, answer}, history);
    KJ_REQUIRE(journal.read().published == through);
    Disk disk;
    if (target.number) disk.registration = LiveFacet{target, term, binding};
    auto hooks = disk.hooks();
    hooks.point = {};
    hooks.prepareSnapshot = overwriteSnapshot;
    auto budget = makeNodeUploadBudget();
    RecoveredDatabase tip{through, history.checksum(), 512, 1};
    disk.recoveredPage = Stream::payload(through).frames.substr(24);
    disk.points.emplace(through, PublicationPoint{{target, term, through, 512, 1}, tip.checksum});
    pages[0] = ltx::pageChecksum(1, disk.recoveredPage);
    OwnerLog owner(target, grant, tip, {512, pages}, defaultPendingLimits(1000), disk, ltx::checksums(), *budget);
    OwnerPublication source(target, grant, disk.registration ? std::optional(binding) : std::nullopt,
        tip, holder, owner, disk, hooks);
    Uploader writer(target, term, livePolicy, store, source, codec, bucketReadRules(), ltx::checksums());
    source.firstOpen(writer, selected.objects, plan, history.fileEnds());
    slot.save(measured.position);
    gate.serve(reader, history).wait(wait);
    KJ_REQUIRE(slot.served && holder.answeredCut(target) == answer);
    if (phase == RENEWED) {
      writer.upload({target, snapshot}, {}).wait(wait);
      KJ_REQUIRE(answers.sent.empty());
    } else if (phase == IDLE) {
      std::vector<File> inputs;
      for (unsigned n: {11, 12}) {
        auto input = Stream::payload(n);
        input.frames[3] = input.frames[7] = 1;
        auto ticket = std::get<Ticket>(owner.reserve(disk.recordBytes(input)));
        auto result = owner.append(std::move(ticket), std::move(input), disk.nowMs + 999);
        disk.flushes.back()->fulfill();
        KJ_REQUIRE(result.wait(wait) == Confirmation::CONFIRMED);
        inputs.push_back({File::SMALL_LOG, n, n, term});
        writer.upload({target, inputs.back()}, {}).wait(wait);
      }
      writer.upload({target, merged}, inputs).wait(wait);
    }
  }
}

void sustainedPublication(kj::WaitScope& wait, unsigned commits, bool snapshots) {
  Stream s;
  auto hooks = s.disk.hooks();
  hooks.point = {};
  hooks.cleanup.recordOnly = true;
  hooks.cleanup.prune = [](auto&, auto*) {};
  if (snapshots) hooks.prepareSnapshot = overwriteSnapshot;
  OwnerPublication source{db, record, binding, s.recovered, s.holder, s.owner, s.disk, hooks};
  Answers answers;
  LiveStore store(answers);
  answers.first.fulfiller->fulfill();
  answers.second.fulfiller->fulfill();
  auto policy = livePolicy;
  // Any two of these one-page logs fit below the floor, any three exceed it.
  policy.snapshotFloorBytes = snapshots ? 2 * policy.singleRequestBytes + 1 : 1;
  Uploader writer(db, term, policy, store, source, ltx::codec(), bucketReadRules(), ltx::checksums());
  ReadPlan plan{};
  plan.cutChain = {cut};
  source.firstOpen(writer, {}, plan);
  for (unsigned n = 1; n <= commits; ++n) {
    auto input = Stream::payload(n);
    input.frames[3] = input.frames[7] = 1;
    auto ticket = std::get<Ticket>(s.owner.reserve(s.disk.recordBytes(input)));
    auto result = s.owner.append(std::move(ticket), std::move(input), s.disk.nowMs + 999);
    s.disk.flushes.back()->fulfill();
    expect(result.wait(wait) == Confirmation::CONFIRMED, "unconfirmed overwrite");
    s.disk.nowMs += policy.intervalMs;
    writer.tick(512, n, s.disk.nowMs, Uploader::Trigger::INTERVAL).wait(wait);
    if (snapshots) {
      // Resolve the retained bucket at every cutoff, including immediately
      // before the next snapshot. Replay and validate the actual file bytes.
      auto history = coldHistory(store.files, n, n >= 3, n + 3 > commits);
      const auto& selected = history.plan();
      KJ_REQUIRE(selected.logs.size() == n % 3 && store.files.size() == 1 + n + n / 3, n);
      if (n >= 3) {
        const auto end = n - n % 3;
        KJ_REQUIRE(selected.snapshot->end == end && history.fileEnds().at(end).unixMs == 1000 + end, n);
      }
    } else if (n % policy.mergeCount == 0 || n == policy.mergeCount * policy.mergeCount + 2) {
      auto history = coldHistory(store.files, n);
      expect(answers.sent.size() == n && store.files.size() == n + store.parts + 1,
          "missed a small log or lost record-only history");
      // After the first 64 merges the uploader can recombine level one
      // with a short suffix, shifting subsequent merge boundaries.
      if (n <= policy.mergeCount * policy.mergeCount) {
        expect(history.plan().logs.back().kind == File::MERGED_LOG, "unavailable pin starved a merge");
      }
    }
  }
  if (snapshots) {
    size_t bytes = 0;
    const auto marker = key(FileKey{db, cut});
    for (const auto& [name, body]: store.files) if (name != marker) bytes += body.size();
    fprintf(stderr, "sustained snapshot run commits=%u images=%u LTX bytes=%zu\n", commits, store.parts, bytes);
  }
}

struct SeededLogs {
  std::vector<ListedObject> listing;
  std::vector<uint64_t> pages, chain;
};

SeededLogs seedLogs(unsigned count, Disk& disk, Registry& objects, uint32_t pageCount = 1,
    bool snapshot = false) {
  SeededLogs logs;
  auto& [listing, pages, chain] = logs;
  listing.push_back({key(FileKey{db, cut})});
  auto& codec = ltx::codec();
  auto format = codec.outputFormat();
  auto& sums = ltx::checksums();
  disk.recoveredPages = pageCount;
  const auto& filler = disk.filler;
  pages.resize(pageCount);
  for (unsigned i = 2; i <= pageCount; ++i) pages[i - 1] = sums.pageChecksum(i, filler);
  chain.push_back(0);
  for (unsigned n = 1; n <= count; ++n) {
    auto kind = n == 1 && snapshot ? File::SNAPSHOT : File::SMALL_LOG;
    auto path = key(FileKey{db, {kind, n, n, term}});
    auto& body = objects.initial[path];
    auto page = Stream::payload(n).frames.substr(24);
    disk.recoveredPage = page;
    auto old = std::exchange(pages[0], sums.pageChecksum(1, page));
    chain.push_back(n == 1 ? sums.databaseChecksum(512, pages) : sums.replacePage(chain.back(), old, pages[0]));
    codec.write({format.version, format.flags, 512, pageCount, n, n, chain[n - 1], 1000 + n}, chain[n],
        [&](const ltx::Page& emit) {
      emit(1, page);
      if (n == 1) for (unsigned i = 2; i <= pageCount; ++i) emit(i, filler);
    }, [&](std::string_view b) { body.append(b); });
    listing.push_back({path, 1000, "\"v\"", body.size(), 2000});
    disk.points.emplace(n, PublicationPoint{{db, term, n, 512, pageCount}, chain[n]});
  }
  std::ranges::sort(listing, {}, &ListedObject::key);
  objects.initial.emplace(key(FileKey{db, cut}), "cut");
  return logs;
}

void mixedVersionMaintenance(kj::WaitScope& wait, bool snapshot) {
  Disk disk;
  Registry objects;
  constexpr unsigned count = 64;
  auto [listing, pages, chain] = seedLogs(count, disk, objects);
  auto image = coldHistory(objects.initial, count);
  auto budget = makeNodeUploadBudget();
  ShardOpenings holder(shard, 4, term);
  holder.answered({db, cut}, term);
  RecoveredDatabase tip{count, chain.back(), 512, 1};
  OwnerLog owner(db, record, tip, {512, pages}, defaultPendingLimits(1000), disk, ltx::checksums(), *budget);
  disk.registration = LiveFacet{db, term, binding};
  bool allowed = false;
  unsigned pins = 0;
  auto hooks = disk.hooks();
  hooks.point = {};
  hooks.compactionAllowed = [&] { return allowed; };
  hooks.prepareSnapshot = [&](uint64_t n) {
    ++pins;
    return overwriteSnapshot(n);
  };
  auto policy = livePolicy;
  if (snapshot) policy.snapshotFloorBytes = 1;
  LiveStore store(objects.replies);
  store.files = objects.initial;
  OwnerPublication source(db, record, binding, tip, holder, owner, disk, hooks);
  Uploader writer(db, term, policy, store, source, ltx::codec(), bucketReadRules(), ltx::checksums());
  source.firstOpen(writer, listing, image.plan(), image.fileEnds());
  kj::TimerImpl timer{kj::origin<kj::TimePoint>()};
  OwnerMaintenance task(source, writer, policy);
  std::string failure;
  task.start(timer, [&](kj::Exception&& e) { failure = e.getDescription().cStr(); });
  auto advance = [&](unsigned seconds) {
    disk.nowMs += seconds * 1000;
    timer.advanceTo(timer.now() + seconds * kj::SECONDS);
    wait.poll();
    task.exclusive([] { return kj::READY_NOW; }).wait(wait);
    KJ_REQUIRE(failure.empty(), failure.c_str());
  };
  advance(1);
  advance(29);
  KJ_REQUIRE(!pins && store.refetched.empty() && !store.parts && store.files == objects.initial);
  // No write, reopen or restart. Only the member view changes.
  allowed = true;
  advance(30);
  task.stop();
  task.join().wait(wait);
  auto kind = snapshot ? File::SNAPSHOT : File::MERGED_LOG;
  KJ_REQUIRE(pins == unsigned(snapshot) && store.files.contains(key(FileKey{db, {kind, 1, count, term}})));
  KJ_REQUIRE(coldHistory(store.files, count, snapshot).checksum() == chain.back());
  owner.stopConfirming();
}

void openingSlots(kj::WaitScope& wait) {
  kj::TimerImpl timer{kj::origin<kj::TimePoint>()};
  auto budget = makeNodeUploadBudget();
  auto policy = livePolicy;
  policy.snapshotFloorBytes = 1;  // Due by bytes even on the old policy.
  constexpr unsigned count = 129;
  Disk seed;
  Registry objects;
  auto logs = seedLogs(count, seed, objects);
  auto image = coldHistory(objects.initial, count);
  auto close = kj::newPromiseAndFulfiller<void>();
  auto done = close.promise.fork();
  std::vector<OwnerMaintenance*> tasks;
  bool sqliteOpen = true;
  std::array<unsigned, 3> active{};
  unsigned total = 0, published = 0, denied = 0, errors = 0;
  auto open = [&](unsigned id) -> kj::Promise<void> {
    const auto tenant = id / 5;
    Database scope{db.object, db.number + id};
    Disk disk;
    disk.points = seed.points;
    disk.recoveredPage = seed.recoveredPage;
    disk.registration = LiveFacet{scope, term, binding};
    ShardOpenings holder(shard, 4, term);
    holder.answered({scope, cut}, term);
    RecoveredDatabase tip{count, logs.chain.back(), 512, 1};
    OwnerLog owner(scope, record, tip, {512, logs.pages}, defaultPendingLimits(1000), disk,
        ltx::checksums(), *budget);
    auto hooks = disk.hooks();
    hooks.point = {};
    hooks.tenantId = std::to_string(tenant);
    hooks.cleanup.recordOnly = true;
    hooks.snapshotSlotDenied = [&] { ++denied; };
    hooks.prepareSnapshot = [&](uint64_t n) -> kj::Promise<UploadSource::Snapshot> {
      if (!sqliteOpen) co_return UploadSource::Snapshot{};
      ++active[tenant];
      ++total;
      KJ_DEFER(--active[tenant]; --total);
      KJ_REQUIRE(active[tenant] <= 2 && total <= 4);
      // Reproduce the observed tenant: both slots free two seconds later.
      co_await timer.afterDelay(id < 2 ? 2 * kj::SECONDS : 500 * kj::MILLISECONDS);
      co_return co_await overwriteSnapshot(n);
    };
    Answers answers;
    LiveStore store(answers);
    store.listed = scope;
    store.files.clear();
    auto listing = logs.listing;
    for (auto& item: listing) {
      auto& bytes = objects.initial.at(item.key);
      item.key.replace(0, databasePrefix(db).size(), databasePrefix(scope));
      store.files.emplace(item.key, bytes);
    }
    OwnerPublication source(scope, record, binding, tip, holder, owner, disk, hooks);
    Uploader writer(scope, term, policy, store, source, ltx::codec(), bucketReadRules(), ltx::checksums());
    source.firstOpen(writer, listing, image.plan(), image.fileEnds());
    OwnerMaintenance task(source, writer, policy);
    tasks.push_back(&task);
    task.start(timer, [&](kj::Exception&& error) { ++errors; KJ_LOG(ERROR, error); });
    co_await done.addBranch();
    task.stop();
    co_await task.join();
    if (store.files.contains(key(FileKey{scope, {File::SNAPSHOT, 1, count, term}}))) ++published;
    owner.stopConfirming();
  };
  std::vector<kj::Promise<void>> owners;
  for (unsigned id = 0; id < 15; ++id) owners.push_back(open(id).eagerlyEvaluate([](kj::Exception&& error) {
    KJ_LOG(ERROR, error);
    kj::throwRecoverableException(kj::mv(error));
  }));
  wait.poll();
  KJ_REQUIRE(tasks.size() == owners.size(), tasks.size());
  for (unsigned step = 1; step <= 19; ++step) {
    timer.advanceTo(timer.now() + 500 * kj::MILLISECONDS);
    wait.poll();
    if (step == 2) { KJ_REQUIRE(total == 4 && active[0] == 2, total); }
    if (step % 2) for (size_t i = step < 6 ? 2 : 0; i < tasks.size(); ++i)
      tasks[i]->exclusive([] { return kj::READY_NOW; }).wait(wait);
  }
  sqliteOpen = false;
  timer.advanceTo(kj::origin<kj::TimePoint>() + 30 * kj::SECONDS);
  wait.poll();
  for (auto task: tasks) task->exclusive([] { return kj::READY_NOW; }).wait(wait);
  close.fulfiller->fulfill();
  for (auto& owner: owners) owner.wait(wait);
  KJ_REQUIRE(!errors && published == owners.size() && denied == owners.size() - 4, errors, published, denied);
}

enum class MaintenanceCase { SNAPSHOT, STOP, RECORD, OPEN, TINY, READER, DEADLINE, SLOW, DECODED, ENCODED,
  COUNT, RUN, STREAM, MERGE, STOP_MERGE, STOP_REPLAY,
  STOP_OUTPUT, STOP_STARTED };

void maintenanceHistory(kj::WaitScope& wait, MaintenanceCase mode) {
  const bool deadline = mode == MaintenanceCase::DEADLINE;
  const bool reader = mode == MaintenanceCase::READER || deadline;
  const bool byCount = mode == MaintenanceCase::COUNT;
  const bool run = mode == MaintenanceCase::RUN;
  const bool streaming = mode == MaintenanceCase::STREAM;
  const bool tiny = mode == MaintenanceCase::TINY || reader || byCount;
  const bool stop = mode == MaintenanceCase::STOP;
  const bool output = mode == MaintenanceCase::STOP_OUTPUT || mode == MaintenanceCase::STOP_STARTED;
  const bool encoded = mode == MaintenanceCase::ENCODED;
  const bool oversized = encoded || mode == MaintenanceCase::DECODED;
  const bool merge = output || mode == MaintenanceCase::MERGE || mode == MaintenanceCase::STOP_MERGE ||
      mode == MaintenanceCase::STOP_REPLAY || mode == MaintenanceCase::SLOW;
  const unsigned count = streaming ? 130 : run ? 3003 :
      oversized || byCount ? 3001 : tiny ? 3000 : 5000 + unsigned(merge);
  Disk disk;
  if (encoded || streaming) {
    std::mt19937 random(1024);
    for (auto& ch: disk.filler) ch = char(random());
  }
  Registry objects;
  ShardOpenings holder(shard, 4, term);
  holder.answered({db, cut}, term);
  const unsigned mib = streaming ? 12 : oversized ? 36 : byCount ? 100 : (merge || run) ? 257 : tiny ? 1 : 0;
  const unsigned pageCount = mib ? mib * 2048 : 1;
  auto [listing, pages, chain] = seedLogs(count, disk, objects, pageCount, merge || streaming);
  auto image = coldHistory(objects.initial, count, merge || streaming, true, &disk);
  auto& codec = ltx::codec();
  auto& sums = ltx::checksums();
  auto budget = makeNodeUploadBudget();
  RecoveredDatabase tip{count, chain.back(), 512, disk.recoveredPages};
  OwnerLog owner(db, record, tip, {512, pages}, defaultPendingLimits(1000), disk, sums, *budget);
  disk.registration = LiveFacet{db, term, binding};
  auto hooks = disk.hooks();
  hooks.point = {};
  hooks.cleanup.recordOnly = true;
  hooks.prepareSnapshot = overwriteSnapshot;
  unsigned pins = 0;
  if (streaming) {
    // A 12 MiB image cannot be staged in this tenant's 1 MiB share.
    // Lose the live reader as soon as the first part reaches the store.
    auto pool = std::make_shared<UploadScratch>(2 << 20, 1 << 20);
    std::atomic<bool> lost = false;
    hooks.prepareSnapshot = [&](uint64_t n) -> kj::Promise<UploadSource::Snapshot> {
      if (++pins > 1) co_return UploadSource::Snapshot{};
      co_return [&, n](const UploadSource::Visit& visit) {
        visit({3, 0, 512, pageCount, 1, n, 0, 0}, [&, n](const ltx::Page& emit) {
          emit(1, Stream::payload(n).frames.substr(24));
          for (unsigned i = 2; i <= pageCount; ++i) {
            if (lost) throw KJ_EXCEPTION(DISCONNECTED, "reader closed during second part");
            emit(i, disk.filler);
          }
        });
      };
    };
    Answers answers;
    auto open = [&](LiveStore& store) {
      OwnerPublication source(db, record, binding, tip, holder, owner, disk, hooks);
      Uploader writer(db, term, livePolicy, store, source, codec, bucketReadRules(), sums, pool);
      source.firstOpen(writer, listing, image.plan(), image.fileEnds());
      writer.tick(uint64_t(pageCount) * 512, count, disk.nowMs, Uploader::Trigger::COMPACTION_ONLY).wait(wait);
    };
    LiveStore first(answers);
    first.files = std::move(objects.initial);
    first.onPart = [&](FileKey file) {
      KJ_REQUIRE(file.file.kind == File::SNAPSHOT && !pool->reserved());
      lost = true;
    };
    auto failure = kj::runCatchingExceptions([&] { open(first); });
    KJ_REQUIRE(KJ_REQUIRE_NONNULL(failure).getDescription().contains("reader closed during second part"));
    KJ_REQUIRE(first.parts == 1 && first.staged.size() == (8u << 20) && first.files.size() == listing.size());
    LiveStore next(answers);
    next.files = std::move(first.files);
    open(next);
    KJ_REQUIRE(pins == 1 && next.files.contains(key(FileKey{db, {File::MERGED_LOG, 2, count, term}})), pins);
    KJ_REQUIRE(coldHistory(next.files, count, true, true, &disk).checksum() == chain.back());
    owner.stopConfirming();
    return;
  }
  if (tiny || oversized) {
    uint64_t bytes = 0;
    for (auto& file: listing) bytes += file.size;
    if (tiny) {
      KJ_REQUIRE(bytes < (byCount ? uint64_t(pageCount) * 512 : livePolicy.snapshotFloorBytes) &&
          image.plan().logs.size() == count);
    }
    hooks.prepareSnapshot = [&](uint64_t n) -> kj::Promise<UploadSource::Snapshot> {
      ++pins;
      if (reader && pins <= 2) co_return UploadSource::Snapshot{};
      co_return [n, pageCount, oversized](const UploadSource::Visit& visit) {
        visit({3, 0, 512, pageCount, 1, n, 0, 0}, [n, pageCount, oversized](const ltx::Page& emit) {
          emit(1, Stream::payload(n).frames.substr(24));
          if (oversized) throw KJ_EXCEPTION(DISCONNECTED, "reader closed during copy");
          const std::string page(512, 'x');
          for (unsigned i = 2; i <= pageCount; ++i) emit(i, page);
        });
      };
    };
  }
  // Hold a covered-file proof past the next deadline or close.
  // For merges, stop inside input one, the absent output HEAD or
  // the first already admitted multipart request.
  struct SampleStore final: LiveStore {
    kj::PromiseFulfillerPair<void>& entered;
    kj::PromiseFulfillerPair<void>& gate;
    SampleStore(Answers& answers, kj::PromiseFulfillerPair<void>& entered, kj::PromiseFulfillerPair<void>& gate)
        : LiveStore(answers), entered(entered), gate(gate) {}
    bool holdOutput = false, holdBegin = false;
    Disk* slow = nullptr;
    unsigned skipThrough = 0;
    unsigned firstHeads = 0, firstMs = 0;
    void charge(const FileKey& file, bool head) {
      if (!slow || file.file.kind != File::SMALL_LOG) return;
      KJ_REQUIRE(file.file.start > skipThrough, file.file.start, head);
      slow->nowMs += 14;
      if (file.file.start == 1) {
        firstHeads += head;
        firstMs += 14;
      }
    }
    kj::Promise<std::string> range(FileKey file, uint64_t start, uint64_t size, std::string tag) override {
      charge(file, false);
      return LiveStore::range(file, start, size, std::move(tag));
    }
    unsigned hold = 0, checks = 0, latest = 0, begins = 0;
    kj::Promise<std::string> begin(FileKey file) override {
      ++begins;
      auto id = co_await LiveStore::begin(file);
      if (holdBegin) {
        entered.fulfiller->fulfill();
        co_await gate.promise;
      }
      co_return id;
    }
    kj::Promise<std::optional<ListedObject>> probe(FileKey file) override {
      // Publishing first probes the absent target. Count only reads
      // of existing inputs and witnesses against the sample.
      charge(file, true);
      if ((files.contains(key(file)) && ++checks == hold) ||
          (holdOutput && file.file.kind == File::MERGED_LOG)) {
        entered.fulfiller->fulfill();
        co_await gate.promise;
      }
      latest = 0;
      co_return co_await LiveStore::probe(file);
    }
  };
  Answers answers;
  answers.first.fulfiller->fulfill();
  auto entered = kj::newPromiseAndFulfiller<void>();
  auto gate = kj::newPromiseAndFulfiller<void>();
  SampleStore store(answers, entered, gate);
  store.holdOutput = mode == MaintenanceCase::STOP_OUTPUT;
  store.holdBegin = mode == MaintenanceCase::STOP_STARTED;
  if (mode == MaintenanceCase::SNAPSHOT || stop || mode == MaintenanceCase::STOP_MERGE) store.hold = 1;
  unsigned proofs = 0, reports = 0;
  disk.onLatest = [&] { ++store.latest; };
  if (testRecordCleanup()) hooks.cleanup.prune = [&](const FileKey&, const File* cover) {
    if (cover) {
      KJ_REQUIRE(store.latest == 1 && cover->kind == File::SNAPSHOT);
      ++proofs;
    } else {
      ++reports;
      KJ_REQUIRE(proofs == reports);
    }
  };
  store.files = std::move(objects.initial);
  auto policy = livePolicy;
  if (!merge && !oversized && !byCount && !run && mode != MaintenanceCase::TINY) policy.snapshotFloorBytes = 1;
  if (deadline) policy.intervalMs = 2500;
  if (mode == MaintenanceCase::SLOW || oversized || run) {
    if (oversized) {
      auto bytes = store.files.at(key(one)).size();
      KJ_REQUIRE((bytes > (32ull << 20)) == encoded && bytes < (64ull << 20), bytes);
    }
    store.slow = &disk;
    auto failCopy = [&] {
      OwnerPublication source(db, record, binding, tip, holder, owner, disk, hooks);
      Uploader writer(db, term, policy, store, source, codec, bucketReadRules(), sums);
      source.firstOpen(writer, listing, image.plan(), image.fileEnds());
      auto attempts = pins, uploads = store.begins;
      reject([&] {
        writer.tick(uint64_t(pageCount) * 512, count, disk.nowMs, Uploader::Trigger::COMPACTION_ONLY).wait(wait);
      });
      KJ_REQUIRE(pins == attempts + 1 && store.begins == uploads);
    };
    for (unsigned use = 1; use <= 3; ++use) {
      if (oversized) failCopy();
      if (run) {
        // Only the sizes in the listing can drive this decision. No
        // request for the first three files is allowed during the turn.
        constexpr unsigned sizes[] = {25, 30, 28};
        store.skipThrough = 3;
        for (unsigned n = 1; n <= 3; ++n) {
          auto path = key(FileKey{db, {File::SMALL_LOG, n, n, term}});
          std::ranges::find(listing, path, &ListedObject::key)->size = sizes[n - 1] << 20;
        }
      }
      OwnerPublication source(db, record, binding, tip, holder, owner, disk, hooks);
      Uploader writer(db, term, policy, store, source, codec, bucketReadRules(), sums);
      source.firstOpen(writer, listing, image.plan(), image.fileEnds());
      disk.nowMs = 1000 + (use - 1) * 12000;
      auto start = disk.nowMs;
      auto before = store.firstMs;
      writer.tick(uint64_t(disk.recoveredPages) * 512, count, start,
          Uploader::Trigger::COMPACTION_ONLY).wait(wait);
      auto cost = disk.nowMs - start - (store.firstMs - before);
      KJ_REQUIRE(store.firstHeads == unsigned(mode == MaintenanceCase::DECODED) &&
          cost == 179 * 28 && store.refetched.size() == use * 179 + store.firstHeads && store.parts == use,
          use, store.firstHeads, cost, store.refetched.size(), store.parts);
      // A new owner with the original listing cannot rely on the first
      // merge to exclude older inputs. Stop at its first input probe.
      if (use == 1 && mode == MaintenanceCase::DECODED) {
        failCopy();
        OwnerPublication again(db, record, binding, tip, holder, owner, disk, hooks);
        Uploader reopened(db, term, policy, store, again, codec, bucketReadRules(), sums);
        again.firstOpen(reopened, listing, image.plan(), image.fileEnds());
        store.hold = store.checks + 1;
        auto pending = reopened.tick(uint64_t(pageCount) * 512, count, start, Uploader::Trigger::COMPACTION_ONLY);
        KJ_REQUIRE(!pending.poll(wait) && store.checks == store.hold && store.firstHeads == 1);
      }
      image = coldHistory(store.files, count, merge, true, &disk);
      auto small = std::ranges::count(image.plan().logs, File::SMALL_LOG, &File::kind);
      KJ_REQUIRE(image.checksum() == chain.back() && small == count - unsigned(merge) - use * 179, small);
      listing.clear();
      for (auto& [path, body]: store.files) listing.push_back({path, 1000, "\"v\"", body.size(), 2000});
    }
    owner.stopConfirming();
    return;
  }
  const bool replay = mode == MaintenanceCase::STOP_REPLAY;
  bool replaying = false;
  hooks.verifyHistory = [&]() -> kj::Promise<std::shared_ptr<const PriorHistory>> {
    KJ_REQUIRE(replay);
    replaying = true;
    KJ_DEFER(replaying = false);
    entered.fulfiller->fulfill();
    co_await gate.promise;
    co_return std::make_shared<const PriorHistory>(PriorHistory{image, listing});
  };
  OwnerPublication source(db, record, binding, tip, holder, owner, disk, hooks);
  Uploader writer(db, term, policy, store, source, codec, bucketReadRules(), sums);
  source.firstOpen(writer, listing, image.plan(), replay ? FileEnds{} : image.fileEnds());
  kj::TimerImpl timer{kj::origin<kj::TimePoint>()};
  OwnerMaintenance task(source, writer, policy);
  std::string failure;
  auto held = entered.promise.fork();
  auto tick = [&](uint64_t ms) {
    disk.nowMs += ms;
    timer.advanceTo(timer.now() + int64_t(ms) * kj::MILLISECONDS);
    wait.poll();
    // Allow staging workers to finish, unless the proof is held.
    task.exclusive([] { return kj::READY_NOW; }).exclusiveJoin(held.addBranch()).wait(wait);
    KJ_REQUIRE(failure.empty(), failure.c_str());
  };
  task.start(timer, [&](kj::Exception&& e) { failure = e.getDescription().cStr(); });
  if (tiny || mode == MaintenanceCase::OPEN || merge) {
    tick(replay ? policy.intervalMs : 1000);
    if (reader) {
      tick(1000);
      KJ_REQUIRE(pins == 2 && store.refetched.empty() && !store.parts, pins);
      tick(deadline ? 500 : 1000);
    }
    if (tiny) {
      KJ_REQUIRE(pins == (reader ? 3u : 1u) &&
          store.refetched.empty() && store.begins == 1 && store.parts, pins, store.refetched.size(), store.parts);
      auto cold = coldHistory(store.files, count, true, true, &disk);
      KJ_REQUIRE(cold.plan().logs.empty() && cold.plan().snapshot->end == count && cold.checksum() == chain.back());
    }
    if (mode == MaintenanceCase::MERGE) {
      // Follow the selected prefix while every old file remains listed.
      for (unsigned first = 2; first <= count; first += 512) {
        const auto last = std::min(count, first + 511);
        KJ_REQUIRE(store.refetched.size() == last - 1, first, store.refetched.size());
        KJ_REQUIRE(store.files.contains(key(FileKey{db, {File::MERGED_LOG, first, last, term}})));
        if (last < count) tick(policy.intervalMs);
      }
    }
    KJ_REQUIRE(replaying == replay);
    if (output) { KJ_REQUIRE(task.busy() && !store.parts); }
    task.stop();
    wait.poll();
    const bool released = !replaying;
    gate.fulfiller->fulfill();
    task.join().wait(wait);
    KJ_REQUIRE(failure.empty(), failure.c_str());
    if (tiny || mode == MaintenanceCase::OPEN) {
      KJ_REQUIRE(store.scans == unsigned(deadline) && store.heads == 1 && store.refetched.empty() &&
          store.files.contains(key(FileKey{db, {File::SNAPSHOT, 1, count, term}})), store.heads);
    } else if (output) {
      const auto started = unsigned(mode == MaintenanceCase::STOP_STARTED);
      KJ_REQUIRE(store.refetched.size() == 512 && store.heads == 513 &&
          store.begins == started && store.parts == started && store.files.size() == count + 1 + started,
          store.begins, store.parts);
    } else if (mode != MaintenanceCase::MERGE) {
      KJ_REQUIRE(released && store.heads == unsigned(!replay) && store.refetched.size() <= 1 &&
          !store.parts && store.files.size() == count + 1, released, store.heads, store.refetched.size(), store.parts);
    }
    owner.stopConfirming();
    KJ_REQUIRE(owner.drained());
    return;
  }
  tick(policy.intervalMs);
  if (mode == MaintenanceCase::SNAPSHOT) {
    auto input = Stream::payload(count + 1);
    input.frames[3] = input.frames[7] = 1;
    auto ticket = std::get<Ticket>(owner.reserve(disk.recordBytes(input)));
    auto answer = owner.append(std::move(ticket), std::move(input), disk.nowMs + 999);
    disk.flushes.back()->fulfill();
    expect(answer.wait(wait) == Confirmation::CONFIRMED, "waiting commit was not confirmed");
    tick(policy.intervalMs);
  }
  const auto end = count + (mode == MaintenanceCase::SNAPSHOT);
  KJ_REQUIRE(store.files.contains(key(FileKey{db, {File::SNAPSHOT, 1, end, term}})), store.checks);
  const auto scans = store.scans, latest = store.latest;
  if (mode == MaintenanceCase::SNAPSHOT) {
    for (unsigned n = 0; n < 3; ++n) tick(policy.idleMs);
    KJ_REQUIRE(store.scans == scans && store.latest == latest && !store.expiryLists);
  }
  task.stop();
  auto joined = task.join();
  const bool closed = joined.poll(wait);
  gate.fulfiller->fulfill();
  joined.wait(wait);
  KJ_REQUIRE(failure.empty() && closed, failure.c_str(), store.checks);
  const auto expected = mode == MaintenanceCase::RECORD ? count + 1 : 0;
  KJ_REQUIRE(store.checks == expected && reports == expected && store.heads == reports + store.parts,
      store.checks, store.heads, reports);
  KJ_REQUIRE(scans == store.parts && store.files.size() == count + (end == count ? 2 : 4));
  if (stop) {
    auto reopened = coldHistory(store.files, count, true);
    KJ_REQUIRE(reopened.plan().logs.empty() && reopened.plan().snapshot->end == count);
  }
  owner.stopConfirming();
  KJ_REQUIRE(owner.drained());
}

void idleReopen(kj::WaitScope& wait, bool pressure = false) {
  // At exactly 128 the idle facet still exercises the merge and its opening sweep.
  const unsigned count = pressure ? 66'536 : 128;
  Disk disk;
  Registry objects;
  ShardOpenings holder(shard, 4, term);
  holder.answered({db, cut}, term);
  auto [listing, pages, chain] = seedLogs(count, disk, objects);
  auto image = coldHistory(objects.initial, count);
  auto& codec = ltx::codec();
  auto& sums = ltx::checksums();
  if (pressure) {
    // The first timer pass must compact the inherited prefix and cover
    // the waiting commit, without appending a small log first.
    auto budget = makeNodeUploadBudget();
    RecoveredDatabase tip{count, chain.back(), 512, 1};
    OwnerLog owner(db, record, tip, {512, pages}, defaultPendingLimits(1000), disk, sums, *budget);
    disk.registration = LiveFacet{db, term, binding};
    auto hooks = disk.hooks();
    hooks.point = {};
    hooks.cleanup.recordOnly = true;
    hooks.prepareSnapshot = overwriteSnapshot;
    Answers answers;
    answers.first.fulfiller->fulfill();
    LiveStore store(answers);
    store.files = std::move(objects.initial);
    OwnerPublication source(db, record, binding, tip, holder, owner, disk, hooks);
    Uploader writer(db, term, livePolicy, store, source, codec, bucketReadRules(), sums);
    source.firstOpen(writer, listing, image.plan(), image.fileEnds());
    auto input = Stream::payload(count + 1);
    input.frames[3] = input.frames[7] = 1;
    auto ticket = std::get<Ticket>(owner.reserve(disk.recordBytes(input)));
    auto answer = owner.append(std::move(ticket), std::move(input), disk.nowMs + 999);
    disk.flushes.back()->fulfill();
    expect(answer.wait(wait) == Confirmation::CONFIRMED, "waiting commit was not confirmed");
    kj::TimerImpl timer{kj::origin<kj::TimePoint>()};
    OwnerMaintenance task(source, writer, livePolicy);
    std::string failure;
    task.start(timer, [&](kj::Exception&& e) { failure = e.getDescription().cStr(); });
    disk.nowMs += livePolicy.intervalMs;
    timer.advanceTo(timer.now() + int64_t(livePolicy.intervalMs) * kj::MILLISECONDS);
    wait.poll();
    task.stop();
    task.join().wait(wait);
    KJ_REQUIRE(failure.empty(), failure.c_str());
    KJ_REQUIRE(answers.sent.empty() && store.files.size() == count + 2);
    KJ_REQUIRE(source.settledAt(count + 1));
    owner.stopConfirming();
    KJ_REQUIRE(owner.drained());
    auto replay = coldHistory(store.files, count + 1, true);
    KJ_REQUIRE(replay.plan().logs.empty() && replay.plan().snapshot->end == count + 1);
    return;
  }
  // Local reuse at the tip skipped all earlier files. The endpoint alone
  // suffices to append. A merge also needs its predecessor and input ends.
  {
    Stream local(count);
    local.disk.registration = LiveFacet{db, term, binding};
    auto hooks = local.disk.hooks();
    hooks.point = {};
    unsigned reads = 0;
    hooks.verifyHistory = [&]() -> kj::Promise<std::shared_ptr<const PriorHistory>> {
      if (++reads == 1) co_return nullptr;
      co_return std::make_shared<const PriorHistory>(PriorHistory{image, listing});
    };
    RecoveredDatabase tip{count, chain.back(), 512, 1};
    OwnerPublication source(db, record, binding, tip, local.holder, local.owner, local.disk, hooks);
    source.firstOpen(local.writer, listing, image.plan());
    KJ_REQUIRE(source.chainChecksum(db, count) == chain.back() && reads == 0);
    auto tail = std::span(image.plan().logs).last(2);
    File lastTwo{File::MERGED_LOG, count - 1, count, term};
    KJ_REQUIRE(!source.canCompactWithoutReplay(lastTwo, tail));
    reject([&] { source.prepareMerge(count - 2, tail).wait(wait); });
    reject([&] { source.chainChecksum(db, count - 1); });
    source.prepareMerge(count - 2, tail).wait(wait);
    source.prepareMerge(count - 2, tail).wait(wait);
    KJ_REQUIRE(reads == 2 && source.canCompactWithoutReplay(lastTwo, tail) &&
        source.chainChecksum(db, count - 2) == chain[count - 2] &&
        source.chainChecksum(db, count - 1) == chain[count - 1]);
  }
  // A receipt-only reopen has a verified checksum but no commit time.
  // Resolve it from the selected files before staging a live image.
  for (bool tipOnly: {false, true}) {
    Stream local(count);
    local.disk.registration = LiveFacet{db, term, binding};
    auto hooks = local.disk.hooks();
    hooks.point = {};
    hooks.cleanup.recordOnly = true;
    unsigned reports = 0;
    hooks.cleanup.prune = [&](const FileKey& victim, const File* cover) {
      if (!cover && victim.file.kind == File::SMALL_LOG) ++reports;
    };
    unsigned reads = 0;
    hooks.verifyHistory = [&]() -> kj::Promise<std::shared_ptr<const PriorHistory>> {
      ++reads;
      co_return std::make_shared<const PriorHistory>(PriorHistory{image, listing});
    };
    hooks.prepareSnapshot = [count](uint64_t position) -> kj::Promise<UploadSource::Snapshot> {
      KJ_REQUIRE(position == count);
      return overwriteSnapshot(position);
    };
    RecoveredDatabase tip{count, chain.back(), 512, 1};
    OwnerPublication source(db, record, binding, tip, local.holder, local.owner, local.disk, hooks);
    Answers answers;
    LiveStore store(answers);
    store.files = objects.initial;
    auto policy = livePolicy;
    policy.snapshotFloorBytes = 1;
    Uploader writer(db, term, policy, store, source, ltx::codec(), bucketReadRules(), ltx::checksums());
    source.firstOpen(writer, listing, image.plan(), tipOnly ? FileEnds{} : image.fileEnds());
    FileKey atTip{db, {File::SNAPSHOT, 1, count, term}};
    if (tipOnly) {
      writer.tick(512, count, 0, Uploader::Trigger::COMPACTION_ONLY).wait(wait);
      KJ_REQUIRE(!reads && !store.scans && !store.parts, "opening turn re-listed a reused tip");
    }
    writer.upload(atTip, {}).wait(wait);
    KJ_REQUIRE(reads == unsigned(tipOnly) && store.files.size() == count + 2 && reports == count,
        reads, tipOnly, store.files.size(), reports);
    auto replay = coldHistory(store.files, count, true);
    KJ_REQUIRE(replay.plan().logs.empty() && replay.plan().snapshot == atTip.file &&
        replay.fileEnds().at(count).unixMs == 1000 + count && replay.checksum() == chain.back());
  }
  auto budget = makeNodeUploadBudget();
  auto hooks = disk.hooks();
  hooks.point = {};
  hooks.cleanup.recordOnly = true;
  OwnerStreamFor<Registry> stream(image, record, binding, holder, objects,
      {objects.format, std::string(32, 'b')}, disk, *budget, defaultPendingLimits(1000),
      livePolicy, hooks, {{count, chain.back(), 512, 1}, {512, pages}}, listing);
  kj::TimerImpl timer{kj::origin<kj::TimePoint>()};
  unsigned errors = 0;
  auto& task = stream.startMaintenance(timer, [&](kj::Exception&& e) { ++errors; KJ_LOG(ERROR, e); });
  disk.nowMs += livePolicy.intervalMs;
  timer.advanceTo(timer.now() + 30 * kj::SECONDS);
  wait.poll();
  // A poll can leave the merge on a staging worker. Join the ongoing
  // pass before checking the still-live stream.
  task.exclusive([]() -> kj::Promise<void> { return kj::READY_NOW; }).wait(wait);
  expect(stream.cacheReady(), "settled publication missing from cache preview");
  stream.stop();
  expect(!stream.cacheReady(), "stopped writer still offered for eviction");
  task.join().wait(wait);
  FileKey merged{db, {File::MERGED_LOG, 1, count, term}};
  expect(!errors && disk.flushes.empty() && objects.reads == 1 && objects.store->scans >= 2 &&
      objects.store->files.contains(key(merged)), "unwritten facet skipped registration or merge");
  auto cold = coldHistory(objects.store->files, count);
  expect(cold.plan().logs == std::vector{merged.file}, "merged history not selected");
}

uint64_t peakBytes() {
  rusage usage{};
  KJ_SYSCALL(getrusage(RUSAGE_SELF, &usage));
#ifdef __APPLE__
  return usage.ru_maxrss;
#else
  return uint64_t(usage.ru_maxrss) * 1024;
#endif
}

// Keep the bucket on disk so its retained copies do not count toward
// the uploader's peak resident set. Run the benchmarks in fresh processes.
enum class Load { BUSY, OVERSIZED, SINGLE_FIT, RANDOM_HISTORY, COMPRESSED_HISTORY };
void largeMerges(kj::WaitScope& wait, Load load) {
  Answers answers;
  struct Bucket final: LiveStore {
    using LiveStore::LiveStore;
    std::unique_ptr<FILE, decltype(&fclose)> file{std::tmpfile(), fclose};
    struct Extent { uint64_t offset, size; };
    std::map<std::string, Extent> index{{key(FileKey{db, cut}), {0, 3}}};
    uint64_t offset = 0, small = 0, merged = 0, beginAt = 0, mergedThrough = 0;
    ReadPlan selected() const {
      auto planner = bucketReadRules().newPlanner();
      do {
        for (const auto& [path, extent]: index) {
          auto name = std::string_view(path).substr(databasePrefix(db).size());
          planner->add({&name, 1});
        }
      } while (planner->repeat());
      return std::get<ReadPlan>(planner->finish());
    }
    void append(const std::string& bytes) {
      KJ_REQUIRE(file.get() != nullptr && !fseeko(file.get(), offset, SEEK_SET));
      KJ_REQUIRE(fwrite(bytes.data(), 1, bytes.size(), file.get()) == bytes.size());
      offset += bytes.size();
    }
    kj::Promise<CreateResult> createSmallLog(FileKey id, std::string bytes) override {
      KJ_REQUIRE(index.emplace(key(id), Extent{offset, bytes.size()}).second);
      small += bytes.size();
      append(bytes);
      return CreateResult{true, 200};
    }
    ListedObject listed(const std::string& path) {
      return {path, 1000, "\"v\"", index.at(path).size, 2000};
    }
    kj::Promise<ObjectListingPage> list(Database, std::string cursor) override {
      KJ_REQUIRE(cursor.empty());
      ObjectListingPage page;
      for (auto& [path, extent]: index) page.objects.push_back(listed(path));
      co_return page;
    }
    kj::Promise<std::optional<ListedObject>> probe(FileKey id) override {
      if (!index.contains(key(id))) co_return std::nullopt;
      co_return listed(key(id));
    }
    kj::Promise<std::string> range(FileKey id, uint64_t from, uint64_t size, std::string tag) override {
      auto loc = index.at(key(id));
      KJ_REQUIRE(tag == "\"v\"" && from + size <= loc.size && !fseeko(file.get(), loc.offset + from, SEEK_SET));
      std::string bytes(size, 0);
      KJ_REQUIRE(fread(bytes.data(), 1, size, file.get()) == size);
      co_return bytes;
    }
    kj::Promise<std::string> begin(FileKey) override {
      beginAt = offset;
      co_return std::string("id");
    }
    kj::Promise<std::string> part(FileKey, std::string, uint32_t, std::string bytes) override {
      append(bytes);
      co_return std::string("tag");
    }
    kj::Promise<void> complete(FileKey id, std::string, std::vector<std::string>) override {
      auto size = offset - beginAt;
      KJ_REQUIRE(index.emplace(key(id), Extent{beginAt, size}).second);
      KJ_REQUIRE(id.file.kind == File::MERGED_LOG && size <= 33 * 1024 * 1024);
      KJ_REQUIRE(id.file.start == mergedThrough + 1, "repeated or missing input range");
      mergedThrough = id.file.end;
      merged += size;
      fprintf(stderr, "%s bytes=%llu peak=%llu\n", fileName(id.file).c_str(),
          (unsigned long long)size, (unsigned long long)peakBytes());
      return kj::READY_NOW;
    }
  } bucket(answers);
  Disk disk;
  ShardOpenings holder(shard, 4, term);
  holder.answered({db, cut}, term);
  auto budget = makeNodeUploadBudget();
  RecoveredDatabase empty{0, 0, 4096, 0};
  OwnerLog log(db, record, empty, {4096, {}}, defaultPendingLimits(1000), disk, ltx::checksums(), *budget);
  auto hooks = disk.hooks();
  hooks.point = {};
  hooks.cleanup.recordOnly = true;
  hooks.cleanup.prune = [](auto&, auto*) {};
  OwnerPublication source(db, record, binding, empty, holder, log, disk, hooks);
  auto policy = livePolicy;
  policy.singleRequestBytes = 68u << 20;
  if (load == Load::OVERSIZED || load == Load::SINGLE_FIT) {
    policy.mergeCount = 2;
    bucket.mergedThrough = 1;  // Only [1,1] is too large on its own.
  }
  Uploader writer(db, term, policy, bucket, source, ltx::codec(), bucketReadRules(), ltx::checksums());
  ReadPlan plan{};
  plan.cutChain = {cut};
  source.firstOpen(writer, {}, plan);
  std::mt19937 generator(949);
  uint32_t count = 0;
  const bool busy = load == Load::BUSY;
  const bool oversized = load == Load::OVERSIZED || load == Load::SINGLE_FIT;
  const bool compressible = load != Load::RANDOM_HISTORY;
  const unsigned commits = busy ? 256 : oversized ? 3 : 196;
  size_t peakSelected = 0;
  for (unsigned n = 1; n <= commits; ++n) {
    CommitFrames input{int64_t(1000 + n * policy.intervalMs), 4096, {}};
    // Leave room for one page of the crossing file. Its partially
    // decoded pages must never leak into the preceding merge.
    auto frames = busy ? (n == 1 ? 255u : 256u) :
        oversized ? (n == 1 ? (load == Load::SINGLE_FIT ? 8192u : 8193u) : 256u) : (n <= 64 ? 1024u : 1u);
    input.frames.reserve(frames * 4120);
    for (unsigned i = 0; i < frames; ++i) {
      ++count;
      std::string frame(24, 0);
      frame[1] = char(count >> 16);
      frame[2] = char(count >> 8);
      frame[3] = char(count);
      if (i + 1 == frames) frame.replace(4, 4, frame, 0, 4);
      input.frames += frame;
      for (unsigned j = 0; j < 1024; ++j) {
        uint32_t word = compressible ? count : generator();
        input.frames.append(reinterpret_cast<const char*>(&word), sizeof(word));
      }
    }
    auto ticket = std::get<Ticket>(log.reserve(disk.recordBytes(input)));
    auto answer = log.append(std::move(ticket), std::move(input), disk.nowMs + 1000);
    disk.flushes.back()->fulfill();
    KJ_REQUIRE(answer.wait(wait) == Confirmation::CONFIRMED);
    disk.nowMs += policy.intervalMs;
    if (!busy && !oversized) {
      // Pre-existing 64 x 4 MiB history, then one page every 30 s.
      if (n <= 64) writer.uploadDue(n, Uploader::Trigger::INTERVAL).wait(wait);
      if (n == 64) fprintf(stderr, "before merges peak=%llu\n", (unsigned long long)peakBytes());
      if (n < 64) continue;
    }
    writer.tick(count * 4096, n, disk.nowMs, Uploader::Trigger::INTERVAL).wait(wait);
    if (busy) {
      auto selected = bucket.selected();
      peakSelected = std::max(peakSelected, selected.logs.size());
      const auto groups = n < 64 ? 0u : n / 32 - 1;
      KJ_REQUIRE(selected.through == n && selected.logs.size() == n - groups * 31 &&
          selected.logs.size() <= 69, n, selected.logs.size());
      for (unsigned i = 0; i < groups; ++i) {
        const File expected{File::MERGED_LOG, 32 * i + 1, 32 * i + 32, term};
        KJ_REQUIRE(selected.logs[i] == expected);
      }
    }
  }
  if (oversized) {
    const std::vector<File> expected{{File::SMALL_LOG, 1, 1, term}, {File::MERGED_LOG, 2, 3, term}};
    KJ_REQUIRE(bucket.selected().logs == expected);
  }
  if (busy) {
    auto final = bucket.selected();
    fprintf(stderr, "busy selected peak=%zu final=%zu\n", peakSelected, final.logs.size());
    // Decode the actual bytes of each shortened merge. The header, pages
    // and trailer must agree with its name and the last complete input.
    uint32_t page = 0;
    uint64_t checksum = 0;
    for (const auto& file: final.logs) {
      if (file.kind != File::MERGED_LOG) break;
      const auto before = checksum;
      auto size = bucket.index.at(key(FileKey{db, file})).size;
      auto body = bucket.range({db, file}, 0, size, "\"v\"").wait(wait);
      auto meta = ltx::read(size, [&](uint64_t offset, uint64_t length) {
        return body.substr(offset, length);
      }, [&](uint32_t number, std::string_view bytes) {
        ++page;
        KJ_REQUIRE(number == page && bytes.size() == 4096);
        checksum = ltx::replacePage(checksum, 0, ltx::pageChecksum(number, bytes));
      });
      KJ_REQUIRE(meta.header.first == file.start && meta.header.last == file.end &&
          meta.header.preChecksum == before &&
          meta.header.pageCount == file.end * 256 - 1 && page == meta.header.pageCount &&
          meta.trailer.postChecksum == checksum);
    }
  }
  if (!busy && !oversized) {
    // All 64 original logs compact once. Allow for the extra 132 pages
    // and encoding overhead, but never a second copy of the 256 MiB image.
    KJ_REQUIRE(bucket.mergedThrough >= 64 && bucket.merged <= (264ull << 20));
  }
  KJ_REQUIRE(bucket.merged > 0);
  fprintf(stderr, "bytes small=%llu merged=%llu total=%llu peak=%llu\n",
      (unsigned long long)bucket.small, (unsigned long long)bucket.merged,
      (unsigned long long)bucket.offset, (unsigned long long)peakBytes());
}

void periodicPacking(kj::WaitScope& wait, bool rewrites, bool large = false) {
  Stream s;
  auto hooks = s.disk.hooks();
  hooks.point = {};
  OwnerPublication source{db, record, binding, s.recovered, s.holder, s.owner, s.disk, hooks};
  Answers answers;
  LiveStore store(answers);
  auto policy = livePolicy;
  // One random page fits 696 bytes. Three 2 MiB commits of repeated
  // pages fit 400 KiB after compression and indexing, but four do not.
  if (!rewrites) policy.singleRequestBytes = large ? 400 << 10 : 1800;
  store.limit = policy.singleRequestBytes;
  Uploader writer(db, term, policy, store, source, ltx::codec(), bucketReadRules(), ltx::checksums());
  ReadPlan plan{};
  plan.cutChain = {cut};
  source.firstOpen(writer, {}, plan);
  const unsigned end = rewrites ? 4 : 16;
  for (unsigned n = 1; n <= end; ++n) {
    auto input = Stream::payload(n);
    unsigned count = n;
    if (rewrites) {
      count = n == 4 ? 2 : 1;
      input.frames[3] = input.frames[7] = char(count);
    } else if (large) {
      input.frames.clear();
      count = n * 4096;
      for (auto page = count - 4095; page <= count; ++page) {
        std::string frame(24, 0);
        frame[1] = char(page >> 16);
        frame[2] = char(page >> 8);
        frame[3] = char(page);
        if (page == count) frame.replace(4, 4, frame, 0, 4);
        input.frames += frame;
        input.frames.append(512, char(n));
      }
    }
    auto ticket = std::get<Ticket>(s.owner.reserve(s.disk.recordBytes(input)));
    auto answer = s.owner.append(std::move(ticket), std::move(input), s.disk.nowMs + 999);
    s.disk.points.at(n).image.pageCount = count;
    s.disk.flushes.back()->fulfill();
    expect(answer.wait(wait) == Confirmation::CONFIRMED, "missing periodic commit");
  }
  uploadPages = {};
  uploadPages.enabled = true;
  auto before = peakBytes();
  answers.first.fulfiller->fulfill();
  answers.second.fulfiller->fulfill();
  writer.uploadDue(end, Uploader::Trigger::INTERVAL).wait(wait);
  auto growth = peakBytes() - before;
  auto puts = answers.sent.size();
  fprintf(stderr, "periodic commits=%u peak growth=%llu PUTs=%zu\n", end,
      static_cast<unsigned long long>(growth), puts);
  uint64_t commit = large ? 2u << 20 : 512;
  auto bound = policy.singleRequestBytes + commit;
  fprintf(stderr, "peak page bytes=%llu bound=%llu\n", static_cast<unsigned long long>(uploadPages.peak),
      static_cast<unsigned long long>(bound));
  KJ_REQUIRE(uploadPages.peak > commit && uploadPages.peak <= bound, uploadPages.peak, bound);
  KJ_REQUIRE(growth < (24u << 20), growth, "retained raw waiting pages");
  KJ_REQUIRE(puts == (rewrites ? 2 : 6), puts, "non-minimal periodic split");
  std::vector<File> inputs;
  unsigned start = 1;
  for (auto& sent: answers.sent) {
    KJ_REQUIRE(sent.file.start == start && sent.file.end == std::min(start + 2, end));
    inputs.push_back(sent.file);
    start = sent.file.end + 1;
  }
  writer.upload({db, {File::MERGED_LOG, 1, end, term}}, inputs).wait(wait);
  fprintf(stderr, "merge refetched %zu of %zu small logs\n", store.refetched.size(), puts);
  KJ_REQUIRE(store.refetched == inputs);
}

void overlappingTurns(kj::WaitScope& wait) {
  Stream s;
  Answers answers;
  LiveStore store(answers);
  Uploader writer(db, term, livePolicy, store, s.source, ltx::codec(), bucketReadRules(), ltx::checksums());
  ReadPlan plan{};
  plan.cutChain = {cut};
  s.source.firstOpen(writer, {}, plan);
  OwnerMaintenance task(s.source, writer, livePolicy);
  kj::TimerImpl timer{kj::origin<kj::TimePoint>()};
  unsigned failures = 0;
  auto start = [&] { task.start(timer, [&](kj::Exception&&) { ++failures; }); };
  start();
  reject(start);
  auto answer = s.append(1);
  s.disk.flushes[0]->fulfill();
  expect(answer.wait(wait) == Confirmation::CONFIRMED, "no periodic record");
  auto turn = kj::newPromiseAndFulfiller<void>();
  auto first = task.exclusive([&] { return kj::mv(turn.promise); });
  expect(!first.poll(wait), "explicit turn completed early");
  reject([&] { task.exclusive([] { return kj::READY_NOW; }).wait(wait); });
  auto tick = [&] {
    s.disk.nowMs += 30000;
    timer.advanceTo(timer.now() + 30 * kj::SECONDS);
    wait.poll();
  };
  tick();
  expect(!failures && answers.sent.empty() && !store.scans, "timer jumped explicit turn");
  turn.fulfiller->fulfill();
  first.wait(wait);
  tick();
  expect(answers.sent == std::vector{one}, "timer did not resume");
  bool ran = false;
  auto late = task.exclusive([&] { ran = true; return kj::READY_NOW; });
  expect(!late.poll(wait), "overtook pending timer PUT");
  task.stop();
  answers.first.fulfiller->fulfill();
  reject([&] { late.wait(wait); });
  task.join().wait(wait);
  expect(!ran && !failures && task.settled(), "stopped timer admitted waiting publication");
}

void earlyMerge(kj::WaitScope& wait) {
  Stream s;
  Answers answers;
  LiveStore store(answers);
  auto policy = livePolicy;
  policy.mergeCount = 2;
  Uploader writer(db, term, policy, store, s.source, ltx::codec(), bucketReadRules(), ltx::checksums());
  ReadPlan plan{};
  plan.cutChain = {cut};
  s.source.firstOpen(writer, {}, plan);
  auto commit = [&](unsigned n) {
    auto reply = s.append(n);
    s.disk.flushes.back()->fulfill();
    expect(reply.wait(wait) == Confirmation::CONFIRMED, "missing commit");
  };
  answers.first.fulfiller->fulfill();
  answers.second.fulfiller->fulfill();
  for (auto file: {one, two}) {
    commit(file.file.end);
    writer.upload(file, {}).wait(wait);
  }
  // Start with two published logs, then dirty the open database.
  kj::TimerImpl timer{kj::origin<kj::TimePoint>()};
  OwnerMaintenance task(s.source, writer, policy);
  unsigned errors = 0;
  task.start(timer, [&](kj::Exception&& e) { ++errors; KJ_LOG(ERROR, e); });
  commit(3);
  auto advance = [&](unsigned ms) {
    s.disk.nowMs += ms;
    timer.advanceTo(timer.now() + ms * kj::MILLISECONDS);
    wait.poll();
    task.exclusive([] { return kj::READY_NOW; }).wait(wait);
  };
  advance(999);
  expect(!store.parts && !store.scans && answers.sent.size() == 2, "compacted before first second");
  advance(1);
  FileKey merged{db, {File::MERGED_LOG, 1, 2, term}};
  expect(!errors && store.files.contains(key(merged)), "missed early merge");
  advance(28999);
  expect(!store.scans && answers.sent.size() == 2, "early listing or small PUT");
  advance(1);
  expect(!errors && store.scans && answers.sent.size() == 3, "changed the regular deadline");
  task.stop();
  task.join().wait(wait);
}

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
  OwnerMaintenance task(s.source, writer, livePolicy);
  task.start(timer, [&](kj::Exception&& e) { ++errors; KJ_LOG(ERROR, e); });
  auto advance = [&](unsigned ms) {
    s.disk.nowMs += ms;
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
  s.disk.onLatest = [&] { s.disk.nowMs += 5; };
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
void clearThenWrite(kj::WaitScope& wait, bool live) {
  enum Case { UNAVAILABLE, PARTIAL, GROW, ADVANCE, RETIRED, INVALID_IMAGE, LOST_LEASE, BELOW_FLOOR };
  for (auto mode: {UNAVAILABLE, PARTIAL, GROW, ADVANCE, RETIRED, INVALID_IMAGE, LOST_LEASE, BELOW_FLOOR}) {
    if (mode == RETIRED && !live) continue;
    const bool published = mode == ADVANCE || mode == RETIRED;
    Stream s;
    Answers answers;
    LiveStore store(answers);
    auto policy = livePolicy;
    if (mode != BELOW_FLOOR) policy.snapshotFloorBytes = 1;
    policy.retentionMs = 10000;
    auto hooks = s.disk.hooks();
    if (live) hooks.point = {};
    auto pin = kj::newPromiseAndFulfiller<void>();
    bool requested = false;
    auto cleared = Stream::payload(1);
    cleared.unixMs = 1002;
    cleared.frames[24] ^= 1;
    auto later = Stream::payload(mode == GROW ? 2 : 1);
    later.unixMs = 1003;
    hooks.prepareSnapshot = [&](uint64_t position) -> kj::Promise<UploadSource::Snapshot> {
      expect(position == 2 && !requested, "wrong planned snapshot");
      requested = true;
      co_await pin.promise;
      if (mode == UNAVAILABLE) co_return UploadSource::Snapshot{};
      co_return [&](const UploadSource::Visit& visit) {
        unsigned count = (mode == GROW || mode == INVALID_IMAGE) ? 2 : 1;
        visit({3, 0, 512, count, 1, 3, 0, 1003}, [mode, cleared, later](const ltx::Page& emit) {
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
      auto answer = s.owner.append(std::move(ticket), std::move(frames), s.disk.nowMs + 999);
      s.disk.points.rbegin()->second.image.pageCount = count;
      s.disk.flushes.back()->fulfill();
      expect(answer.wait(wait) == Confirmation::CONFIRMED, "ordinary clear/write did not commit");
    };
    auto initial = Stream::payload(1);
    initial.frames[7] = 0;
    initial.frames += Stream::payload(2).frames;
    append(std::move(initial), 2);
    expect(source.publication().databaseBytes == 1024, "missing second database page");
    append(cleared, 1);
    expect(source.publication().databaseBytes == 512, "clear retained the old page count");
    kj::TimerImpl timer{kj::origin<kj::TimePoint>()};
    unsigned errors = 0;
    OwnerMaintenance task(source, writer, policy);
    task.start(timer, [&](kj::Exception&&) { ++errors; });
    auto advance = [&] {
      s.disk.nowMs += 30000;
      timer.advanceTo(timer.now() + 30 * kj::SECONDS);
      wait.poll();
    };
    answers.first.fulfiller->fulfill();
    advance();
    FileKey prior{db, {File::SMALL_LOG, 1, 2, term}};
    expect(!errors && store.files.contains(key(prior)), "clear bypassed ordinary upload");
    auto& bytes = store.files.at(key(prior));
    auto decoded = ltx::codec().read(bytes.size(), [&](uint64_t offset, uint64_t count) {
      return bytes.substr(offset, count);
    }, [&](uint32_t n, std::string_view page) {
      expect(n == 1 && page == std::string_view(cleared.frames).substr(24), "clear lost schema page");
    });
    expect(decoded.header.last == 2 && decoded.header.pageCount == 1 && decoded.header.timestampMs == 1002 &&
        bytes.size() >= 512 && bytes.size() < 1024 && source.prefixInBucket(db, term, 2),
        "clear did not publish the reduced image");
    if (mode == BELOW_FLOOR) {
      expect(!requested && store.files.size() == 2, "clear forced a snapshot below the floor");
      task.stop();
      task.join().wait(wait);
      continue;
    }
    expect(requested, "snapshot ignored the smaller database");
    append(later, mode == GROW ? 2 : 1);
    if (published) {
      // The handoff pins 3, but the next small log can retire it inside
      // [3,4]. The end of that log has different bytes and a later time.
      if (mode == RETIRED) {
        auto fourth = later;
        fourth.unixMs = 1004;
        fourth.frames[24] ^= 2;
        append(std::move(fourth), 1);
      }
      answers.second.fulfiller->fulfill();
      advance();
      expect(source.prefixInBucket(db, term, mode == RETIRED ? 4 : 3) && answers.sent.size() == 2,
          "snapshot blocked the next log");
    }
    if (mode == LOST_LEASE) s.disk.live = false;
    pin.fulfiller->fulfill();
    wait.poll();
    task.stop();
    task.join().wait(wait);
    FileKey snapshot{db, {File::SNAPSHOT, 1, 3, term}};
    bool invalid = mode == PARTIAL || mode == INVALID_IMAGE || mode == LOST_LEASE;
    expect(errors == unsigned(invalid) && store.files.contains(key(prior)) &&
        store.files.contains(key(snapshot)) == published, "unverified or incorrectly sized snapshot");
    if (published) {
      auto time = [&](const FileKey& file) {
        auto& bytes = store.files.at(key(file));
        return ltx::codec().read(bytes.size(), [&](uint64_t offset, uint64_t count) {
          return bytes.substr(offset, count);
        }, [](uint32_t, std::string_view) {}).header.timestampMs;
      };
      FileKey suffix{db, {File::SMALL_LOG, 3, mode == RETIRED ? 4u : 3u, term}};
      expect(time(suffix) == (mode == RETIRED ? 1004 : 1003) && time(snapshot) == 1003,
          "snapshot lost the pinned commit time");
    } else {
      expect(store.files.size() == 2 && !source.prefixInBucket(db, term, 3),
          "failed image supplied coverage or removed history");
    }
  }
}

std::string partnerBatch(uint64_t checksum) {
  std::string body;
  ltx::write({3, 0, 512, 1, 1, 2, 0, 1002}, checksum,
      [](const ltx::Page& emit) { emit(1, Stream::payload(2).frames.substr(24)); },
      [&](std::string_view bytes) { body.append(bytes); });
  return body;
}

// A reused tip is enough to append, but a late partner can change the
// selected ends between the opening sweep and the first merge replay.
void changedMergeInputs(kj::WaitScope& wait, bool partnerVisible) {
  Disk disk;
  Registry objects;
  auto [listing, pages, chain] = seedLogs(3, disk, objects);
  auto opened = coldHistory(objects.initial, 3);
  Answers answers;
  LiveStore store(answers);
  store.files = objects.initial;
  const FileKey partner{db, {File::SMALL_LOG, 1, 2, term}};
  objects.initial[key(partner)] = partnerBatch(chain[2]);
  auto changed = coldHistory(objects.initial, 3);
  KJ_REQUIRE(!changed.fileEnds().contains(1) && changed.plan().logs.front() == partner.file);
  ShardOpenings holder(shard, 4, term);
  holder.answered({db, cut}, term);
  auto budget = makeNodeUploadBudget();
  RecoveredDatabase tip{3, chain.back(), 512, 1};
  OwnerLog owner(db, record, tip, {512, pages}, defaultPendingLimits(1000), disk, ltx::checksums(), *budget);
  disk.registration = LiveFacet{db, term, binding};
  auto hooks = disk.hooks();
  hooks.point = {};
  hooks.cleanup.recordOnly = true;
  unsigned replays = 0;
  hooks.verifyHistory = [&]() -> kj::Promise<std::shared_ptr<const PriorHistory>> {
    ++replays;
    co_return std::make_shared<const PriorHistory>(PriorHistory{changed, {}});
  };
  OwnerPublication source(db, record, binding, tip, holder, owner, disk, hooks);
  auto policy = livePolicy;
  policy.mergeCount = 2;
  Uploader writer(db, term, policy, store, source, ltx::codec(), bucketReadRules(), ltx::checksums());
  source.firstOpen(writer, listing, opened.plan());  // Only the tip was verified locally.
  auto tick = [&] {
    disk.nowMs += 3 * policy.intervalMs;
    writer.tick(512, 3, 0, Uploader::Trigger::INTERVAL).wait(wait);
  };
  auto failure = kj::runCatchingExceptions(tick);
  KJ_REQUIRE(KJ_REQUIRE_NONNULL(failure).getDescription().contains("changed merge inputs"));
  KJ_REQUIRE(replays == 1 && !store.parts && store.refetched.empty());
  const auto scans = store.scans;
  if (partnerVisible) {
    // Same target and tip. The rejection must schedule its own listing
    // so an idle owner can discover the partner without another write.
    store.files.emplace(key(partner), objects.initial.at(key(partner)));
    tick();
    tick();
    auto after = coldHistory(store.files, 3);
    const File merged{File::MERGED_LOG, 1, 3, term};
    KJ_REQUIRE(store.scans > scans && replays == 1 && store.parts == 1 &&
        after.plan().logs == std::vector{merged} && after.checksum() == opened.checksum(),
        scans, store.scans, replays, store.parts);
  } else {
    for (unsigned i = 0; i < 3; ++i) tick();
    KJ_REQUIRE(store.scans > scans && replays == 1 && !store.parts && store.refetched.empty());
  }
  owner.stopConfirming();
}

enum class Crossing { LIVE, SUCCESSOR, OPEN, PARTNER };

void crossingMerge(kj::WaitScope& wait, Crossing mode) {
  Stream s;
  Answers answers;
  answers.first.fulfiller->fulfill();
  answers.second.fulfiller->fulfill();
  LiveStore store(answers);
  auto started = kj::newPromiseAndFulfiller<void>();
  auto release = kj::newPromiseAndFulfiller<void>();
  store.beforeSnapshot = [&]() -> kj::Promise<void> {
    started.fulfiller->fulfill();
    co_await release.promise;
  };
  auto policy = livePolicy;
  policy.mergeCount = 3;
  const bool snapshot = mode != Crossing::PARTNER;
  auto listing = [&] {
    std::vector<ListedObject> result;
    for (auto& [path, bytes]: store.files) result.push_back({path, 1000, "\"v\"", bytes.size(), 2000});
    return result;
  };
  unsigned replays = 0;
  auto hooks = s.disk.hooks();
  hooks.point = {};
  hooks.cleanup.recordOnly = true;
  hooks.prepareSnapshot = overwriteSnapshot;
  hooks.verifyHistory = [&]() -> kj::Promise<std::shared_ptr<const PriorHistory>> {
    ++replays;
    co_return std::make_shared<const PriorHistory>(PriorHistory{coldHistory(store.files, 5, snapshot), listing()});
  };
  OwnerPublication source(db, record, binding, s.recovered, s.holder, s.owner, s.disk, hooks);
  Uploader writer(db, term, policy, store, source, ltx::codec(), bucketReadRules(), ltx::checksums());
  ReadPlan plan{};
  plan.cutChain = {cut};
  source.firstOpen(writer, {}, plan);
  auto append = [&](unsigned n) {
    auto input = Stream::payload(n);
    input.frames[3] = input.frames[7] = 1;
    auto ticket = std::get<Ticket>(s.owner.reserve(s.disk.recordBytes(input)));
    auto answer = s.owner.append(std::move(ticket), std::move(input), s.disk.nowMs + 999);
    s.disk.flushes.back()->fulfill();
    KJ_REQUIRE(answer.wait(wait) == Confirmation::CONFIRMED);
  };
  append(1);
  writer.upload(one, {}).wait(wait);
  append(2);
  auto cross = [&] {
    append(3);
    writer.uploadDue(3, Uploader::Trigger::INTERVAL).wait(wait);
    KJ_REQUIRE(store.files.contains(key(FileKey{db, {File::SMALL_LOG, 2, 3, term}})));
  };
  if (snapshot) {
    // The transaction is already pinned when the ordinary tick uploads [2,3].
    auto pending = writer.upload({db, {File::SNAPSHOT, 1, 2, term}}, {}).eagerlyEvaluate(nullptr);
    started.promise.wait(wait);
    cross();
    release.fulfiller->fulfill();
    pending.wait(wait);
  } else {
    cross();
    // A partner's first upload arrives after the owner's [2,3].
    store.files[key(FileKey{db, {File::SMALL_LOG, 1, 2, term}})] = partnerBatch(s.disk.points.at(2).checksum);
  }
  for (unsigned n: {4, 5}) {
    append(n);
    writer.uploadDue(n, Uploader::Trigger::INTERVAL).wait(wait);
  }
  auto before = coldHistory(store.files, 5, snapshot);
  KJ_REQUIRE(!before.fileEnds().contains(1) && before.fileEnds().contains(2));
  const auto epoch = mode == Crossing::LIVE ? term : term + 1;
  if (mode == Crossing::LIVE) {
    writer.tick(512, 5, 0, Uploader::Trigger::INTERVAL).wait(wait);
  } else {
    s.owner.stopConfirming();
    s.holder.release();
    Disk disk;
    disk.leasedTerm = epoch;
    disk.recoveredPage = Stream::payload(5).frames.substr(24);
    disk.points.emplace(5, PublicationPoint{{db, epoch, 5, 512, 1}, before.checksum()});
    disk.registration = LiveFacet{db, epoch, binding};
    ShardOpenings holder(shard, 4, epoch);
    FileKey nextCut{db, {File::CUT, 6, 6, epoch, term}};
    holder.answered(nextCut, epoch);
    store.files.emplace(key(nextCut), "cut");
    auto history = coldHistory(store.files, 5, snapshot);
    auto grant = record;
    grant.number = epoch;
    grant.owner = {"successor", 4};
    RecoveredDatabase tip{5, history.checksum(), 512, 1};
    OwnerLog owner(db, grant, tip, {512, {ltx::pageChecksum(1, disk.recoveredPage)}},
        defaultPendingLimits(1000), disk, ltx::checksums(), *s.budget);
    auto next = disk.hooks();
    next.point = {};
    next.cleanup.recordOnly = true;
    next.verifyHistory = hooks.verifyHistory;
    OwnerPublication successor(db, grant, binding, tip, holder, owner, disk, next);
    if (!snapshot) policy.snapshotFloorBytes = 64ull << 20;
    Uploader opened(db, epoch, policy, store, successor, ltx::codec(), bucketReadRules(), ltx::checksums());
    auto files = listing();
    if (!snapshot) {
      // Start this opening window behind the partner's oversized [1,2].
      auto path = key(FileKey{db, {File::SMALL_LOG, 1, 2, term}});
      std::ranges::find(files, path, &ListedObject::key)->size = 33ull << 20;
    }
    successor.firstOpen(opened, files, history.plan(), history.fileEnds());
    if (mode == Crossing::SUCCESSOR) {
      opened.tick(512, 5, 0, Uploader::Trigger::INTERVAL).wait(wait);
    } else {
      kj::TimerImpl timer{kj::origin<kj::TimePoint>()};
      OwnerMaintenance task(successor, opened, policy);
      std::string error;
      task.start(timer, [&](kj::Exception&& e) { error = e.getDescription().cStr(); });
      disk.nowMs += 1000;
      timer.advanceTo(timer.now() + kj::SECONDS);
      wait.poll();
      task.exclusive([] { return kj::READY_NOW; }).wait(wait);
      task.stop();
      task.join().wait(wait);
      KJ_REQUIRE(error.empty(), error.c_str());
    }
    owner.stopConfirming();
  }
  const File merged{File::MERGED_LOG, 3, 5, epoch};
  KJ_REQUIRE(!replays && store.files.contains(key(FileKey{db, merged})), replays);
  const auto after = coldHistory(store.files, 5, snapshot);
  KJ_REQUIRE(after.checksum() == before.checksum() && after.plan().logs.size() == (snapshot ? 1u : 2u) &&
      after.plan().logs.back() == merged);
}

void deferMovingGap(kj::WaitScope& wait) {
  Stream s;
  Answers answers;
  LiveStore store(answers);
  auto policy = livePolicy;
  policy.idleMs = policy.intervalMs;
  Uploader writer(db, term, policy, store, s.source, ltx::codec(), bucketReadRules(), ltx::checksums());
  ReadPlan plan{};
  plan.cutChain = {cut};
  s.source.firstOpen(writer, {}, plan);
  auto answer = s.append(1);
  s.disk.flushes.front()->fulfill();
  expect(answer.wait(wait) == Confirmation::CONFIRMED, "missing prefix");
  answers.first.fulfiller->fulfill();
  writer.upload(one, {}).wait(wait);
  FileKey third{db, {File::SMALL_LOG, 3, 3, term}}, fourth{db, {File::SMALL_LOG, 4, 4, term}};
  FileKey merged{db, {File::MERGED_LOG, 1, 1, term}};
  store.beforeList = [&]() -> kj::Promise<void> {
    if (store.scans == 1) store.files[key(third)] = "gap after one";
    if (store.scans == 2) {
      store.files.erase(key(third));
      store.files[key(two)] = "two";
      store.files[key(fourth)] = "gap after two";
    }
    if (store.scans == 3) {
      store.files.erase(key(two));
      store.files.erase(key(fourth));
      store.files[key(merged)] = "replacement";
    }
    co_return;
  };
  kj::TimerImpl timer{kj::origin<kj::TimePoint>()};
  OwnerMaintenance task(s.source, writer, policy);
  unsigned errors = 0;
  task.start(timer, [&](kj::Exception&& e) { ++errors; KJ_LOG(ERROR, e); });
  auto tick = [&] {
    s.disk.nowMs += policy.intervalMs;
    timer.advanceTo(timer.now() + 30 * kj::SECONDS);
    wait.poll();
    task.exclusive([] { return kj::READY_NOW; }).wait(wait);
  };
  tick();
  expect(!errors && store.scans == 2 && store.files.contains(key(one)), "third walk in one timer pass");
  tick();
  task.stop();
  task.join().wait(wait);
  expect(!errors && store.scans == 3 && !store.files.contains(key(one)), "next timer skipped cleanup");
}

struct WaitingRoot {
  Disk disk;
  Database scope;
  static TermRecord ownerFor(const Database& scope) {
    auto owner = record;
    owner.shard = {scope.object.namespaceId, shardOf(scope.object.objectId, 4)};
    return owner;
  }
  TermRecord grant;
  ShardOpenings holder;
  RecoveredDatabase empty{0, 0, 512, 0};
  std::unique_ptr<NodeUploadBudget> budget = makeNodeUploadBudget();
  OwnerLog log;
  Answers replies;
  LiveStore store{replies};
  OwnerPublication source;
  Uploader writer;
  OwnerMaintenance task;
  unsigned errors = 0;

  WaitingRoot(unsigned id, std::string tenant, kj::Timer& timer, bool block)
      : scope{{std::string(64, 'a'), std::string(62, '0') + std::to_string(10 + id)}, 0},
        grant(ownerFor(scope)), holder(grant.shard, 4, term),
        log(scope, grant, empty, {512, {}},
            defaultPendingLimits(1000), disk, ltx::checksums(), *budget),
        source(scope, grant, {}, empty, holder, log, disk, [&] {
          auto hooks = disk.hooks();
          hooks.tenantId = std::move(tenant);
          return hooks;
        }()),
        writer(scope, term, livePolicy, store, source, ltx::codec(), bucketReadRules(), ltx::checksums()),
        task(source, writer, livePolicy) {
    holder.answered({scope, cut}, term);
    store.listed = scope;
    store.files = {{key(FileKey{scope, cut}), "cut"}};
    if (block) store.beforeList = [] { return kj::Promise<void>(kj::NEVER_DONE); };
    ReadPlan plan{};
    plan.cutChain = {cut};
    source.firstOpen(writer, {}, plan);
    task.start(timer, [&](kj::Exception&&) { ++errors; });
  }
};

void boundedSweeps(kj::WaitScope& wait) {
  kj::TimerImpl timer{kj::origin<kj::TimePoint>()};
  std::vector<std::unique_ptr<WaitingRoot>> roots;
  for (unsigned i = 0; i < 16; ++i)
    roots.push_back(std::make_unique<WaitingRoot>(i, "tenant A", timer, true));
  rlimit saved;
  KJ_SYSCALL(getrlimit(RLIMIT_NOFILE, &saved));
  auto limited = saved;
  limited.rlim_cur = 32;
  for (int n = 0; n < int(limited.rlim_cur); ++n) {
    if (fcntl(n, F_GETFD) != -1) ++limited.rlim_cur;
  }
  KJ_SYSCALL(setrlimit(RLIMIT_NOFILE, &limited));
  KJ_DEFER(KJ_SYSCALL(setrlimit(RLIMIT_NOFILE, &saved)));
  auto advance = [&] {
    for (auto& root: roots) root->disk.nowMs += livePolicy.intervalMs;
    timer.advanceTo(timer.now() + 30 * kj::SECONDS);
    wait.poll();
  };
  advance();
  auto a = [&] {
    unsigned count = 0;
    for (auto& root: roots) {
      expect(!root->errors, "sweep exhausted descriptors");
      if (root->source.stagingTenant() == "tenant A") count += root->store.scans;
    }
    return count;
  };
  expect(a() == 2, "one tenant monopolized sweep descriptors");
  roots.push_back(std::make_unique<WaitingRoot>(16, "tenant B", timer, false));
  advance();
  expect(a() == 2 && roots.back()->store.scans == 1, "second tenant could not sweep");
  // Finish B's asynchronous scratch replay before counting free slots.
  roots.back()->task.stop();
  roots.back()->task.join().wait(wait);
  // Two other tenants can fill the node allowance. A fifth scan waits.
  for (unsigned i = 17; i <= 19; ++i) {
    roots.push_back(std::make_unique<WaitingRoot>(i, std::to_string(i), timer, true));
    advance();
  }
  expect(roots[17]->store.scans && roots[18]->store.scans && !roots[19]->store.scans,
      "missing node staging bound");
  roots.resize(17);
  // Drop one suspended root. Its files and slot must both be returned.
  auto held = std::ranges::find_if(roots, [](auto& root) { return root->store.scans != 0; });
  roots.erase(held);
  advance();
  expect(a() == 2, "cancelled sweep leaked a permit");
}

struct PausedCodec final: ltx::Codec {
  std::thread::id loop = std::this_thread::get_id();
  bool pause = false, background = false;
  mutable unsigned candidates = 0;
  bool logFits(const ltx::LogSize& size, uint32_t, uint64_t limit) const override {
    if (background) {
      KJ_REQUIRE(std::this_thread::get_id() != loop, "partition ran on owner");
      ++candidates;
    }
    return size.fits(limit);
  }
  mutable std::promise<void> writing;
  std::promise<void> resume;
  std::shared_future<void> gate = resume.get_future();
  ltx::Format outputFormat() const override { return ltx::codec().outputFormat(); }
  ltx::Metadata read(uint64_t length, const ltx::ReadRange& input, const ltx::Page& page) const override {
    return ltx::codec().read(length, input, page);
  }
  ltx::Trailer write(const ltx::Header& h, uint64_t sum, const ltx::Pages& pages,
      const ltx::Chunk& output) const override {
    if (background) { KJ_REQUIRE(std::this_thread::get_id() != loop, "encoder ran on owner"); }
    bool first = pause;
    return ltx::codec().write(h, sum, pages, [&](std::string_view bytes) {
      output(bytes);
      if (std::exchange(first, false)) {
        KJ_REQUIRE(std::this_thread::get_id() != loop, "scratch write blocked LOG");
        writing.set_value();
        KJ_REQUIRE(gate.wait_for(std::chrono::seconds(5)) == std::future_status::ready,
            "flush could not resume scratch");
      }
    });
  }
};

void cyclingWrites(kj::WaitScope& wait) {
  // Four incompressible pages in rotation. Every three commits fit.
  Stream s;
  Answers answers;
  ConditionalStore store(answers);
  auto policy = livePolicy;
  policy.singleRequestBytes = store.limit = 1800;
  PausedCodec codec;
  codec.background = true;
  Uploader writer(db, term, policy, store, s.source, codec, bucketReadRules(), ltx::checksums());
  ReadPlan plan{};
  plan.cutChain = {cut};
  s.source.firstOpen(writer, {}, plan);
  constexpr unsigned count = 192;
  for (unsigned n = 1; n <= count; ++n) {
    auto input = Stream::payload(n);
    input.frames[3] = char(1 + (n - 1) % 4);
    input.frames[7] = char(std::min(n, 4u));
    auto ticket = std::get<Ticket>(s.owner.reserve(s.disk.recordBytes(input)));
    auto answer = s.owner.append(std::move(ticket), std::move(input), s.disk.nowMs + 999);
    s.disk.points.at(n).image.pageCount = std::min(n, 4u);
    s.disk.flushes.back()->fulfill();
    KJ_REQUIRE(answer.wait(wait) == Confirmation::CONFIRMED);
  }
  answers.first.fulfiller->fulfill();
  answers.second.fulfiller->fulfill();
  writer.uploadDue(count, Uploader::Trigger::INTERVAL).wait(wait);
  KJ_REQUIRE(answers.sent.size() == count / 3 && codec.candidates == count, codec.candidates);
}

// A legal image may be much larger than its tenant's fixed share.
// Both live publication and restore must still complete, with no staging
// file and no visible object before the last page has been checked.
void oversizedImage(kj::WaitScope& wait) {
  constexpr unsigned count = 16384;
  constexpr uint64_t unit = 65536;
  Stream s;
  Answers answers;
  LiveStore store(answers);
  auto pool = std::make_shared<UploadScratch>(4 * unit, 2 * unit);
  auto image = std::make_shared<std::string>();
  std::mt19937 generator(737);
  CommitFrames input{1001, 512, {}};
  for (unsigned n = 1; n <= count; ++n) {
    std::string frame(24, 0);
    frame[2] = char(n >> 8);
    frame[3] = char(n);
    if (n == count) frame[6] = char(n >> 8);
    for (unsigned j = 0; j < 128; ++j) {
      uint32_t word = generator();
      frame.append(reinterpret_cast<const char*>(&word), sizeof(word));
    }
    image->append(frame, 24);
    input.frames += frame;
  }
  ltx::Header h{3, 0, 512, count, 1, 1, 0, 1001};
  auto loop = std::this_thread::get_id();
  ltx::Pages pages = [image, loop](const ltx::Page& emit) {
    KJ_REQUIRE(std::this_thread::get_id() != loop, "image encoded on loop");
    for (unsigned n = 1; n <= count; ++n)
      emit(n, std::string_view(*image).substr((n - 1) * 512, 512));
  };
  auto hooks = s.disk.hooks();
  hooks.tenantId = "large";
  hooks.snapshot = [h, pages](const UploadSource::Visit& visit) { visit(h, pages); };
  OwnerPublication source(db, record, binding, s.recovered, s.holder, s.owner, s.disk, hooks);
  auto policy = livePolicy;
  policy.singleRequestBytes = store.limit = 16 << 20;
  Uploader writer(db, term, policy, store, source, ltx::codec(), bucketReadRules(), ltx::checksums(), pool);
  ReadPlan plan{};
  plan.cutChain = {cut};
  source.firstOpen(writer, {}, plan);
  auto ticket = std::get<Ticket>(s.owner.reserve(s.disk.recordBytes(input)));
  auto answer = s.owner.append(std::move(ticket), std::move(input), s.disk.nowMs + 999);
  auto& point = s.disk.points.at(1);
  point.image.pageCount = count;
  s.disk.flushes.back()->fulfill();
  KJ_REQUIRE(answer.wait(wait) == Confirmation::CONFIRMED);
  answers.first.fulfiller->fulfill();
  store.onPart = [&](FileKey file) {
    KJ_REQUIRE(!pool->reserved() && !store.files.contains(key(file)));
  };
  auto tick = [&] { writer.tick(image->size(), 1, 1, Uploader::Trigger::INTERVAL).wait(wait); };
  tick();
  FileKey snapshot{db, {File::SNAPSHOT, 1, 1, term}};
  auto bytes = store.files.at(key(snapshot));
  KJ_REQUIRE(bytes.size() > 8u << 20 && store.parts == 2 && !pool->reserved());
  auto meta = ltx::codec().read(bytes.size(), [&](uint64_t at, uint64_t n) {
    return bytes.substr(at, n);
  }, [&](uint32_t n, std::string_view page) {
    KJ_REQUIRE(page == std::string_view(*image).substr((n - 1) * 512, 512));
  });
  KJ_REQUIRE(meta.trailer.postChecksum == point.checksum && meta.index.size() == count);
  tick();
  KJ_REQUIRE(store.parts == 2 && !pool->reserved());

  RestoreUploader restore(store, ltx::codec(), ltx::checksums());
  RestoreUploader::Access access{"large", [] { return true; }, [] { return kj::READY_NOW; },
      [&](auto work) { return source.stage(std::move(work)); }, pool};
  snapshot.database.number = 0;
  auto publish = [&](uint64_t checksum) { return restore.publish(snapshot, h, checksum, pages, access); };
  reject([&] { publish(point.checksum ^ 1).wait(wait); });
  KJ_REQUIRE(store.parts == 3 && !store.files.contains(key(snapshot)));
  auto entered = kj::newPromiseAndFulfiller<void>();
  store.stallPart = true;
  store.onPart = [&](FileKey) { entered.fulfiller->fulfill(); };
  {
    auto interrupted = publish(point.checksum).eagerlyEvaluate(nullptr);
    entered.promise.wait(wait);
  }
  store.stallPart = false;
  store.onPart = {};
  KJ_REQUIRE(store.parts == 4 && !store.files.contains(key(snapshot)));
  publish(point.checksum).wait(wait);
  KJ_REQUIRE(store.aborted.size() == 2 && store.parts == 6 &&
      store.files.at(key(snapshot)) == bytes && !pool->reserved());
}

void imageContention(kj::WaitScope& wait) {
  Stream s;
  Answers answers;
  LiveStore store(answers);
  constexpr uint64_t unit = 65536;
  auto pool = std::make_shared<UploadScratch>(8 * unit, 4 * unit);
  auto hooks = s.disk.hooks();
  hooks.tenantId = "busy";
  unsigned pins = 0;
  std::atomic<unsigned> encodes = 0;
  hooks.snapshot = [&](const UploadSource::Visit& visit) {
    auto count = uint32_t(s.disk.points.size());
    ++pins;
    visit({3, 0, 512, count, 1, count, 0, 1000 + count}, [count, &encodes](const ltx::Page& emit) {
      ++encodes;
      for (unsigned n = 1; n <= count; ++n) emit(n, Stream::payload(n).frames.substr(24));
    });
  };
  OwnerPublication source(db, record, binding, s.recovered, s.holder, s.owner, s.disk, hooks);
  auto policy = livePolicy;
  policy.snapshotFloorBytes = 1;
  policy.mergeCount = 2;
  Uploader writer(db, term, policy, store, source, ltx::codec(), bucketReadRules(), ltx::checksums(), pool);
  ReadPlan plan{};
  plan.cutChain = {cut};
  source.firstOpen(writer, {}, plan);
  answers.first.fulfiller->fulfill();
  answers.second.fulfiller->fulfill();
  auto append = [&](unsigned n) {
    auto answer = s.append(n);
    s.disk.flushes.back()->fulfill();
    KJ_REQUIRE(answer.wait(wait) == Confirmation::CONFIRMED);
  };
  auto tick = [&] { writer.tick(0, 0, 0, Uploader::Trigger::INTERVAL).wait(wait); };
  append(1);
  writer.upload(one, {}).wait(wait);
  pool->acquire("busy", 4 * unit);
  auto failure = kj::runCatchingExceptions(tick);
  auto& error = KJ_REQUIRE_NONNULL(failure);
  KJ_REQUIRE(isStorageFailure(error) && error.getType() == kj::Exception::Type::OVERLOADED &&
      pins == 1 && !encodes.load() && !store.parts);
  pool->release("busy", 4 * unit);
  append(2);
  s.disk.nowMs += policy.intervalMs;
  tick();
  KJ_REQUIRE(answers.sent.size() == 2 && pins == 1 && !encodes.load() &&
      store.files.contains(key(FileKey{db, {File::MERGED_LOG, 1, 2, term}})));
  s.disk.nowMs += policy.intervalMs;
  tick();
  KJ_REQUIRE(pins == 2 && encodes.load() == 1 && !pool->reserved() &&
      store.files.contains(key(FileKey{db, {File::SNAPSHOT, 1, 2, term}})));
}

void flushDuringSnapshot(kj::WaitScope& wait) {
  Stream a;
  kj::TimerImpl otherClock{kj::origin<kj::TimePoint>()};
  WaitingRoot b(20, "tenant B", otherClock, false);
  Answers answers;
  LiveStore store(answers);
  auto hooks = a.disk.hooks();
  hooks.tenantId = "tenant A";
  hooks.prepareSnapshot = [](uint64_t position) -> kj::Promise<UploadSource::Snapshot> {
    KJ_REQUIRE(position == 1);
    co_return [](const UploadSource::Visit& visit) {
      visit({3, 0, 512, 1, 1, 1, 0, 1001}, [page = Stream::payload(1).frames.substr(24)]
          (const ltx::Page& emit) { emit(1, page); });
    };
  };
  OwnerPublication source(db, record, binding, a.recovered, a.holder, a.owner, a.disk, hooks);
  PausedCodec codec;
  auto policy = livePolicy;
  policy.snapshotFloorBytes = 1;
  Uploader writer(db, term, policy, store, source, codec, bucketReadRules(), ltx::checksums());
  ReadPlan plan{};
  plan.cutChain = {cut};
  source.firstOpen(writer, {}, plan);
  auto answer = a.append(1);
  a.disk.flushes[0]->fulfill();
  expect(answer.wait(wait) == Confirmation::CONFIRMED, "missing snapshot source");
  answers.first.fulfiller->fulfill();
  writer.upload(one, {}).wait(wait);
  codec.pause = true;
  kj::TimerImpl timer{kj::origin<kj::TimePoint>()};
  OwnerMaintenance task(source, writer, policy);
  unsigned errors = 0;
  task.start(timer, [&](kj::Exception&& e) { ++errors; KJ_LOG(ERROR, e); });
  auto input = Stream::payload(1);
  auto ticket = std::get<Ticket>(b.log.reserve(b.disk.recordBytes(input)));
  auto other = b.log.append(std::move(ticket), std::move(input), b.disk.nowMs + 999);
  a.disk.nowMs += policy.intervalMs;
  timer.advanceTo(timer.now() + 30 * kj::SECONDS);
  wait.poll();
  auto entered = codec.writing.get_future().wait_for(std::chrono::seconds(3));
  b.disk.nowMs += 998;
  b.disk.flushes[0]->fulfill();
  bool onTime = other.poll(wait) && other.wait(wait) == Confirmation::CONFIRMED;
  b.disk.nowMs += 2;
  codec.resume.set_value();
  task.stop();
  task.join().wait(wait);
  expect(entered == std::future_status::ready && onTime && !errors &&
      store.files.contains(key(FileKey{db, {File::SNAPSHOT, 1, 1, term}})),
      "staged snapshot blocked unrelated confirmation");
}

// Hold actual file operations inside a remote merge. The other database
// must renew on the same loop and finish its PUT before the gate opens.
void heldScratch(kj::WaitScope& wait, UploadScratch::Operation hold) {
  Stream a;
  kj::TimerImpl timer{kj::origin<kj::TimePoint>()};
  WaitingRoot b(21, "tenant B", timer, false);
  Answers answers;
  LiveStore store(answers);
  auto hooks = a.disk.hooks();
  hooks.tenantId = "tenant A";
  OwnerPublication source(db, record, binding, a.recovered, a.holder, a.owner, a.disk, hooks);
  auto entered = kj::newPromiseAndCrossThreadFulfiller<void>();
  std::promise<void> release;
  auto gate = release.get_future().share();
  const auto loop = std::this_thread::get_id();
  constexpr uint64_t unit = 65536;
  std::atomic<bool> armed = true;
  auto pool = std::make_shared<UploadScratch>(4 * unit, 2 * unit, [&](auto op, uint64_t) {
    KJ_REQUIRE(std::this_thread::get_id() != loop, "scratch on owner loop");
    if (op == hold && armed.exchange(false)) {
      entered.fulfiller->fulfill();
      KJ_REQUIRE(gate.wait_for(std::chrono::seconds(10)) == std::future_status::ready, "blocked loop");
    }
  });
  Uploader writer(db, term, livePolicy, store, source, ltx::codec(), bucketReadRules(), ltx::checksums(), pool);
  ReadPlan plan{};
  plan.cutChain = {cut};
  source.firstOpen(writer, {}, plan);
  auto first = a.append(1);
  a.disk.flushes[0]->fulfill();
  expect(first.wait(wait) == Confirmation::CONFIRMED, "missing merge input");
  answers.first.fulfiller->fulfill();
  writer.upload(one, {}).wait(wait);
  FileKey merged{db, {File::MERGED_LOG, 1, 1, term}};
  auto slow = writer.upload(merged, {one.file}).fork();
  entered.promise.exclusiveJoin(slow.addBranch().then([] { KJ_FAIL_REQUIRE("missed gate"); })).wait(wait);
  expect(pool->reserved() == unit, "unreserved scratch I/O");

  auto input = Stream::payload(1);
  auto ticket = std::get<Ticket>(b.log.reserve(b.disk.recordBytes(input)));
  auto other = b.log.append(std::move(ticket), std::move(input), b.disk.nowMs + 999);
  b.disk.flushes[0]->fulfill();
  expect(other.wait(wait) == Confirmation::CONFIRMED, "second database failed to confirm");
  b.replies.first.fulfiller->fulfill();
  b.disk.leaseEnd = b.disk.nowMs + 100;
  auto renewal = kj::evalLater([&] {
    b.disk.leaseEnd = b.disk.nowMs + 1000;
    return b.source.current();
  });
  expect(renewal.wait(wait), "second database could not renew");
  b.disk.nowMs += 500;
  b.writer.uploadDue(1, Uploader::Trigger::INTERVAL).wait(wait);
  expect(b.store.files.contains(key(FileKey{b.scope, one.file})) && !slow.addBranch().poll(wait),
      "slow scratch prevented another upload");

  slow = nullptr;
  expect(pool->reserved() == unit && !store.files.contains(key(merged)), "cancel released a live file");
  release.set_value();
  auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
  while (pool->reserved() && std::chrono::steady_clock::now() < deadline) std::this_thread::yield();
  expect(!pool->reserved(), "cancelled scratch charge leaked");
  writer.upload(merged, {one.file}).wait(wait);
  expect(store.files.contains(key(merged)) && !pool->reserved(), "could not reuse released bytes");
}

void failedTransfer(kj::WaitScope& wait) {
  Stream s;
  Answers answers;
  LiveStore store(answers);
  Uploader writer(db, term, livePolicy, store, s.source, ltx::codec(), bucketReadRules(), ltx::checksums());
  ReadPlan plan{};
  plan.cutChain = {cut};
  s.source.firstOpen(writer, {}, plan);
  auto answer = s.append(1);
  s.disk.flushes[0]->fulfill();
  expect(answer.wait(wait) == Confirmation::CONFIRMED, "missing merge prefix");
  answers.first.fulfiller->fulfill();
  writer.upload(one, {}).wait(wait);
  FileKey merged{db, {File::MERGED_LOG, 1, 1, term}};
  store.onPart = [&](FileKey) { KJ_FAIL_REQUIRE("failed part"); };
  reject([&] { writer.upload(merged, {one.file}).wait(wait); });
  auto reply = kj::newPromiseAndFulfiller<void>();
  store.beforeList = [&] { return kj::mv(reply.promise); };
  auto walk = writer.sweep();
  expect(!walk.poll(wait) && !writer.active({merged, "active", 0}),
      "failed multipart reported active during sweep");
  reply.fulfiller->fulfill();
  walk.wait(wait);
}

void idleCleanup(kj::WaitScope& wait, bool recordOnly, bool failExpiry = false) {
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
  std::vector<std::string> events;
  if (recordOnly) {
    hooks.cleanup = {};
    hooks.cleanup.prune = [&](const FileKey& victim, const File* witness) {
      KJ_REQUIRE(victim == one);
      if (witness) { KJ_REQUIRE(*witness == merged.file); }
      events.push_back(witness ? "witness" : "candidate");
    };
    hooks.cleanup.expire = [&](const MultipartCandidate& item) { events.push_back(item.id); };
    hooks.abandoned = [](const MultipartCandidate& item) { return expiredOwnerUpload(term, item); };
    auto previous = merged;
    --previous.file.term;
    constexpr uint64_t day = 86400000;
    store.abandoned = {{previous, "old", 10, 10 + day}, {previous, "young", 10, 9 + day},
        {previous, "no-date", 10}, {previous, "no-start", 0, day}, {previous, "future", 11, 10},
        {merged, "no-proof", 10, 10 + day}};
  }
  auto policy = livePolicy;
  policy.idleMs = 60000;
  policy.retentionMs = 10000;
  OwnerPublication source(db, record, binding, s.recovered, s.holder, s.owner, s.disk, hooks);
  Uploader writer(db, term, policy, store, source, ltx::codec(), bucketReadRules(), ltx::checksums());
  ReadPlan plan{};
  plan.cutChain = {cut};
  source.firstOpen(writer, {}, plan);
  kj::TimerImpl timer{kj::origin<kj::TimePoint>()};
  OwnerMaintenance task(source, writer, policy);
  bool active = false;
  store.onPart = [&](FileKey file) {
    active = file == merged && task.active({file, "active", 0}) && !task.active({file, "other", 0});
  };
  unsigned errors = 0;
  store.failExpiry = failExpiry;
  task.start(timer, [&](kj::Exception&& e) {
    ++errors;
    expect(failExpiry && e.getDescription().contains("multipart listing denied"), "unexpected sweep error");
  });
  auto tick = [&] {
    s.disk.nowMs += 30000;
    timer.advanceTo(timer.now() + 30 * kj::SECONDS);
    wait.poll();
    task.exclusive([] { return kj::READY_NOW; }).wait(wait);
  };
  auto answer = s.append(1);
  s.disk.flushes.front()->fulfill();
  expect(answer.wait(wait) == Confirmation::CONFIRMED, "missing live write");
  answers.first.fulfiller->fulfill();
  tick();
  expect(!active && store.files.contains(key(one)), "early merge");
  tick();
  expect(active && !task.active({merged, "active", 0}) && store.files.contains(key(merged)) &&
      store.files.contains(key(one)) && (recordOnly ? store.aborted.empty() :
          store.aborted == std::vector<std::string>{"old"}),
      "idle compaction, retention or multipart proof missing");
  if (failExpiry) {
    auto scans = store.scans;
    KJ_REQUIRE(errors == 1 && store.expiryLists == 1 && scans);
    tick();  // 30 s after the failed pass, still short of the 60 s deadline.
    KJ_REQUIRE(errors == 1 && store.expiryLists == 1 && store.scans == scans);
    tick();
    KJ_REQUIRE(errors == 2 && store.expiryLists == 2 && store.scans == scans + 1);
    task.stop();
    task.join().wait(wait);
    return;
  }
  if (recordOnly) {
    KJ_REQUIRE(events == std::vector<std::string>{"old"});
    // A second ID on the same key ages into eligibility independently.
    ++store.abandoned[1].pageDateUnixMs;
  } else {
    store.abandoned.clear();
  }
  store.date = 15000;
  tick();
  tick();
  task.stop();
  task.join().wait(wait);
  if (recordOnly) {
    const std::vector<std::string> expected{"old", "witness", "candidate", "young"};
    KJ_REQUIRE(events == expected && store.heads);
    auto heads = store.heads;
    unsigned checks = 0;
    s.disk.onLatest = [&] { ++checks; };
    writer.sweep().wait(wait);
    writer.expire().wait(wait);
    KJ_REQUIRE(store.heads == heads && checks == 0);
    KJ_REQUIRE(events == expected && store.aborted.empty() && !store.files.at(key(one)).empty());
  }
  expect(!errors && store.files.contains(key(one)) == recordOnly && store.files.contains(key(merged)) &&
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

// The replayed prefix belongs to the selected file's term. The first
// subsequent publication must be for this open and its own physical WAL.
struct Receipts {
  std::shared_ptr<const Member> epoch = std::make_shared<const Member>(record.owner);
  state::Bucket bucket{1, std::string(32, 'b')};
  bool live = true, wrongName = false;
  unsigned lists = 0;
  std::vector<std::shared_ptr<const ReplayJob>> jobs;
  std::vector<kj::Own<kj::PromiseFulfiller<void>>> replies;
  kj::PromiseFulfillerPair<void> listing = kj::newPromiseAndFulfiller<void>();

  VerifiedHistory history() {
    Term prior{term - 1};
    std::vector<ListedObject> names{
      {key(FileKey{db, {File::CUT, 1, 1, prior}})},
      {key(FileKey{db, {File::CUT, 2, 2, term, prior}})},
      {key(FileKey{db, {File::SMALL_LOG, 1, 1, prior}}), 0, "\"one\"", 800}};
    std::ranges::sort(names, {}, &ListedObject::key);
    return std::get<VerifiedHistory>(VerifiedHistory::resolve(db, names, [](const FileKey& file, auto&) {
      expect(file.file.term < term && file.file.end == 1, "wrong replay input");
      return AppliedFile{{true, 0, 42, 42}, 512, 1, 1};
    }));
  }
  PublicationReceipts bind() {
    return {history(), term, bucket, *epoch, epoch, [&] { return live; },
      [&](std::string name) -> kj::Promise<ObjectListingPage> {
        if (!lists++) co_await listing.promise;
        ObjectListingPage page;
        page.objects.push_back({wrongName ? name + "x" : name, 0, "tag", 900});
        co_return page;
      },
      [&](auto job) -> kj::Promise<std::shared_ptr<const ReplayReply>> {
        jobs.push_back(job);
        auto gate = kj::newPromiseAndFulfiller<void>();
        replies.push_back(kj::mv(gate.fulfiller));
        co_await gate.promise;
        co_return std::make_shared<const ReplayReply>();
      }};
  }
  static WalCursor wal(uint64_t n) {
    return {{std::string(64, 'a'), 7, n, 512, 9, {1, 2}}, 40 + n};
  }
  static PublicationPoint point(uint64_t n) { return {{db, term, n, 512, uint32_t(n)}, 40 + n}; }
  static OwnerEvidence evidence(uint64_t n) { return {db, term, true, n, n}; }
};

void afterReplay(kj::WaitScope& wait) {
  for (bool uploadFirst: {false, true}) {
    Receipts f;
    auto pair = f.bind();
    auto physical = [&] { pair.recorded(f.wal(2), f.point(2)); };
    auto proof = [&] { pair.published({two, 1}, f.evidence(2)); };
    if (uploadFirst) proof(); else physical();
    expect(!f.lists, "read without both receipts");
    auto wrong = f.point(2);
    wrong.checksum++;
    pair.recorded(f.wal(2), wrong);
    pair.published({two, 1}, f.evidence(1));
    expect(!f.lists, "unverified position started a lookup");
    if (uploadFirst) physical(); else proof();
    auto drain = pair.drain();
    expect(!drain.poll(wait) && f.lists == 1 && f.jobs.empty(), "drained before exact lookup");
    f.listing.fulfiller->fulfill();
    expect(!drain.poll(wait) && f.jobs.size() == 1, "drained before conditional verification");
    auto& job = *f.jobs.front();
    expect(job.current() && job.owner == *f.epoch && job.db == db && job.term == term &&
        job.publishedCursor == f.wal(2) && !job.storeCursor && !job.prior &&
        job.position && job.position->bucket == f.bucket && job.position->save,
        "lost the post-replay binding");
    auto& saved = *job.position->save;
    auto& end = saved.endpoint.value();
    expect(saved.position == LocalPosition{term, 2, 42} && end.key == two && end.etag == "tag" &&
        end.bytes == 900 && end.pageSize == 512 && end.pageCount == 2 && end.checksum == 42,
        "reused the inherited endpoint");
    f.replies.front()->fulfill();
    drain.wait(wait);
    expect(!job.current(), "completed attempt remained usable");
  }
}

void supersededReceipt(kj::WaitScope& wait) {
  Receipts f;
  auto pair = f.bind();
  pair.recorded(f.wal(2), f.point(2));
  pair.published({two, 1}, f.evidence(2));
  f.listing.fulfiller->fulfill();
  wait.poll();
  expect(f.jobs.size() == 1 && f.jobs.front()->current(), "missing active receipt");
  auto full = f.wal(2);
  full.tip.frames = 0;
  full.tip.end = {};
  pair.recorded(full, f.point(2));
  expect(!f.jobs.front()->current() && f.jobs.size() == 1, "backfill left old verification live");
  {
    auto cancelled = pair.drain();
    expect(!cancelled.poll(wait), "drain skipped outstanding attempt");
  }
  f.replies.front()->fulfill();
  auto retry = pair.drain();
  expect(!retry.poll(wait) && f.jobs.size() == 2 && f.jobs.back()->publishedCursor == full,
      "lost replacement during cancelled drain");
  f.replies.back()->fulfill();
  retry.wait(wait);
}

// Two registrations of the daemon that end their writers one after the
// other can both wait for the same receipt.
void overlappingDrains(kj::WaitScope& wait) {
  Receipts f;
  auto pair = f.bind();
  pair.recorded(f.wal(2), f.point(2));
  pair.published({two, 1}, f.evidence(2));
  f.listing.fulfiller->fulfill();
  wait.poll();
  expect(f.jobs.size() == 1 && f.jobs.front()->current(), "missing active receipt");
  auto first = pair.drain();
  auto second = pair.drain();
  expect(!first.poll(wait) && !second.poll(wait), "drained before the pending receipt");
  f.replies.front()->fulfill();
  first.wait(wait);
  second.wait(wait);
  pair.drain().wait(wait);
}

void obsoleteLookup(kj::WaitScope& wait) {
  for (auto change: {0, 1, 2, 3}) {
    Receipts f;
    {
      auto pair = f.bind();
      pair.recorded(f.wal(2), f.point(2));
      pair.published({two, 1}, f.evidence(2));
      if (change == 0) f.live = false;
      if (change == 1) f.wrongName = true;
      if (change == 2) pair.recorded(f.wal(3), f.point(3));
      f.listing.fulfiller->fulfill();
      if (change != 3) {
        auto drain = pair.drain();
        expect(drain.poll(wait) && f.jobs.empty(), "stale lookup reached the worker");
        drain.wait(wait);
      } else {
        wait.poll();
        expect(f.jobs.size() == 1 && f.jobs.front()->current(), "missing cancellable attempt");
      }
    }
    expect(f.jobs.empty() || !f.jobs.front()->current(), "forgotten open kept a live attempt");
  }
}

const state::NamespaceRegistration space{db.object.namespaceId, "tenant", state::NamespaceRegistration::CLASS, 4, 1};
const FileKey three{db, {File::SMALL_LOG, 3, 3, term}};

struct NoDeletion final: state::NamespaceReader {
  kj::Promise<bool> deleted(std::string) override { KJ_UNREACHABLE; }
  kj::Promise<std::optional<state::NamespaceRegistration>> registration(std::string) override { KJ_UNREACHABLE; }
};

// Forward real journal and index operations, with a single failure at
// one persistence boundary. A rename can be visible but not durable.
struct FaultDirectory final: kj::Directory {
  using Path = kj::PathPtr;
  using Mode = kj::WriteMode;
  template<class T> using Own = kj::Own<T>;
  template<class T> using Maybe = kj::Maybe<T>;
  Own<kj::Directory> disk = kj::newInMemoryDirectory(kj::systemPreciseCalendarClock());
  enum Step { NONE, FILE_SYNC, RENAME, DIR_SYNC };
  mutable Step fail = NONE;
  mutable unsigned skip = 0;
  mutable std::vector<Step> steps;
  void hit(Step step) const {
    steps.push_back(step);
    if (fail == step) {
      if (skip) { --skip; return; }
      fail = NONE;
      KJ_FAIL_REQUIRE("injected persistence failure", unsigned(step));
    }
  }
  struct Replacement final: Replacer<kj::File>, kj::File {
    const FaultDirectory& dir;
    Own<Replacer<kj::File>> next;
    const kj::File& file;
    Replacement(Mode mode, const FaultDirectory& dir, Own<Replacer<kj::File>> next)
        : Replacer(mode), dir(dir), next(kj::mv(next)), file(this->next->get()) {}
    const kj::File& get() override { return *this; }
    bool tryCommit() override { dir.hit(RENAME); return next->tryCommit(); }
    void write(uint64_t at, kj::ArrayPtr<const kj::byte> bytes) const override { file.write(at, bytes); }
    void truncate(uint64_t size) const override { file.truncate(size); }
    void sync() const override { dir.hit(FILE_SYNC); file.sync(); }
    void datasync() const override { KJ_UNREACHABLE; }
    Metadata stat() const override { return file.stat(); }
    Own<const FsNode> cloneFsNode() const override { KJ_UNREACHABLE; }
    size_t read(uint64_t, kj::ArrayPtr<kj::byte>) const override { KJ_UNREACHABLE; }
    kj::Array<const kj::byte> mmap(uint64_t, uint64_t) const override { KJ_UNREACHABLE; }
    kj::Array<kj::byte> mmapPrivate(uint64_t, uint64_t) const override { KJ_UNREACHABLE; }
    Own<const kj::WritableFileMapping> mmapWritable(uint64_t, uint64_t) const override { KJ_UNREACHABLE; }
    void zero(uint64_t, uint64_t) const override { KJ_UNREACHABLE; }
  };
  Own<Replacer<kj::File>> replaceFile(Path path, Mode mode) const override {
    return kj::heap<Replacement>(mode, *this, disk->replaceFile(path, mode));
  }
  void sync() const override { hit(DIR_SYNC); disk->sync(); }
  bool exists(Path path) const override { return disk->exists(path); }
  bool tryRemove(Path path) const override { return disk->tryRemove(path); }
  Maybe<Own<const kj::ReadableFile>> tryOpenFile(Path path) const override { return disk->tryOpenFile(path); }
  Maybe<Own<const kj::File>> tryOpenFile(Path, Mode) const override { KJ_UNREACHABLE; }
  Maybe<Own<const kj::ReadableDirectory>> tryOpenSubdir(Path) const override { KJ_UNREACHABLE; }
  Maybe<Own<const Directory>> tryOpenSubdir(Path, Mode) const override { KJ_UNREACHABLE; }
  Maybe<Own<kj::AppendableFile>> tryAppendFile(Path, Mode) const override { KJ_UNREACHABLE; }
  Own<Replacer<Directory>> replaceSubdir(Path, Mode) const override { KJ_UNREACHABLE; }
  Own<const kj::File> createTemporary() const override { KJ_UNREACHABLE; }
  bool trySymlink(Path, kj::StringPtr, Mode) const override { KJ_UNREACHABLE; }
  Maybe<kj::String> tryReadlink(Path) const override { KJ_UNREACHABLE; }
  kj::Array<kj::String> listNames() const override { return disk->listNames(); }
  kj::Array<Entry> listEntries() const override { KJ_UNREACHABLE; }
  Maybe<Metadata> tryLstat(Path) const override { KJ_UNREACHABLE; }
  Metadata stat() const override { KJ_UNREACHABLE; }
  void datasync() const override { KJ_UNREACHABLE; }
  Own<const FsNode> cloneFsNode() const override { KJ_UNREACHABLE; }
};

void failedPrune() {
  using D = FaultDirectory;
  const FileKey four{db, {File::SMALL_LOG, 4, 4, term}}, five{db, {File::SMALL_LOG, 5, 5, term}};
  Database tenant{{std::string(64, 'e'), db.object.objectId}, 1};
  for (auto step: {D::FILE_SYNC, D::RENAME, D::DIR_SYNC}) {
    D dir;
    RecoveryJournal journal(dir, db, term);
    journal.registered(space);
    journal.expose(5);
    PublicationRanges ranges(dir, db, term);
    ranges.record(two);
    ranges.record(four);
    journal.published({db, {File::SMALL_LOG, 1, 2, term}});
    dir.fail = step;
    dir.skip = step == D::DIR_SYNC;  // Fail after the range rename.
    reject([&] { ranges.record(five); });
    expect(dir.fail == D::NONE, "missed persistence boundary");
    dir.steps.clear();
    ranges.record(five);
    std::vector<D::Step> order{D::FILE_SYNC, D::RENAME, D::DIR_SYNC};
    if (step != D::DIR_SYNC) order.insert(order.begin(), D::DIR_SYNC);
    expect(dir.steps == order,
        "bad journal and replacement order");
    auto budget = makeNodeUploadBudget(30);
    for (unsigned i: {3, 4, 5}) budget->recover(db, term, i, 10, false);
    dir.steps.clear();
    auto restored = PublicationRanges(dir, db, term).restore();
    expect(dir.steps == std::vector{D::DIR_SYNC} && restored == std::vector{four, five},
        "prune lost a durable credit");
    for (auto& file: restored) budget->covered(file);
    expect(!budget->reserve(tenant, term, 21) && budget->reserve(tenant, term, 20),
        "lost another tenant's headroom");
  }
}

void visibleIndex() {
  using D = FaultDirectory;
  D dir;
  RecoveryJournal journal(dir, db, term);
  journal.registered(space);
  journal.expose(2);
  dir.fail = D::DIR_SYNC;
  reject([&] { PublicationRanges(dir, db, term).record(two); });
  auto restart = [&] { return PublicationRanges(dir, db, term).restore(); };
  dir.fail = D::DIR_SYNC;
  reject([&] { (void)restart(); });
  expect(restart() == std::vector{two}, "restart lost a visible index");
  dir.fail = D::DIR_SYNC;
  reject([&] { journal.published({db, {File::SMALL_LOG, 1, 2, term}}); });
  dir.fail = D::DIR_SYNC;
  reject([&] { (void)restart(); });
  expect(dir.listNames().size() == 2, "pruned against unsynced journal");
  expect(restart().empty() && dir.listNames().size() == 1, "durable journal did not prune");
}

// These coverage checks must never settle a deletion.
SettlementHooks coverageHooks() {
  return {
    []() -> kj::Promise<void> { KJ_UNREACHABLE; },
    []() -> kj::Promise<OwnerEvidence> { KJ_UNREACHABLE; },
    [](uint64_t, DeletionBasis) -> kj::Promise<void> { KJ_UNREACHABLE; },
    [](std::string) -> kj::Promise<bool> { KJ_UNREACHABLE; },
    {}
  };
}

void visibleJournal(kj::WaitScope& wait) {
  FaultDirectory dir;
  RecoveryJournal journal(dir, db, term);
  journal.registered(space);
  journal.expose(1);
  auto path = kj::Path::parse(dir.listNames()[0]);
  auto durable = dir.openFile(path)->readAllText();
  dir.fail = FaultDirectory::DIR_SYNC;
  reject([&] { journal.published(one); });
  expect(journal.read().published == 1, "failed rename was not visible");
  auto budget = makeNodeUploadBudget(10);
  budget->recover(db, term, 1, 10, false);
  PublicationRanges ranges(dir, db, term);
  auto hooks = coverageHooks();
  hooks.recordCoverage = [&](FileKey file) -> kj::Promise<void> { ranges.record(file); co_return; };
  RecordBorrows borrows;
  NoDeletion reader;
  OwnerSettlement<DeletionRecovery, DeletedStream, DeletionProof, NamespaceDeletion>
      settlement(db, term, reader, borrows, std::move(hooks));
  dir.fail = FaultDirectory::DIR_SYNC;
  reject([&] { settlement.covered(*budget, one).wait(wait); });
  // A power loss can retain the last durable journal after both failures.
  dir.disk->openFile(path, kj::WriteMode::MODIFY)->writeAll(durable.asBytes());
  Database other{db.object, 8};
  expect(journal.read().published == 0 && ranges.restore().empty() && !budget->reserve(other, term, 1),
      "returned credit for an unsynced journal");
  journal.published(one);
  settlement.covered(*budget, one).wait(wait);
  expect(bool(budget->reserve(other, term, 10)), "lost durable credit");
}

void individualCredit(kj::WaitScope& wait) {
  auto dir = kj::newInMemoryDirectory(kj::systemPreciseCalendarClock());
  RecoveryJournal journal(*dir, db, term);
  journal.registered(space);
  journal.expose(2);
  PublicationRanges ranges(*dir, db, term);
  auto budget = makeNodeUploadBudget(30);
  budget->recover(db, term, 1, 10, false);
  budget->recover(db, term, 2, 20, false);
  RecordBorrows borrows;
  NoDeletion reader;
  auto hooks = coverageHooks();
  auto reply = kj::newPromiseAndFulfiller<void>();
  hooks.recordCoverage = [&](FileKey file) -> kj::Promise<void> {
    ranges.record(file);
    co_await reply.promise;
  };
  using Settlement = OwnerSettlement<DeletionRecovery, DeletedStream, DeletionProof, NamespaceDeletion>;
  Settlement settlement(db, term, reader, borrows, std::move(hooks));
  auto credit = settlement.covered(*budget, two);
  Database other{db.object, 8};
  expect(!credit.poll(wait) && !budget->reserve(other, term, 1), "credited an unanswered save");
  reply.fulfiller->fulfill();
  credit.wait(wait);
  expect(!budget->reserve(other, term, 21) && budget->reserve(other, term, 20),
      "log two did not release exactly its own bytes");
  ranges.record(two);
  expect(journal.read().published == 0 && ranges.restore() == std::vector{two},
      "out-of-order credit lost or mistaken for a prefix");
  reject([&] { ranges.record({other, two.file}); });
  reject([&] { ranges.record(three); });
  reject([&] { ranges.record({db, cut}); });
  journal.published(one);
  expect(ranges.restore() == std::vector{two} && journal.read().published == 1,
      "range index advanced the verified prefix");
  journal.published(two);
  expect(ranges.restore().empty() && dir->listNames().size() == 1, "closed gap left an index");
}

void interruptedCleanup() {
  auto temp = (std::filesystem::temp_directory_path() / "coverage-XXXXXX").string();
  KJ_REQUIRE(mkdtemp(temp.data()) != nullptr);
  KJ_DEFER({ std::error_code ignored; std::filesystem::remove_all(temp, ignored); });
  auto fs = kj::newDiskFilesystem();
  auto dir = fs->getRoot().openSubdir(fs->getCurrentPath().evalNative(temp.c_str()), kj::WriteMode::MODIFY);
  pid_t pid;
  KJ_SYSCALL(pid = fork());
  if (!pid) {
    try {
      RecoveryJournal journal(*dir, db, term);
      journal.registered(space);
      journal.expose(3);
      PublicationRanges ranges(*dir, db, term);
      ranges.record(three);
      ranges.record(two);
      journal.published({db, {File::SMALL_LOG, 1, 2, term}});
      _exit(0);  // No range cleanup or destructors after the journal sync.
    } catch (...) { _exit(1); }
  }
  int status;
  KJ_SYSCALL(waitpid(pid, &status, 0));
  expect(WIFEXITED(status) && WEXITSTATUS(status) == 0 && dir->listNames().size() == 2,
      "missing interrupted coverage");
  PublicationRanges reopened(*dir, db, term);
  RecoveryJournal journal(*dir, db, term);
  expect(reopened.restore() == std::vector{three} && journal.read().published == 2,
      "restart repeated a covered range or dropped a later credit");
  journal.settle(3, DeletionBasis::FACET);
  expect(reopened.restore().empty() && dir->listNames().size() == 1, "settled stream retained credit");
}

void rangeCapacity() {
  auto dir = kj::newInMemoryDirectory(kj::systemPreciseCalendarClock());
  RecoveryJournal journal(*dir, db, term);
  journal.registered(space);
  journal.expose(MAX_PLANNING_RECORDS + 2);
  PublicationRanges ranges(*dir, db, term);
  ranges.record(two);
  for (auto& name: dir->listNames()) {
    if (!std::string_view(name.begin(), name.size()).ends_with(".ranges")) continue;
    auto file = dir->openFile(kj::Path::parse(name), kj::WriteMode::MODIFY);
    std::string data = std::string(name.cStr()) + "\n";
    for (uint64_t n = 2; n <= MAX_PLANNING_RECORDS + 1; ++n)
      data += fileName({File::SMALL_LOG, n, n, term}) + "\n";
    KJ_REQUIRE(data.size() == name.size() + 1 + 52 * MAX_PLANNING_RECORDS);
    data += sha256Hex(data);
    file->writeAll(kj::arrayPtr(data.data(), data.size()).asBytes());
    auto n = MAX_PLANNING_RECORDS + 2;
    reject([&] { ranges.record({db, {File::SMALL_LOG, n, n, term}}); });
    expect(ranges.restore().size() == MAX_PLANNING_RECORDS && file->readAllText() == data.c_str(),
        "capacity displaced a prior credit");
    data.back() ^= 1;
    file->writeAll(kj::arrayPtr(data.data(), data.size()).asBytes());
    expect(ranges.restore().empty(), "damaged index granted credit");
    reject([&] { ranges.record(three); });
    expect(file->readAllText() == data.c_str(), "overwrote an unreadable index");
    ranges.remove();
    expect(dir->listNames().size() == 1, "superseded term left its index");
    return;
  }
  throw std::runtime_error("missing coverage file");
}

void pendingFlush(kj::WaitScope& wait) {
  Stream s;
  Answers answers;
  ConditionalStore store(answers);
  UploadPolicy policy{30000, 64, 32u << 20, 4u << 20, 300000, 0, 696};
  Uploader writer(db, term, policy, store, s.source, ltx::codec(), bucketReadRules(), ltx::checksums());
  switchWriter(s, writer, answers, wait);
}

// Evict the publisher but keep the same shard grant. The snapshot
// replaces the listed cut, never the holder's original answer.
void prunedOpening(kj::WaitScope& wait) {
  const Term prior{2};
  const File answered{File::CUT, 4, 4, term, prior};
  const File snapshot{File::SNAPSHOT, 1, 8, term};
  for (uint64_t end: {answered.start - 1, answered.start}) {
    Stream boundary(end, answered);
    ReadPlan exact{};
    exact.through = end;
    exact.snapshot = File{File::SNAPSHOT, 1, end, term};
    boundary.source.firstOpen(boundary.writer, {}, exact);
    expect(boundary.source.cutAnswered(db, term), "snapshot did not cover the answered prefix");
  }
  Stream s(8, answered);
  auto recovered = [&](bool before) {
    std::vector<ListedObject> capture{{key(FileKey{db, snapshot}), 0, "\"snapshot\"", 800}};
    if (before) capture.push_back({key(FileKey{db, answered})});
    std::ranges::sort(capture, {}, &ListedObject::key);
    return std::get<VerifiedHistory>(VerifiedHistory::resolve(db, capture, [&](const FileKey& file, auto&) {
      expect(file.file == snapshot, "unexpected reopened file");
      auto sum = s.recovered.checksum;
      return AppliedFile{{true, 0, sum, sum}, 512, 0, 0};
    }));
  };
  {
    auto original = recovered(true);
    OwnerPublication first{db, record, binding, s.recovered, s.holder, s.owner, s.disk, s.disk.hooks()};
    first.firstOpen(s.writer, {}, original.plan());
    expect(s.writer.cuts == std::vector{answered}, "missing original answer");
  }
  auto image = recovered(false);
  const auto& plan = image.plan();
  expect(plan.cutChain.empty() && plan.snapshot == snapshot && plan.through == 8, "cut still listed");
  auto hooks = s.disk.hooks();
  hooks.point = {};
  OwnerPublication source{db, record, binding, s.recovered, s.holder, s.owner, s.disk, hooks};
  Answers answers;
  ConditionalStore store(answers);
  UploadPolicy policy{30000, 64, 32u << 20, 4u << 20, 300000, 0, 696};
  Uploader writer(db, term, policy, store, source, ltx::codec(), bucketReadRules(), ltx::checksums());
  auto invalid = [&](ReadPlan candidate) {
    reject([&] { source.firstOpen(writer, {}, candidate); });
    expect(!source.cutAnswered(db, term), "invalid plan opened the publisher");
  };
  auto candidate = plan;
  candidate.snapshot.reset();
  invalid(candidate);
  candidate.snapshot = snapshot;
  candidate.snapshot->term = prior;
  invalid(candidate);
  candidate.snapshot->term = 4;
  invalid(candidate);
  candidate.snapshot = snapshot;
  candidate.snapshot->end = answered.start - 2;
  invalid(candidate);
  candidate.snapshot->end = 9;
  invalid(candidate);
  candidate.snapshot = snapshot;
  candidate.cutChain = {{File::CUT, 5, 5, term, prior}};
  invalid(candidate);
  candidate.cutChain = {{File::CUT, 9, 9, 4, term}};
  invalid(candidate);
  source.firstOpen(writer, {}, plan);
  expect(source.cutAnswered(db, term) && s.holder.answeredCut(db) == answered &&
      !source.prefixInBucket(db, term, 8), "snapshot changed the answer or bypassed registration");
  auto next = s.append(1);
  s.disk.flushes.at(0)->fulfill();
  expect(next.wait(wait) == Confirmation::CONFIRMED && source.chainChecksum(db, 8) == s.recovered.checksum,
      "missing snapshot predecessor");
  s.owner.stopConfirming();
  auto drain = source.drain(writer, 9);
  FileKey ninth{db, {File::SMALL_LOG, 9, 9, term}};
  expect(!drain.poll(wait) && answers.sent == std::vector{ninth}, "reopen republished the prefix");
  answers.first.fulfiller->fulfill();
  drain.wait(wait);
  expect(s.owner.drained() && source.prefixInBucket(db, term, 9) && s.holder.answeredCut(db) == answered,
      "commit after snapshot did not drain");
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
  expect(source.chainChecksum(db, 1) == s.disk.points.at(1).checksum && source.chainPageSize(db, 2) == 512,
      "released tail unavailable before publication");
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
  expect(source.chainChecksum(db, 1) == s.disk.points.at(1).checksum, "retired a live file boundary");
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

int main(int argc, char** argv) {
  auto io = kj::setupAsyncIo();
  auto& wait = io.waitScope;
  for (std::string_view kind: {"root", "facet", "d1"}) {
    if (argc == 2 && std::string_view(argv[1]) == kind) {
      renewedOpening(wait, kind);
      return 0;
    }
  }
  if (argc == 2 && (std::string_view(argv[1]) == "hot" || std::string_view(argv[1]) == "outage")) {
    ownerTiming(wait, std::string_view(argv[1]) == "outage");
    return 0;
  }
  if (argc == 2 && (std::string_view(argv[1]) == "large-merges" ||
      std::string_view(argv[1]) == "compressed-merges")) {
    largeMerges(wait, std::string_view(argv[1]) == "compressed-merges" ? Load::COMPRESSED_HISTORY : Load::RANDOM_HISTORY);
    return 0;
  }
  if (argc == 2 && std::string_view(argv[1]) == "history") {
    sustainedPublication(wait, 66 * 64, false);
    return 0;
  }
  if (argc == 2 && std::string_view(argv[1]) == "pressure") {
    idleReopen(wait, true);
    return 0;
  }
  if (argc == 2 && std::string_view(argv[1]) == "mixed-version") {
    mixedVersionMaintenance(wait, false);
    mixedVersionMaintenance(wait, true);
    return 0;
  }
  if (argc == 2 && std::string_view(argv[1]) == "opening-slots") {
    openingSlots(wait);
    return 0;
  }
  if (argc == 2 && std::string_view(argv[1]) == "merge-changed-inputs") {
    changedMergeInputs(wait, true);
    changedMergeInputs(wait, false);
    return 0;
  }
  for (auto [name, mode]: {std::pair{"merge-crossing-live", Crossing::LIVE},
      {"merge-crossing-successor", Crossing::SUCCESSOR}, {"merge-crossing-open", Crossing::OPEN},
      {"merge-crossing-partner", Crossing::PARTNER}}) {
    if (argc == 2 && std::string_view(argv[1]) == name) {
      crossingMerge(wait, mode);
      return 0;
    }
  }
  for (auto [name, mode]: {
      std::pair{"cleanup-snapshot", MaintenanceCase::SNAPSHOT}, {"cleanup-stop", MaintenanceCase::STOP},
      {"cleanup-record", MaintenanceCase::RECORD}, {"opening-snapshot", MaintenanceCase::OPEN},
      {"opening-tiny", MaintenanceCase::TINY}, {"opening-reader", MaintenanceCase::READER},
      {"opening-deadline", MaintenanceCase::DEADLINE}, {"opening-slow", MaintenanceCase::SLOW},
      {"opening-decoded", MaintenanceCase::DECODED}, {"opening-encoded", MaintenanceCase::ENCODED},
      {"opening-count", MaintenanceCase::COUNT}, {"opening-run", MaintenanceCase::RUN},
      {"opening-stream", MaintenanceCase::STREAM},
      {"merge-limit", MaintenanceCase::MERGE}, {"merge-stop", MaintenanceCase::STOP_MERGE},
      {"merge-stop-output", MaintenanceCase::STOP_OUTPUT}, {"merge-stop-started", MaintenanceCase::STOP_STARTED},
      {"replay-stop", MaintenanceCase::STOP_REPLAY}}) {
    if (argc == 2 && std::string_view(argv[1]) == name) {
      maintenanceHistory(wait, mode);
      return 0;
    }
  }
  if (argc == 2 && std::string_view(argv[1]) == "peak") {
    periodicPacking(wait, false, true);
    return 0;
  }
  KJ_REQUIRE(argc == 1);
  periodicPacking(wait, false);
  periodicPacking(wait, true);
  failedPrune();
  visibleIndex();
  visibleJournal(wait);
  individualCredit(wait);
  interruptedCleanup();
  rangeCapacity();
  afterReplay(wait);
  supersededReceipt(wait);
  overlappingDrains(wait);
  obsoleteLookup(wait);
  reopen();
  survivingCut();
  prunedOpening(wait);
  released(wait);
  listedSnapshot(wait);
  periodicOwner(wait, true);
  periodicOwner(wait, false);
  idleReopen(wait);
  testSettings();
  largeMerges(wait, Load::BUSY);
  largeMerges(wait, Load::OVERSIZED);
  largeMerges(wait, Load::SINGLE_FIT);
  sustainedPublication(wait, 256, false);
  sustainedPublication(wait, 384, true);
  overlappingTurns(wait);
  earlyMerge(wait);
  liveUploads(wait);
  clearThenWrite(wait, false);
  clearThenWrite(wait, true);
  boundedSweeps(wait);
  cyclingWrites(wait);
  oversizedImage(wait);
  imageContention(wait);
  flushDuringSnapshot(wait);
  heldScratch(wait, UploadScratch::Operation::WRITE);
  heldScratch(wait, UploadScratch::Operation::READ);
  failedTransfer(wait);
  deferMovingGap(wait);
  idleCleanup(wait, false);
  idleCleanup(wait, true, true);
  idleCleanup(wait, true);
  verifyRegistration(wait);
  retryRegistration(wait);
  pendingFlush(wait);
  splitPredecessor(wait);
  drainAuthority(wait);
  unsentTail(wait);
  staleExit(wait);
  cancelledExit(wait);
  uncertainImage(wait);
  settlementClock(wait);
  clockHorizon(wait);
  committedPrefix(wait);
  kernelWrites(wait);
}
