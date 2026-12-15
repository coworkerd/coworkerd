#include "owner-publication.h"
#include "commit-publication.h"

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
  bool live = true;
  std::optional<LiveFacet> registration;
  std::map<uint64_t, PublicationPoint> points;
  std::vector<kj::Own<kj::PromiseFulfiller<void>>> flushes;
  std::function<kj::Promise<void>()> check = [] { return kj::READY_NOW; };

  uint64_t recordBytes(const CommitFrames& c) const override { return c.frames.size() + 64; }
  bool openAndLeased(const TermRecord& r) const override { return live && r.number == record.number; }
  std::string oldPage(uint64_t, uint32_t) override { KJ_FAIL_REQUIRE("unverified recovery"); }
  uint64_t monotonicMs() const override { return 1; }
  kj::Promise<void> waitUntil(uint64_t) override { return kj::NEVER_DONE; }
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
    return {[&] { return registration; }, [&](uint64_t n) { return points.at(n); },
      {}, {}, [](Term) -> kj::Promise<bool> { return true; }, {}};
  }
};

struct Writer {
  std::vector<File> cuts;
  void firstOpen(std::span<const ListedObject>, const ReadPlan& plan) { cuts = plan.cutChain; }
};

struct Stream {
  Disk disk;
  ShardOpenings holder;
  std::unique_ptr<NodeUploadBudget> budget = makeNodeUploadBudget();
  RecoveredDatabase recovered;
  OwnerLog owner{db, record, recovered, {512, {}}, defaultPendingLimits(1000),
      disk, ltx::checksums(), *budget};
  OwnerPublication source{db, record, binding, recovered, holder, owner, disk, disk.hooks()};
  Writer writer;

  explicit Stream(uint64_t seed = 0, File answer = cut)
      : holder(shard, 4, answer.term),
        recovered{seed, seed ? ltx::checksums().databaseChecksum(512, {}) : 0, 512, 0} {
    holder.answered({db, answer});
    if (answer.term != term) holder.partnersChanged(answer.term, term);
  }
  void open() {
    ReadPlan plan{};
    plan.cutChain = {cut};
    source.firstOpen(writer, {}, plan);
    expect(writer.cuts == plan.cutChain, "lost opener cut validator");
  }
  kj::Promise<Confirmation> append(uint32_t n) {
    CommitFrames input{1000 + n, 512, std::string(24, 0)};
    input.frames[3] = input.frames[7] = char(n);
    std::mt19937 generator(n);
    for (unsigned i = 0; i < 512; ++i) input.frames.push_back(char(generator() & 255));
    auto ticket = std::get<Ticket>(owner.reserve(disk.recordBytes(input)));
    return owner.append(std::move(ticket), std::move(input), 1000);
  }
};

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

struct Answers {
  std::vector<FileKey> sent;
  kj::PromiseFulfillerPair<void> first = kj::newPromiseAndFulfiller<void>();
  kj::PromiseFulfillerPair<void> second = kj::newPromiseAndFulfiller<void>();
  kj::Promise<void> create(FileKey file) {
    sent.push_back(file);
    return sent.size() == 1 ? kj::mv(first.promise) : kj::mv(second.promise);
  }
};

struct ConditionalStore final: UploadStore {
  Answers& answers;
  explicit ConditionalStore(Answers& answers): answers(answers) {}

  kj::Promise<CreateResult> createSmallLog(FileKey file, std::string bytes) override {
    expect(bytes.size() <= 696, "conditional request exceeded the old limit");
    auto decoded = ltx::codec().read(bytes.size(), [&](uint64_t offset, uint64_t size) {
      return bytes.substr(offset, size);
    }, [](uint32_t, std::string_view) {});
    expect(decoded.header.first == file.file.start && decoded.header.last == file.file.end,
        "wrong LTX range in split upload");
    co_await answers.create(file);
    co_return CreateResult{true, 200};
  }
  kj::Promise<ObjectListingPage> list(Database, std::string) override { KJ_UNREACHABLE; }
  kj::Promise<std::optional<ListedObject>> probe(FileKey) override { KJ_UNREACHABLE; }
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

void switchWriter(Stream& s, Uploader& writer, Answers& store, kj::WaitScope& wait) {
  ReadPlan plan{};
  plan.cutChain = {cut};
  s.source.firstOpen(writer, {}, plan);
  auto a = s.append(1);
  auto b = s.append(2);
  s.disk.flushes.at(0)->fulfill();
  expect(a.wait(wait) == Confirmation::CONFIRMED && !b.poll(wait), "missing outstanding flush");
  auto settled = kj::newPromiseAndFulfiller<void>();
  bool installed = false, stopped = false;
  PublicationSwitch gate{
    [] { return 1; },
    [](PublicationSwitch::Check check) -> kj::Promise<bool> {
      expect(!check(600, 512, 536, false), "incompatible writer marked safe");
      return true;
    },
    [&] { s.owner.stopConfirming(); stopped = true; },
    [&] { return kj::mv(settled.promise); },
    [&] { return s.source.drain(writer, 2); },
    [&] { return s.owner.drained(); },
    [&](PublicationPolicy, uint64_t) { installed = true; }};
  auto change = gate.change(PublicationPolicy(ltxBlockEncoder({3, 0}, 695)), 80ull << 20);
  expect(!change.poll(wait) && stopped && !installed && store.sent.empty(), "skipped pending disk work");
  s.disk.flushes.at(1)->fulfill();
  wait.poll();
  settled.fulfiller->fulfill();
  expect(!change.poll(wait) && !installed && store.sent == std::vector{one}, "changed before first reply");
  store.first.fulfiller->fulfill();
  expect(!change.poll(wait) && !installed && !s.owner.drained() &&
      store.sent == std::vector{one, two}, "changed before second reply");
  store.second.fulfiller->fulfill();
  change.wait(wait);
  expect(installed && s.owner.drained() && b.wait(wait) == Confirmation::NOT_CONFIRMED,
      "missing upload or new confirmation after stop");
}

void pendingFlush(kj::WaitScope& wait) {
  Stream s;
  Answers answers;
  ConditionalStore store(answers);
  UploadPolicy policy{30000, 64, 32u << 20, 4u << 20, 300000, 0, 696};
  Uploader writer(db, term, policy, store, s.source, ltx::codec(), bucketReadRules(), ltx::checksums());
  switchWriter(s, writer, answers, wait);
}
}  // namespace

int main() {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  reopen();
  survivingCut();
  released(wait);
  pendingFlush(wait);
}
