#include "departure-store.h"
#include "bucket-members.h"
#include "inter-node-generation.h"
#include "state/fresh-bucket.h"

#include <kj/compat/http.h>

#include <algorithm>
#include <cstdlib>
#include <fcntl.h>
#include <filesystem>
#include <sys/file.h>
#include <unistd.h>

namespace {
using namespace coworkerd;
using namespace coworkerd::data;

constexpr auto FORMAT = state::integration::FORMAT;
const Shard shard{std::string(64, 'a'), 0};
const Database db{{shard.namespaceId, std::string(64, 'b')}, 0};
const Member self{"departing", 2};
const state::NodeRegistration registration{self.nodeId, "current", self.nodeEpoch};
const TermRecord open{shard, 1, self, registration.instance, std::string(32, 'a'), {}, 0};
const auto termKey = key(TermKey{shard, open.number, TermKey::TERM});
const auto releaseKey = key(TermKey{shard, open.number, TermKey::END});
const auto retirementKey = state::key(state::RetiredNodeKey{self.nodeId});
const auto logKey = key(FileKey{db, {File::SMALL_LOG, 1, 1, open.number}});
const auto hintKey = key(AlarmHint{shard, db.object.objectId, open.number, 1, 0});

struct Scratch {
  std::string location = (std::filesystem::temp_directory_path() / "node-departure-XXXXXX").string();
  kj::AutoCloseFd lock;
  Scratch() {
    KJ_REQUIRE(mkdtemp(location.data()) != nullptr);
    lock = KJ_SYSCALL_FD(::open(location.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC));
    KJ_SYSCALL(::flock(lock, LOCK_EX | LOCK_NB));
    kj::newDiskDirectory(duplicate())->openFile(kj::Path({"cluster-id"}), kj::WriteMode::CREATE)
        ->writeAll(kj::str(std::string(32, 'a').c_str()));
  }
  ~Scratch() { std::filesystem::remove_all(location); }
  kj::AutoCloseFd duplicate() { return KJ_SYSCALL_FD(fcntl(lock, F_DUPFD_CLOEXEC, 0)); }
  std::unique_ptr<VoluntaryDepartureStore> load() {
    return makeDepartureStore(duplicate(), {FORMAT, std::string(32, 'a')}, self.nodeId, [] { return true; });
  }
};

// The normal object store client still issues conditional creates, lists
// and exact GETs. Control the arrival of single records without a clock.
struct Bucket final: kj::HttpService {
  kj::HttpHeaderTable headers;
  std::map<std::string, std::string> files{
    {termKey, encodeTerm(open, FORMAT)},
  };
  std::vector<std::string> puts;
  bool loseRelease = false, hideReleaseRead = false;
  bool loseRetirement = false;
  unsigned requests = 0;
  std::string conflict, unavailable;

  kj::Promise<void> request(kj::HttpMethod method, kj::StringPtr url, const kj::HttpHeaders& in,
      kj::AsyncInputStream& input, Response& response) override {
    ++requests;
    std::string_view path(url.begin(), url.size());
    kj::HttpHeaders out(headers);
    out.addPtr("Date", kj::str("Tue, 01 Dec 2026 12:00:00 GMT"));
    auto send = [&](uint code, kj::StringPtr label, std::string body) -> kj::Promise<void> {
      auto stream = response.send(code, label, out, body.size());
      if (!body.empty()) co_await stream->write(kj::arrayPtr(body.data(), body.size()).asBytes());
    };
    if (path.find("list-type=2") != path.npos) {
      KJ_REQUIRE(method == kj::HttpMethod::GET);
      auto at = path.find("shards%2F");
      auto prefix = path.find("members%2F") != path.npos ? std::string(MEMBERS_PREFIX)
          : termsPrefix({shard.namespaceId, uint32_t(at == path.npos ? 0 : atoi(path.data() + at + 9))});
      std::string xml = "<ListBucketResult><IsTruncated>false</IsTruncated>";
      for (const auto& [name, bytes]: files) {
        if (!name.starts_with(prefix)) continue;
        xml += "<Contents><Key>" + name + "</Key><LastModified>2026-12-01T12:00:00Z</LastModified>"
            "<Size>" + std::to_string(bytes.size()) + "</Size><ETag>v1</ETag></Contents>";
      }
      xml += "</ListBucketResult>";
      co_await send(200, "OK", std::move(xml));
      co_return;
    }
    path = path.substr(0, path.find('?'));
    KJ_REQUIRE(path.starts_with("/unit/"));
    auto name = std::string(path.substr(6));
    if (method == kj::HttpMethod::PUT) {
      bool conditional = false;
      in.forEach([&](kj::StringPtr header, kj::StringPtr value) {
        if (!strcasecmp(header.cStr(), "if-none-match")) conditional = value == "*";
      });
      KJ_REQUIRE(conditional);
      auto bytes = co_await input.readAllText();
      puts.push_back(name);
      if (name == conflict) {
        co_await send(409, "Conflict", "<Error><Code>ConditionalRequestConflict</Code></Error>");
      } else if (!files.emplace(name, std::string(bytes.begin(), bytes.size())).second) {
        co_await send(412, "Precondition Failed", "<Error><Code>PreconditionFailed</Code></Error>");
      } else if (name == releaseKey && std::exchange(loseRelease, false)) {
        hideReleaseRead = true;
        kj::throwFatalException(KJ_EXCEPTION(DISCONNECTED, "lost release reply"));
      } else if (name == retirementKey && std::exchange(loseRetirement, false)) {
        kj::throwFatalException(KJ_EXCEPTION(DISCONNECTED, "lost retirement reply"));
      } else {
        co_await send(200, "OK", {});
      }
    } else if (method == kj::HttpMethod::DELETE) {
      files.erase(name);
      co_await send(204, "No Content", {});
    } else {
      KJ_REQUIRE(method == kj::HttpMethod::GET);
      if (name == unavailable) {
        co_await send(503, "Service Unavailable", "<Error><Code>SlowDown</Code></Error>");
        co_return;
      }
      auto file = files.find(name);
      if (file == files.end() || (name == releaseKey && std::exchange(hideReleaseRead, false)))
        co_await send(404, "Not Found", "<Error><Code>NoSuchKey</Code></Error>");
      else co_await send(200, "OK", file->second);
    }
  }
};

struct Directory final: state::NodeDirectory {
  state::NodeRegistration newestRegistration = registration;
  std::optional<std::string> boundNodeId() const override { return self.nodeId; }
  bool recorded(const state::NodeRegistration& value) const override {
    return value == registration || value == state::NodeRegistration{self.nodeId, registration.instance, 1};
  }
  kj::Promise<std::optional<state::NodeRegistration>> newest(std::string id) override {
    KJ_REQUIRE(id == self.nodeId);
    return std::optional{newestRegistration};
  }
  kj::Promise<bool> retired(std::string) override { return false; }
  kj::Promise<bool> bindAndFlush(state::NodeRegistration) override { KJ_UNREACHABLE; }
  bool activateIfCurrent(const state::NodeRegistration&) override { KJ_UNREACHABLE; }
};

ObjectStoreConfig config(uint port) {
  ObjectStoreConfig result;
  result.endpoint = "http://127.0.0.1:" + std::to_string(port);
  result.bucket = result.accessKey = result.secretKey = "unit";
  result.max503Retries = 0;
  return result;
}

struct Fixture {
  kj::AsyncIoContext io = kj::setupAsyncIo();
  Scratch scratch;
  Bucket bucket;
  kj::Own<kj::ConnectionReceiver> listener = io.provider->getNetwork().parseAddress("127.0.0.1", 0)
      .wait(io.waitScope)->listen();
  kj::HttpServer server{io.provider->getTimer(), bucket.headers, bucket};
  kj::Promise<void> serving = server.listenHttp(*listener).eagerlyEvaluate(nullptr);
  ObjectStore objects{config(listener->getPort()), io.provider->getNetwork(), io.provider->getTimer()};
  std::unique_ptr<RetirementStore> retirement = makeRetirementStore(objects, FORMAT);
  Directory directory;
  RetirementView view;
  unsigned stops = 0;
  // A change notice cannot be read. Everything else about the node is known.
  explicit Fixture(bool noticeMissing = false): noticeMissing(noticeMissing) {}
  const bool noticeMissing;
  bool informed = false;  // the node's own rounds are fresh
  DepartureAuthority authority{directory, *retirement, registration, view, [] { return true; }, [this] { ++stops; },
      [this] { return informed; }, noticeMissing
          ? std::function<kj::Promise<bool>()>([] { return kj::Promise<bool>(false); }) : nullptr};
  bool ownersStopped = false, partnerClosed = false, partnerSettled = false, inventoryTaken = false;
  bool partnerDrained = false, confirmedStopped = false;
  unsigned discarded = 0;
  std::optional<TermRecord> dispatched;
  bool includeOwned = true, includeRetained = false, publish = true;
  kj::Promise<void> publicationGate{kj::READY_NOW};
  kj::Own<kj::PromiseFulfiller<void>> entered;
  std::function<kj::Promise<void>(TermRecord)> writerGrant;
  bool publicationStarted = false;

  DepartureWork work(bool permanent = true) {
    return {
      .stopOwners = [this] { ownersStopped = true; },
      .stopConfirming = [this](const TermRecord& term) {
        KJ_REQUIRE(ownersStopped && term == open);
        confirmedStopped = true;
      },
      .settleAndFreeze = [this, permanent]() -> kj::Promise<DepartureWork::Inventory> {
        KJ_REQUIRE(ownersStopped && partnerClosed == permanent && partnerSettled == permanent);
        inventoryTaken = true;
        DepartureWork::Inventory state;
        if (includeOwned) state.owned.push_back(open);
        if (includeRetained) {
          state.retained.streams.push_back({{db, open.number, true, 1}, shard.number, {512}});
        }
        co_return state;
      },
      .closePartner = [this]() -> kj::Promise<void> { partnerClosed = true; return kj::READY_NOW; },
      .settlePartner = [this]() -> kj::Promise<void> {
        KJ_REQUIRE(partnerClosed);
        partnerSettled = true;
        return kj::READY_NOW;
      },
      .drainPartner = [this]() -> kj::Promise<void> {
        KJ_REQUIRE(inventoryTaken && partnerSettled);
        partnerDrained = true;
        return kj::READY_NOW;
      },
      .active = [](std::string) -> kj::Promise<bool> { return true; },
      .reclaim = [](std::string) -> kj::Promise<void> { KJ_UNREACHABLE; },
      .handover = [this, permanent](TermRecord term) -> kj::Promise<Handover> {
        KJ_REQUIRE(term == open && partnerDrained == permanent && confirmedStopped);
        return Handover{1, [](TermRecord term, size_t offset) -> kj::Promise<std::optional<Handover::Page>> {
          KJ_REQUIRE(term == open && offset == 0);
          return std::optional{Handover::Page{1, {{db, open.number, 1}}}};
        }, [this](Database database, Term epoch) -> kj::Promise<OwnerEvidence> {
          auto reply = co_await objects.get(logKey);
          co_return OwnerEvidence{std::move(database), epoch, true, 1, uint64_t(reply.status == 200)};
        }, [](std::string) -> kj::Promise<bool> { KJ_UNREACHABLE; }};
      },
      .hints = [this](TermRecord, const Handover&, const OwnerInventory&, DepartureWork::Send send) {
        return send([this]() -> kj::Promise<void> { (void)co_await objects.createOnce(hintKey, "hint"); });
      },
      .publish = [this](TermRecord, const Handover&, const OwnerInventory&, DepartureWork::Send send)
          -> kj::Promise<void> {
        publicationStarted = true;
        if (entered && entered->isWaiting()) entered->fulfill();
        co_await kj::mv(publicationGate);
        if (publish) {
          if (writerGrant) co_await writerGrant(open);
          co_await send([this]() -> kj::Promise<void> { (void)co_await objects.createOnce(logKey, "log"); });
        }
      },
      .notify = [](Member, std::optional<uint64_t>) -> kj::Promise<void> { KJ_UNREACHABLE; },
      .terms = [this](const Shard& scope) -> std::unique_ptr<TermStore> {
        TermChecks checks{};
        checks.dispatched = [this](const TermRecord& term) { return dispatched == term; };
        checks.live = [this] { return authority.live(); };
        checks.grant = [](TermChecks::Attempt attempt) { return attempt(); };
        checks.retired = [](std::string) -> kj::Promise<bool> { return false; };
        checks.fenced = [](const TermRecord&) { return false; };
        checks.receipt = [this](const TermRecord& term, bool install) -> kj::Promise<void> {
          KJ_REQUIRE(!install && term == open && bucket.files.contains(termKey));
          ++discarded;
          return kj::READY_NOW;
        };
        checks.marker = [] { return kj::Promise<void>(kj::READY_NOW); };
        checks.active = [] { return kj::Promise<bool>(true); };
        return std::make_unique<BucketTerms<ObjectStore, TermCodecs>>(objects, TermCodecs{FORMAT}, scope, self,
            std::move(checks));
      },
      .clock = [] { return 1; },
    };
  }

  void wait(kj::Promise<void> operation) {
    io.provider->getTimer().timeoutAfter(5 * kj::SECONDS, kj::mv(operation)).wait(io.waitScope);
  }

  void rejection(kj::Promise<void> operation, std::string_view reason) {
    try {
      wait(kj::mv(operation));
    } catch (const kj::Exception& error) {
      KJ_REQUIRE(std::string_view(error.getDescription().cStr()).find(reason) != std::string_view::npos, error);
      return;
    }
    KJ_FAIL_REQUIRE("unsafe departure succeeded");
  }
};

StopPlan plan() { return {self, StopReason::PERMANENT, {}, {}}; }

void publication() {
  Fixture f;
  {
    auto disk = f.scratch.load();
    VoluntaryDepartureController local(self.nodeId, *disk);
    f.wait(local.recover());
    NodeDeparture io(local, *f.retirement, f.authority, f.work());
    f.publish = false;
    f.rejection(io.run(plan()), "unpublished owner stream");
    KJ_REQUIRE(f.publicationStarted && f.bucket.files.contains(hintKey) && !f.bucket.files.contains(releaseKey) &&
        !f.bucket.files.contains(retirementKey), "release escaped publication proof");
  }
  // The writer is gone after restart. The synced term obligation is still
  // discoverable even though the new CONTROL inventory has no live owner.
  auto disk = f.scratch.load();
  VoluntaryDepartureController local(self.nodeId, *disk);
  f.wait(local.recover());
  KJ_REQUIRE(!local.mayAcceptPartnerAppend() && !local.mayOpenOrOwnShard() && !local.mayConfirmLocalWrite() &&
      local.state().pendingLiveUploads.size() == 1, "lost departure fence or term after restart");
  f.includeOwned = false;
  f.publish = true;
  f.publicationGate = kj::READY_NOW;
  f.bucket.loseRelease = true;
  NodeDeparture resumed(local, *f.retirement, f.authority, f.work());
  f.rejection(resumed.run(plan()), "unresolved end dispatch");
  KJ_REQUIRE(local.state().pendingLiveUploads.size() == 1 && !local.state().retirementDispatched &&
      f.bucket.files.contains(releaseKey), "uncertain release lost its durable obligation");
  // The retirement lands and its answer is lost. What the rounds read before
  // says nothing about it.
  f.informed = f.bucket.loseRetirement = true;
  f.wait(resumed.run(plan()));
  KJ_REQUIRE(!f.bucket.loseRetirement, "the retirement's answer was not lost");
  auto& puts = f.bucket.puts;
  auto log = std::ranges::find(puts, logKey);
  auto release = std::ranges::find(puts, releaseKey);
  auto retired = std::ranges::find(puts, retirementKey);
  KJ_REQUIRE(log < release && release < retired && retired != puts.end() &&
      std::ranges::count(puts, releaseKey) == 1 && local.state().retirementDispatched &&
      local.state().pendingLiveUploads.empty() && f.stops == 1 && !f.authority.live(),
      "wrong publication, confirmed release or retirement order");
}

TermRecord successor() {
  auto next = open;
  ++next.number;
  next.owner = {"successor", 1};
  next.instance = "successor";
  next.nonce = std::string(32, 'b');
  return next;
}

// R2. A crash can leave a synced state-0 receipt with no request,
// a winning PUT, or a competing winner. No database has been opened.
void proposedDeparture() {
  enum Outcome { ABSENT, OWN, OTHER };
  for (auto result: {ABSENT, OWN, OTHER}) {
    Fixture f;
    if (result == ABSENT) f.bucket.files.clear();
    if (result == OTHER) {
      auto rival = successor();
      rival.number = open.number;
      f.bucket.files[termKey] = encodeTerm(rival, FORMAT);
    }
    auto disk = f.scratch.load();
    VoluntaryDepartureController local(self.nodeId, *disk);
    f.wait(local.recover());
    auto work = f.work();
    work.settleAndFreeze = [&]() -> kj::Promise<DepartureWork::Inventory> {
      KJ_REQUIRE(f.ownersStopped && f.partnerClosed && f.partnerSettled);
      f.inventoryTaken = true;
      co_return DepartureWork::Inventory{{}, {}, {{open, true}}};
    };
    work.handover = [](TermRecord term) -> kj::Promise<Handover> {
      KJ_REQUIRE(term == open);
      return Handover{1, [](TermRecord, size_t) -> kj::Promise<std::optional<Handover::Page>> {
        return std::optional{Handover::Page{0, {}}};
      }, {}, {}};
    };
    work.hints = {};
    work.publish = [](TermRecord, const Handover&, const OwnerInventory&, DepartureWork::Send) {
      return kj::Promise<void>(kj::READY_NOW);
    };
    NodeDeparture io(local, *f.retirement, f.authority, std::move(work));
    f.wait(io.run(plan()));
    auto& files = f.bucket.files;
    auto& puts = f.bucket.puts;
    KJ_REQUIRE(f.discarded == 1 && files.contains(retirementKey));
    KJ_REQUIRE(std::ranges::count(puts, termKey) == (result == ABSENT ? 1 : 0));
    if (result == OTHER) {
      KJ_REQUIRE(!files.contains(releaseKey), "released another owner's term");
    } else {
      KJ_REQUIRE(files.at(termKey) == encodeTerm(open, FORMAT));
      KJ_REQUIRE(files.at(releaseKey) == encodeEnd({shard, open.number, self, EndMark::RELEASED}, FORMAT));
      KJ_REQUIRE(std::ranges::find(puts, releaseKey) < std::ranges::find(puts, retirementKey));
    }
  }
}

// The route or partner monitor can be gone before the conditional PUT
// returns. The bucket and the real departure reader decide who won.
void dispatchedDeparture() {
  enum Outcome { FIRST, CONTINUATION, LATE, RIVAL, PRIOR, RESTART, EXPIRED, UNBOUND };
  for (auto result: {FIRST, CONTINUATION, LATE, RIVAL, PRIOR, RESTART, EXPIRED, UNBOUND}) {
    Fixture f;
    auto sent = open;
    sent.partners = {"peer"};
    sent.confirmations = 1;
    const bool changing = result == CONTINUATION || result == LATE;
    if (changing) {
      f.bucket.files.emplace(releaseKey, encodeEnd({shard, 1, self, EndMark::CONTINUED}, FORMAT));
      ++sent.number;
      sent.nonce.assign(32, 'd');
    } else {
      f.bucket.files.clear();
    }
    if (result == PRIOR || result == RESTART || result == EXPIRED) sent.owner.nodeEpoch = 1;
    auto name = key(TermKey{shard, sent.number, TermKey::TERM});
    auto end = key(TermKey{shard, sent.number, TermKey::END});
    if (result == PRIOR || result == RESTART || result == CONTINUATION) f.bucket.files[name] = encodeTerm(sent, FORMAT);
    if (result == RIVAL) {
      auto rival = sent;
      rival.owner = {"other", 1};
      f.bucket.files[name] = encodeTerm(rival, FORMAT);
    }
    auto disk = f.scratch.load();
    VoluntaryDepartureController local(self.nodeId, *disk);
    f.wait(local.recover());
    if (result != UNBOUND && result != RESTART) f.dispatched = sent;
    auto work = f.work(false);
    work.settleAndFreeze = [&]() -> kj::Promise<DepartureInventory> {
      KJ_REQUIRE(f.ownersStopped);
      DepartureInventory inventory;
      if (changing) inventory.owned.push_back(open);
      if (result != RESTART) inventory.partnered.push_back(sent);
      co_return inventory;
    };
    if (result == RESTART) {
      // After a process restart no dispatch, OPEN or unuploaded bytes
      // remain. Only the bucket can identify the prior partnered term. An
      // ordinary stop does not look for it: without this node its successor
      // needs no mark, and with it the return ends the term.
      work.discover = [](DepartureWork::Visit) -> kj::Promise<void> { KJ_FAIL_REQUIRE("scanned at an ordinary stop"); };
    }
    work.stopConfirming = [&](const TermRecord& term) { KJ_REQUIRE(term == open || term == sent); };
    work.handover = [&](TermRecord term) -> kj::Promise<Handover> {
      KJ_REQUIRE(term == open || (term == sent && term.owner == self));
      return Handover{1, [](TermRecord, size_t) -> kj::Promise<std::optional<Handover::Page>> {
        return std::optional{Handover::Page{0, {}}};
      }, {}, {}};
    };
    work.hints = {};
    work.publish = [](TermRecord, const Handover&, const OwnerInventory&, DepartureWork::Send) {
      return kj::Promise<void>(kj::READY_NOW);
    };
    NodeDeparture io(local, *f.retirement, f.authority, std::move(work));
    auto run = io.run({self, StopReason::MAINTENANCE, {}, {}});
    if (result == UNBOUND) f.rejection(kj::mv(run), "unbound term replay");
    else f.wait(kj::mv(run));
    if (result == RESTART) {
      KJ_REQUIRE(!f.bucket.files.contains(end));
      f.includeOwned = false;
      auto leaving = f.work();
      leaving.discover = [](DepartureWork::Visit visit) -> kj::Promise<void> { co_await visit(shard); };
      NodeDeparture forGood(local, *f.retirement, f.authority, std::move(leaving));
      f.wait(forGood.run(plan()));
    }
    KJ_REQUIRE(std::ranges::count(f.bucket.puts, name) == (result == FIRST || result == LATE ? 1 : 0));
    if (result == RIVAL || result == EXPIRED || result == UNBOUND) {
      KJ_REQUIRE(!f.bucket.files.contains(end));
    } else {
      KJ_REQUIRE(f.bucket.files.contains(end) && f.bucket.files.at(name) == encodeTerm(sent, FORMAT) &&
          f.bucket.files.at(end) == encodeEnd({shard, sent.number, self,
              result == PRIOR || result == RESTART ? EndMark::TAKEN : EndMark::RELEASED}, FORMAT));
    }
  }
}

void retainedInventory() {
  Fixture f;
  f.includeOwned = false;
  f.includeRetained = true;
  auto next = successor();
  f.bucket.files.emplace(releaseKey, encodeEnd({shard, 1, self, EndMark::CONTINUED}, FORMAT));
  f.bucket.files.emplace(key(TermKey{shard, next.number, TermKey::TERM}), encodeTerm(next, FORMAT));
  auto disk = f.scratch.load();
  VoluntaryDepartureController local(self.nodeId, *disk);
  f.wait(local.recover());
  NodeDeparture io(local, *f.retirement, f.authority, f.work());
  f.wait(io.run(plan()));
  auto& puts = f.bucket.puts;
  auto log = std::ranges::find(puts, logKey);
  auto release = std::ranges::find(puts, releaseKey);
  auto retired = std::ranges::find(puts, retirementKey);
  KJ_REQUIRE(log < retired && retired != puts.end() && release == puts.end() &&
      !f.bucket.files.contains(key(TermKey{shard, next.number, TermKey::END})),
      "retained suffix missed or released the successor");
}

// The returning owner opened one database in the new term and settled
// its excluded suffix. Its sibling still owes a log and has no new handle.
void selectedDeparture() {
  Fixture f;
  f.includeOwned = false;
  f.includeRetained = true;
  // The prior registration lost a partnered term. A continued end
  // would already prove publication of the entire predecessor.
  auto prior = open;
  prior.owner.nodeEpoch = 1;
  prior.partners = {"peer"};
  prior.confirmations = 1;
  f.bucket.files[termKey] = encodeTerm(prior, FORMAT);
  auto next = successor();
  next.owner = open.owner;
  next.instance = open.instance;
  f.bucket.files.emplace(releaseKey, encodeEnd({shard, 1, self, EndMark::TAKEN}, FORMAT));
  f.bucket.files.emplace(key(TermKey{shard, next.number, TermKey::TERM}), encodeTerm(next, FORMAT));
  auto disk = f.scratch.load();
  VoluntaryDepartureController local(self.nodeId, *disk);
  f.wait(local.recover());
  const Database excluded{{shard.namespaceId, std::string(64, 'c')}, 0};
  unsigned reads = 0;
  auto work = f.work();
  work.stopConfirming = [&](const TermRecord& term) { KJ_REQUIRE(term == prior); };
  work.handover = [&](TermRecord previous) -> kj::Promise<Handover> {
    KJ_REQUIRE(previous == prior);
    return Handover{1, [&](TermRecord, size_t offset) -> kj::Promise<std::optional<Handover::Page>> {
      KJ_REQUIRE(offset < 2);
      return std::optional{Handover::Page{2, {{offset ? db : excluded,
          open.number, 1}}}};
    }, [&](Database database, Term epoch) -> kj::Promise<OwnerEvidence> {
      ++reads;
      if (database == excluded)
        return OwnerEvidence{database, epoch, true, 1, 0, 1, DeletionBasis::SUPERSEDED};
      KJ_REQUIRE(database == db);
      return OwnerEvidence{db, epoch, true, 1, uint64_t(f.bucket.files.contains(logKey))};
    }, {}};
  };
  NodeDeparture io(local, *f.retirement, f.authority, std::move(work));
  f.wait(io.run(plan()));
  KJ_REQUIRE(reads == 2 && f.bucket.files.contains(logKey) && f.bucket.files.contains(retirementKey) &&
      std::ranges::count(f.bucket.puts, releaseKey) == 0, "departure skipped a sibling or released a superseded term");
}

enum class Fence { TERM, EPOCH, RELEASE };

void writerFence(Fence fence) {
  Fixture f;
  auto publish = kj::newPromiseAndFulfiller<void>();
  f.publicationGate = kj::mv(publish.promise);
  auto started = kj::newPromiseAndFulfiller<void>();
  f.entered = kj::mv(started.fulfiller);
  auto disk = f.scratch.load();
  VoluntaryDepartureController local(self.nodeId, *disk);
  f.wait(local.recover());
  DepartureSession io(local, *f.retirement);
  f.writerGrant = [&](TermRecord term) { return io.authorizePublication(std::move(term)); };
  auto pending = io.run(plan(), f.authority, f.work()).eagerlyEvaluate(nullptr);
  f.wait(kj::mv(started.promise));
  KJ_REQUIRE(f.inventoryTaken && f.bucket.files.contains(hintKey) && !f.bucket.files.contains(logKey),
      "writer did not pause after freezing the inventory");
  f.wait(io.authorizePublication(open));
  std::string_view failure;
  if (fence == Fence::TERM) {
    auto next = successor();
    f.bucket.files.emplace(releaseKey, encodeEnd({shard, 1, self, EndMark::CONTINUED}, FORMAT));
    f.bucket.files.emplace(key(TermKey{shard, next.number, TermKey::TERM}), encodeTerm(next, FORMAT));
    failure = "departure writer replaced";
  } else if (fence == Fence::EPOCH) {
    ++f.directory.newestRegistration.epoch;
    failure = "departure registration replaced";
  } else {
    f.bucket.files.emplace(releaseKey, encodeEnd({shard, open.number, self, EndMark::RELEASED}, FORMAT));
    failure = "closed departure publication";
  }
  publish.fulfiller->fulfill();
  auto result = kj::runCatchingExceptions([&] { f.wait(kj::mv(pending)); });
  KJ_REQUIRE(!f.bucket.files.contains(logKey) && !f.bucket.files.contains(retirementKey) &&
      local.state().pendingLiveUploads.size() == 1, "frozen inventory authorized a fenced writer");
  KJ_IF_SOME(error, result) {
    KJ_REQUIRE(std::string_view(error.getDescription().cStr()).contains(failure), error);
  } else {
    KJ_FAIL_REQUIRE("departure writer did not reject fenced publication");
  }
  if (fence == Fence::TERM) {
    // CONTROL still has the old OPEN. A retry must reclassify it without
    // asking the writer to publish under a term it no longer owns.
    f.writerGrant = {};
    f.publicationGate = kj::READY_NOW;
    f.wait(io.run(plan(), f.authority, f.work()));
    KJ_REQUIRE(f.bucket.files.contains(logKey) && f.bucket.files.contains(releaseKey) &&
        !f.bucket.files.contains(key(TermKey{shard, successor().number, TermKey::END})) &&
        local.state().pendingLiveUploads.empty() && f.bucket.files.contains(retirementKey),
        "superseded OPEN lost its retained upload or release");
  }
}

// A stopping node whose rounds are fresh and whose lease holds. Somebody else
// can hold a later term all the same, or the node was declared lost or replaced
// and does not know. An upload whose answer can confirm a write asks, and is
// refused. One that confirms nothing goes by what the node knows.
void confirmingUpload() {
  enum Rival { NOBODY, LATER_TERM, LOST, REPLACED };
  for (auto rival: {NOBODY, LATER_TERM, LOST, REPLACED}) {
    Fixture f;
    f.informed = true;
    auto publish = kj::newPromiseAndFulfiller<void>(), started = kj::newPromiseAndFulfiller<void>();
    f.publicationGate = kj::mv(publish.promise);
    f.entered = kj::mv(started.fulfiller);
    auto disk = f.scratch.load();
    VoluntaryDepartureController local(self.nodeId, *disk);
    f.wait(local.recover());
    DepartureSession io(local, *f.retirement);
    auto pending = io.run({self, StopReason::MAINTENANCE, {}, {}}, f.authority, f.work(false)).eagerlyEvaluate(nullptr);
    f.wait(kj::mv(started.promise));
    auto& files = f.bucket.files;
    if (rival == LATER_TERM) {
      files.emplace(releaseKey, encodeEnd({shard, 1, self, EndMark::CONTINUED}, FORMAT));
      files.emplace(key(TermKey{shard, successor().number, TermKey::TERM}), encodeTerm(successor(), FORMAT));
    } else if (rival == LOST) {
      files.emplace(retirementKey, encodeRetirement({self.nodeId, "operator", "operator", 1}, FORMAT));
    } else if (rival == REPLACED) {
      ++f.directory.newestRegistration.epoch;
    }
    auto known = [&](TermRecord term) {
      auto before = f.bucket.requests;
      bool result = io.undisputed(std::move(term)).wait(f.io.waitScope);
      KJ_REQUIRE(f.bucket.requests == before, "asked the store for an upload that confirms nothing");
      return result;
    };
    KJ_REQUIRE(known(open), unsigned(rival));
    auto foreign = open;
    foreign.owner.nodeEpoch = 1;
    KJ_REQUIRE(!known(foreign), "went by another registration's term");
    f.informed = false;
    KJ_REQUIRE(!known(open), "went by old rounds");
    f.informed = true;
    auto result = kj::runCatchingExceptions([&] { f.wait(io.authorizePublication(open)); });
    KJ_REQUIRE((result == kj::none) == (rival == NOBODY), "a write could be confirmed under a later term", unsigned(rival));
    // A term that was taken meanwhile gets a second pass.
    f.publicationGate = kj::READY_NOW;
    publish.fulfiller->fulfill();
    (void)kj::runCatchingExceptions([&] { f.wait(kj::mv(pending)); });
  }
  // A departure for good keeps asking.
  Fixture f;
  f.informed = true;
  auto publish = kj::newPromiseAndFulfiller<void>(), started = kj::newPromiseAndFulfiller<void>();
  f.publicationGate = kj::mv(publish.promise);
  f.entered = kj::mv(started.fulfiller);
  auto disk = f.scratch.load();
  VoluntaryDepartureController local(self.nodeId, *disk);
  f.wait(local.recover());
  DepartureSession io(local, *f.retirement);
  auto pending = io.run(plan(), f.authority, f.work()).eagerlyEvaluate(nullptr);
  f.wait(kj::mv(started.promise));
  KJ_REQUIRE(!io.undisputed(open).wait(f.io.waitScope));
  publish.fulfiller->fulfill();
  f.wait(kj::mv(pending));
}

// The node took each shard alone once and has gone on with it under a later
// term. The receipt of the first one is void by that, and nobody is asked.
// Without a later term the receipt still has to be resolved in the bucket.
void voidReceipts() {
  Fixture f;
  f.informed = true;
  auto disk = f.scratch.load();
  VoluntaryDepartureController local(self.nodeId, *disk);
  f.wait(local.recover());
  constexpr uint32_t count = 40;
  std::vector<TermRecord> held;
  for (uint32_t n = 1; n <= count; ++n) {
    auto term = open;
    term.shard.number = n;
    term.number = 3;
    f.bucket.files[key(TermKey{term.shard, term.number, TermKey::TERM})] = encodeTerm(term, FORMAT);
    held.push_back(std::move(term));
  }
  auto work = f.work(false);
  work.stopConfirming = [&](const TermRecord&) { KJ_REQUIRE(f.ownersStopped); };
  work.settleAndFreeze = [&]() -> kj::Promise<DepartureInventory> {
    DepartureInventory inventory;
    for (auto& term: held) {
      inventory.owned.push_back(term);
      inventory.settled.insert({term.shard, term.number});
      auto earlier = term;
      earlier.number = 1;
      inventory.rosters.push_back({earlier, true});
    }
    inventory.rosters.push_back({open, true});
    f.bucket.requests = 0;
    co_return inventory;
  };
  work.handover = [](TermRecord term) -> kj::Promise<Handover> {
    KJ_REQUIRE(term == open, "a void receipt became an obligation");
    return Handover{1, [](TermRecord, size_t) -> kj::Promise<std::optional<Handover::Page>> {
      return std::optional{Handover::Page{0, {}}};
    }, {}, {}};
  };
  work.hints = {};
  work.publish = [](TermRecord, const Handover&, const OwnerInventory&, DepartureWork::Send) {
    return kj::Promise<void>(kj::READY_NOW);
  };
  unsigned beforeMarks = 0;
  work.released = [&](const TermRecord& term) { if (term != open && !beforeMarks) beforeMarks = f.bucket.requests; };
  DepartureSession session(local, *f.retirement);
  f.wait(session.run({self, StopReason::MAINTENANCE, {}, {}}, f.authority, std::move(work)));
  for (auto& term: held) KJ_REQUIRE(f.bucket.files.contains(key(TermKey{term.shard, 3, TermKey::END})));
  KJ_REQUIRE(f.bucket.files.contains(releaseKey), "left an unresolved receipt behind");
  KJ_REQUIRE(beforeMarks < count, "asked about void receipts before the first mark", beforeMarks);
}

// Remove the heartbeat after LIST, before its GET. A second complete
// observation must pick up a replacement epoch and its drain marker.
void memberExit() {
  enum Scenario { RETURN, REPEATED, DISPATCH, STORE_ERROR };
  for (auto scenario: {RETURN, REPEATED, DISPATCH, STORE_ERROR}) {
    Fixture f;
    auto heartbeat = [&](Member member) {
      f.bucket.files[memberHeartbeatKey(member.nodeId, member.nodeEpoch)] = memberRecordJson({
        member.nodeId, "127.0.0.1:1234", "active", "current", member.nodeEpoch, 1, 1, 1, 0,
        INTER_NODE_GENERATION});
    };
    heartbeat(self);
    heartbeat({"peer", 1});
    unsigned lists = 0;
    BucketMembers members(f.objects, FORMAT, self, 60, 1000, [] { return BucketMembers::Recovery{}; },
        [&](const ObjectListing&) -> kj::Promise<void> {
      ++lists;
      if (scenario == STORE_ERROR) {
        f.bucket.unavailable = memberHeartbeatKey("peer", 1);
      } else if (lists == 1) {
        f.bucket.files.erase(memberHeartbeatKey("peer", 1));
        heartbeat({"peer", 2});
        f.bucket.files[memberDrainKey("peer", 2)] = "";
      } else if (scenario == REPEATED) {
        f.bucket.files.erase(memberHeartbeatKey("peer", 2));
      }
      co_return;
    });
    if (scenario == STORE_ERROR) {
      f.rejection(members.routingView(shard).ignoreResult(), "heartbeat HTTP 503");
      KJ_REQUIRE(lists == 1, "relisted after a store error");
      continue;
    }
    if (scenario == DISPATCH) {
      // The check before a dispatch gets a complete new observation as well, never a part of the first.
      auto found = members.read(shard).wait(f.io.waitScope);
      KJ_REQUIRE(found.size() == 2 && includesOwner(found, {"peer", 2}) && lists == 2, "used an incomplete membership");
      continue;
    }
    if (scenario == REPEATED) {
      f.rejection(members.routingView(shard).ignoreResult(), "heartbeat HTTP 404");
    } else {
      auto view = members.routingView(shard).wait(f.io.waitScope);
      KJ_REQUIRE(view.present.size() == 2 && includesOwner(view.present, {"peer", 2}) &&
          view.able == std::vector<Member>{self} && includesOwner(view.draining, {"peer", 2}),
          "used an incomplete or stale membership");
    }
    KJ_REQUIRE(lists == 2, "expected one complete reread");
  }
}

// The failed shard sorts before the healthy one. An incomplete drain
// must still report failure, even after the second end has landed.
void independentRelease() {
  enum Failure { DAMAGED, PUBLICATION, RESEND, TAKEN };
  for (auto failure: {DAMAGED, PUBLICATION, RESEND, TAKEN}) {
    Fixture f;
    auto good = open;
    good.shard.number = 1;
    auto name = key(TermKey{good.shard, good.number, TermKey::TERM});
    auto end = key(TermKey{good.shard, good.number, TermKey::END});
    f.bucket.files[name] = encodeTerm(good, FORMAT);
    if (failure == DAMAGED) f.bucket.files[key(TermKey{shard, 2, TermKey::TERM})] = "gap";
    auto pending = open;
    if (failure == RESEND || failure == TAKEN) {
      pending.partners = {"peer"};
      pending.confirmations = 1;
      if (failure == RESEND) {
        f.bucket.files.erase(termKey);
        f.dispatched = pending;
        f.bucket.conflict = termKey;
      } else {
        pending.owner.nodeEpoch = 1;
        f.bucket.files[termKey] = encodeTerm(pending, FORMAT);
        f.bucket.conflict = releaseKey;
      }
    }
    auto disk = f.scratch.load();
    VoluntaryDepartureController local(self.nodeId, *disk);
    f.wait(local.recover());
    auto work = f.work(false);
    work.settleAndFreeze = [&]() -> kj::Promise<DepartureInventory> {
      DepartureInventory inventory;
      if (failure == RESEND || failure == TAKEN) inventory.partnered.push_back(pending);
      else inventory.owned.push_back(open);
      inventory.owned.push_back(good);
      co_return inventory;
    };
    work.stopConfirming = [](const TermRecord&) {};
    work.handover = [](TermRecord term) -> kj::Promise<Handover> {
      KJ_REQUIRE(term != open, "publication failed");
      return Handover{1, [](TermRecord, size_t) -> kj::Promise<std::optional<Handover::Page>> {
        return std::optional{Handover::Page{0, {}}};
      }, {}, {}};
    };
    work.hints = {};
    work.publish = [](TermRecord, const Handover&, const OwnerInventory&, DepartureWork::Send) {
      return kj::Promise<void>(kj::READY_NOW);
    };
    NodeDeparture io(local, *f.retirement, f.authority, std::move(work));
    f.rejection(io.run({self, StopReason::MAINTENANCE, {}, {}}),
        failure == DAMAGED ? "damaged shard history" : failure == PUBLICATION ? "publication failed" :
        failure == RESEND ? "unresolved term dispatch" : "unresolved end dispatch");
    KJ_REQUIRE(!f.bucket.files.contains(releaseKey) && f.bucket.files.contains(end) &&
        f.bucket.files.at(end) == encodeEnd({good.shard, good.number, self, EndMark::RELEASED}, FORMAT),
        "a failed shard blocked its healthy neighbor");
  }
}

void maintenance() {
  Fixture f;
  auto disk = f.scratch.load();
  VoluntaryDepartureController local(self.nodeId, *disk);
  f.wait(local.recover());
  DepartureSession session(local, *f.retirement);
  f.writerGrant = [&](TermRecord term) { return session.authorizePublication(std::move(term)); };
  auto work = f.work(false);
  bool released = false;
  work.released = [&](const TermRecord& term) {
    KJ_REQUIRE(term == open && f.bucket.files.contains(logKey) && f.bucket.files.contains(releaseKey));
    released = true;
  };
  f.wait(session.run({self, StopReason::MAINTENANCE, {}, {}}, f.authority, std::move(work)));
  KJ_REQUIRE(released && local.mayOpenOrOwnShard() && local.mayAcceptPartnerAppend() &&
      !f.bucket.files.contains(retirementKey), "ordinary drain retired the member");
}

// One read of the journals has shown that the open term owes nothing.
void settledTerm() {
  enum Case { KNOWN, UNKNOWN, DOUBT, MARKED, FOR_GOOD, NO_NOTICE };
  for (auto test: {KNOWN, UNKNOWN, DOUBT, MARKED, FOR_GOOD, NO_NOTICE}) {
    Fixture f(test == NO_NOTICE);
    f.informed = test != UNKNOWN && test != NO_NOTICE;
    auto disk = f.scratch.load();
    VoluntaryDepartureController local(self.nodeId, *disk);
    f.wait(local.recover());
    if (test != UNKNOWN) f.bucket.files.emplace(logKey, "log");
    if (test == MARKED) f.bucket.files.emplace(releaseKey, encodeEnd({shard, open.number, self, EndMark::RELEASED}, FORMAT));
    auto work = f.work(test == FOR_GOOD);
    unsigned proofs = 0, checks = 0, released = 0;
    auto freeze = work.settleAndFreeze;
    work.settleAndFreeze = [&]() -> kj::Promise<DepartureInventory> {
      auto inventory = co_await freeze();
      inventory.settled.insert({shard, open.number});
      f.bucket.requests = 0;
      co_return inventory;
    };
    auto handover = work.handover;
    work.handover = [&](TermRecord term) {
      ++proofs;
      return handover(std::move(term));
    };
    // The lease or the rounds fall into doubt right before the mark.
    work.active = [&](std::string) -> kj::Promise<bool> {
      if (++checks == 1 && test == DOUBT) f.informed = false;
      co_return true;
    };
    work.released = [&](const TermRecord& term) {
      KJ_REQUIRE(term == open && f.confirmedStopped);
      ++released;
    };
    NodeDeparture io(local, *f.retirement, f.authority, std::move(work));
    f.wait(io.run({self, test == FOR_GOOD ? StopReason::PERMANENT : StopReason::MAINTENANCE, {}, {}}));
    KJ_REQUIRE(released == (test == MARKED ? 0 : 1) && f.bucket.files.at(releaseKey) ==
        encodeEnd({shard, open.number, self, EndMark::RELEASED}, FORMAT) && f.bucket.files.contains(logKey), int(test));
    const auto requests = f.bucket.requests;
    if (test == KNOWN || test == NO_NOTICE) {
      KJ_REQUIRE(requests == 1 && !proofs, "more than its mark", requests, proofs);
    } else if (test == FOR_GOOD) {
      KJ_REQUIRE(!proofs && f.bucket.files.contains(retirementKey), "a departure for good read the journals again", proofs);
    } else {
      // A mark that is there already needs no proof, only a look at the terms.
      KJ_REQUIRE(requests > 1 && proofs == (test == MARKED ? 0 : 1), "released without the usual proof",
          int(test), requests, proofs);
    }
    KJ_REQUIRE(f.publicationStarted == (test == UNKNOWN || test == DOUBT), int(test));
  }
}

// Marks that do not depend on each other go side by side, the shards used
// last in front. One that fails is that shard's own trouble.
// `taken`: another node opened the next term of one of them in between, so
// the pass is repeated. The others are not touched again.
void settledTerms(bool taken) {
  Fixture f;
  f.informed = true;
  auto disk = f.scratch.load();
  VoluntaryDepartureController local(self.nodeId, *disk);
  f.wait(local.recover());
  std::vector<TermRecord> terms;
  for (uint32_t n = 0; n < 40; ++n) {
    auto term = open;
    term.shard.number = n;
    term.number = 2;
    f.bucket.files[key(TermKey{term.shard, term.number, TermKey::TERM})] = encodeTerm(term, FORMAT);
    terms.push_back(std::move(term));
  }
  auto mark = [&](uint32_t n) { return key(TermKey{terms[n].shard, terms[n].number, TermKey::END}); };
  auto work = f.work(false);
  unsigned released = 0, waiting = 0, passes = 0;
  if (taken) {
    auto next = terms[5];
    ++next.number;
    next.owner = {"successor", 1};
    next.instance = "successor";
    next.nonce = std::string(32, 'b');
    for (auto first: terms) {
      first.number = 1;
      f.bucket.files[key(TermKey{first.shard, 1, TermKey::TERM})] = encodeTerm(first, FORMAT);
      f.bucket.files[key(TermKey{first.shard, 1, TermKey::END})] =
          encodeEnd({first.shard, 1, self, EndMark::CONTINUED}, FORMAT);
    }
    f.bucket.files[mark(5)] = encodeEnd({terms[5].shard, 2, self, EndMark::CONTINUED}, FORMAT);
    f.bucket.files[key(TermKey{next.shard, next.number, TermKey::TERM})] = encodeTerm(next, FORMAT);
  }
  auto all = kj::newPromiseAndFulfiller<void>();
  auto together = all.promise.fork();
  work.settleAndFreeze = [&]() -> kj::Promise<DepartureInventory> {
    DepartureInventory inventory;
    for (auto& term: terms) {
      inventory.owned.push_back(term);
      inventory.settled.insert({term.shard, term.number});
      // Receipts of terms without partners stay behind, of shards held now and of others.
      for (uint32_t shard: {term.shard.number, term.shard.number + 100}) {
        auto earlier = term;
        earlier.shard.number = shard;
        earlier.number = 1;
        inventory.rosters.push_back({earlier, false});
      }
    }
    if (!passes++) f.bucket.requests = 0;
    co_return inventory;
  };
  work.stopConfirming = [&](const TermRecord&) { KJ_REQUIRE(f.ownersStopped); };
  work.active = [&](std::string) -> kj::Promise<bool> {
    // Nobody goes on before several are under way.
    if (++waiting == 16) all.fulfiller->fulfill();
    co_await together.addBranch();
    co_return true;
  };
  work.handover = [&](TermRecord term) -> kj::Promise<Handover> {
    KJ_REQUIRE(taken && passes == 2 && term == terms[5], "read the journals again");
    return Handover{1, [](TermRecord, size_t) -> kj::Promise<std::optional<Handover::Page>> {
      return std::optional{Handover::Page{0, {}}};
    }, {}, {}};
  };
  work.hints = {};
  work.publish = [](TermRecord, const Handover&, const OwnerInventory&, DepartureWork::Send) {
    return kj::Promise<void>(kj::READY_NOW);
  };
  work.lastUsed = [](const Shard& shard) -> uint64_t { return shard.number == 7 ? 100 : shard.number == 3 ? 90 : 1; };
  work.released = [&](const TermRecord&) { ++released; };
  DepartureSession session(local, *f.retirement);
  f.wait(session.run({self, StopReason::MAINTENANCE, {}, {}}, f.authority, std::move(work)));
  const auto requests = f.bucket.requests;
  for (uint32_t n = 0; n < 40; ++n) KJ_REQUIRE(std::ranges::count(f.bucket.puts, mark(n)) == 1, "wrote a mark again", n);
  if (taken) {
    KJ_REQUIRE(released == 39 && passes == 2 && requests < 39 + 40, released, passes, requests);
    return;
  }
  KJ_REQUIRE(released == 40 && passes == 1 && requests == 40, "more than one request a shard", released, requests);
  // Of the first group, in whatever order the store saw it.
  for (uint32_t n: {7, 3}) {
    auto at = std::ranges::find(f.bucket.puts, mark(n)) - f.bucket.puts.begin();
    KJ_REQUIRE(at < 16, "a shard used last was not in front", n, at);
  }
  for (uint32_t n = 0; n < 40; ++n) KJ_REQUIRE(f.bucket.files.contains(mark(n)), n);
}

void maintenanceReplacement() {
  Fixture f;
  auto disk = f.scratch.load();
  VoluntaryDepartureController local(self.nodeId, *disk);
  f.wait(local.recover());
  DepartureSession session(local, *f.retirement);
  auto work = f.work(false);
  auto next = successor();
  unsigned scans = 0;
  f.includeRetained = true;
  auto inventory = work.settleAndFreeze;
  work.settleAndFreeze = [&]() -> kj::Promise<DepartureInventory> {
    KJ_REQUIRE(f.ownersStopped);
    if (++scans == 1) {
      KJ_REQUIRE(!session.superseded(open));
      f.bucket.files.emplace(releaseKey, encodeEnd({shard, 1, self, EndMark::CONTINUED}, FORMAT));
      f.bucket.files.emplace(key(TermKey{shard, next.number, TermKey::TERM}), encodeTerm(next, FORMAT));
      co_await session.authorizePublication(open);
      KJ_FAIL_REQUIRE("displaced live writer authorized");
    }
    KJ_REQUIRE(scans == 2 && session.superseded(open) && !f.bucket.files.contains(logKey) &&
        std::ranges::count(f.bucket.puts, releaseKey) == 0, "maintenance reused stale writer or inventory");
    co_return co_await inventory();
  };
  f.wait(session.run({self, StopReason::MAINTENANCE, {}, {}}, f.authority, std::move(work)));
  KJ_REQUIRE(scans == 2 && f.bucket.files.contains(logKey) && f.bucket.files.contains(releaseKey) &&
      !f.bucket.files.contains(key(TermKey{shard, next.number, TermKey::END})) &&
      !f.bucket.files.contains(retirementKey), "maintenance lost the old sole holder");
}

void changePlan() {
  Fixture f;
  auto disk = f.scratch.load();
  VoluntaryDepartureController local(self.nodeId, *disk);
  f.wait(local.recover());
  DepartureSession session(local, *f.retirement);
  f.writerGrant = [&](TermRecord term) { return session.authorizePublication(std::move(term)); };
  f.wait(session.run({self, StopReason::MAINTENANCE, {}}, f.authority, f.work(false)));
  auto result = kj::runCatchingExceptions([&] { f.wait(session.run(plan(), f.authority, f.work())); });
  KJ_IF_SOME(error, result) {
    KJ_REQUIRE(std::string_view(error.getDescription().cStr()).contains("cannot change a departure"), error);
  } else {
    KJ_FAIL_REQUIRE("maintenance session accepted a different stop plan");
  }
  KJ_REQUIRE(!local.state().retirementDispatched && !f.bucket.files.contains(retirementKey));
}

void selfRetirement() {
  Fixture f;
  auto promise = kj::newPromiseAndFulfiller<void>();
  f.publicationGate = kj::mv(promise.promise);
  auto started = kj::newPromiseAndFulfiller<void>();
  f.entered = kj::mv(started.fulfiller);
  auto disk = f.scratch.load();
  VoluntaryDepartureController local(self.nodeId, *disk);
  f.wait(local.recover());
  NodeDeparture io(local, *f.retirement, f.authority, f.work());
  auto work = io.run(plan()).eagerlyEvaluate(nullptr);
  f.wait(kj::mv(started.promise));
  f.bucket.files.emplace(retirementKey, encodeRetirement({self.nodeId, "operator", "operator", 1}, FORMAT));
  // A normal membership observation shares the sticky retirement view.
  KJ_REQUIRE(f.view.observe(self.nodeId, true), "retirement not installed");
  promise.fulfiller->fulfill();
  f.rejection(kj::mv(work), "departure lease lost");
  f.bucket.files.erase(retirementKey);  // a later stale absence cannot reopen this process
  KJ_REQUIRE(!f.authority.live() && f.authority.observe(false) && f.stops == 1 &&
      !f.bucket.files.contains(logKey) && !f.bucket.files.contains(releaseKey), "self-retirement did not stop node");
  auto writes = f.bucket.puts.size();
  f.wait(io.run(plan()));
  KJ_REQUIRE(f.bucket.puts.size() == writes && f.stops == 1, "retired node wrote again");
}

void inventory() {
  DepartureTerms::Index index;
  for (uint64_t i = 1; i <= 2 * OWNED_DRAIN_BATCH_SIZE + 1; ++i) {
    auto term = open;
    term.number = i;
    index.emplace(OwnedPosition{term.shard, i}, term);
  }
  uint64_t expected = 1;
  std::optional<OwnedPosition> after;
  unsigned pages = 0;
  for (;;) {
    auto batch = DepartureTerms::read(index, after, OWNED_DRAIN_BATCH_SIZE);
    ++pages;
    KJ_REQUIRE(batch.terms.size() == (batch.more ? OWNED_DRAIN_BATCH_SIZE : 1u));
    for (const auto& term: batch.terms) KJ_REQUIRE(term.shard == shard && term.number == expected++);
    if (!batch.more) break;
    after = OwnedPosition{batch.terms.back().shard, batch.terms.back().number};
  }
  KJ_REQUIRE(pages == 3 && expected == index.size() + 1, "departure pages lost an entry");
}

void roster() {
  Scratch scratch;
  auto directory = kj::newDiskDirectory(scratch.duplicate());
  auto name = receiptName(open.shard, open.number);
  auto bytes = "0" + encodeTerm(open, FORMAT);
  directory->openFile(kj::Path({name.c_str()}), kj::WriteMode::CREATE)->writeAll(kj::str(bytes.c_str()));
  KJ_REQUIRE(readDepartureRosters(*directory, FORMAT) == (std::vector<OwnerReceipt>{{open, true}}));
  directory->remove(kj::Path({name.c_str()}));
  directory->openFile(kj::Path({"unrelated.holder"}), kj::WriteMode::CREATE)->writeAll(kj::str(bytes.c_str()));
  auto result = kj::runCatchingExceptions([&] { (void)readDepartureRosters(*directory, FORMAT); });
  KJ_REQUIRE(result != kj::none, "accepted roster at a different term path");
}

}  // namespace

int main(int argc, char** argv) try {
  KJ_REQUIRE(argc == 2);
  std::string_view selected = argv[1];
  if (selected == "publication") publication();
  else if (selected == "dispatched") dispatchedDeparture();
  else if (selected == "proposed") proposedDeparture();
  else if (selected == "member-exit") memberExit();
  else if (selected == "independent") independentRelease();
  else if (selected == "maintenance") maintenance();
  else if (selected == "settled") settledTerm();
  else if (selected == "side-by-side") settledTerms(false);
  else if (selected == "taken-meanwhile") settledTerms(true);
  else if (selected == "maintenance-replacement") maintenanceReplacement();
  else if (selected == "change-plan") changePlan();
  else if (selected == "selected-suffix") selectedDeparture();
  else if (selected == "retained-inventory") retainedInventory();
  else if (selected == "self-retirement") selfRetirement();
  else if (selected == "writer-replaced") writerFence(Fence::TERM);
  else if (selected == "writer-epoch") writerFence(Fence::EPOCH);
  else if (selected == "writer-released") writerFence(Fence::RELEASE);
  else if (selected == "confirming-upload") confirmingUpload();
  else if (selected == "void-receipts") voidReceipts();
  else if (selected == "inventory") inventory();
  else if (selected == "roster") roster();
  else KJ_FAIL_REQUIRE("unknown departure test");
  return 0;
} catch (const kj::Exception& error) {
  KJ_LOG(ERROR, error);
  return 1;
} catch (const std::exception& error) {
  KJ_LOG(ERROR, error.what());
  return 1;
}
