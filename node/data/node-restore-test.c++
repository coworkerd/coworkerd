#include "node-restore.h"
#include "../../apiserver/state/restore-reservation.h"

#include <map>
#include <type_traits>

#include <kj/debug.h>

namespace {
using namespace coworkerd;
using namespace coworkerd::data;

static_assert(std::is_same_v<control::SelectRestore, NodeRestoreSelector>);

Database root(char c) {
  std::string id(64, c);
  return {{id, state::databaseRootId(id)}, 0};
}

struct Request {
  RestoreCall call;
  RestoreIO::Reservation reservation;
  RestoreImage image;
  std::string bytes;
  state::RestoreIntent intent;
  int64_t written = 0;
  size_t opened = 0, closed = 0, grants = 0, progress = 0, reads = 0, stages = 0, verified = 0;

  Request(char id, uint64_t through, bool byTime): bytes(512, id) {
    auto source = root('a');
    auto checksum = (uint64_t{1} << 63) | through;
    RestoreImageDigest digest;
    digest.begin(512, 1);
    digest.page(1, bytes);
    Bookmark point{source, through, checksum, digest.finish()};
    call = {"tenant", std::string(1, id), std::string(16, id), source, point};
    reservation = {root(id), point};
    image = {512, 1, through, checksum};
    intent = {call.operationId, source.object.namespaceId, {},
        {source.object.objectId, 0, through, checksum, point.imageSha256}};
    intent.requested = intent.resolved;
    if (byTime) {
      call.requested = int64_t{80};
      intent.requested = int64_t{80};
    }
  }
};

struct History final: RestoreSource {
  Request& r;
  File file;
  unsigned scans = 0;

  explicit History(Request& r): r(r), file{File::SMALL_LOG, 1, r.image.through, {1, 1}} {}
  struct Buffer final: Scratch {
    std::vector<Page> pages;
    kj::Promise<void> append(Page p) override {
      pages.push_back(std::move(p));
      return kj::READY_NOW;
    }
    kj::Promise<Page> read(size_t i) override { return pages.at(i); }
  };
  std::unique_ptr<Scratch> newScratch() override { return std::make_unique<Buffer>(); }
  kj::Promise<ObjectListingPage> list(std::string prefix, std::string token) override {
    KJ_REQUIRE(prefix == databasePrefix(r.call.source) && token.empty() && ++scans <= 2);
    co_await kj::evalLater([] {});
    ObjectListingPage page;
    page.dateUnixMs = 100;
    page.objects.push_back({key(FileKey{r.call.source, file}), 80, "etag", 640});
    co_return page;
  }
  kj::Promise<End> inspect(FileKey k, std::string etag, uint64_t listedBytes) override {
    KJ_REQUIRE(listedBytes == 640 && scans == 2 && k.database == r.call.source && k.file == file && etag == "\"etag\"");
    return End{80, 0, r.image.checksum};
  }
  kj::Promise<void> streamImage(const Database& db, std::span<const Part> parts,
      RestoreImageDigest& digest) override {
    KJ_REQUIRE(db == r.call.source && parts.size() == 1 && parts[0].file == file);
    digest.begin(512, 1);
    digest.page(1, r.bytes);
    return kj::READY_NOW;
  }
};

struct Copy final: RestoreCopy {
  Request& r;
  std::function<kj::Promise<void>()> pause;
  Grant issued = 0;
  explicit Copy(Request& r, std::function<kj::Promise<void>()> pause): r(r), pause(std::move(pause)) {
    ++r.opened;
  }
  ~Copy() override { ++r.closed; }
  kj::Promise<Grant> fence(const Database& target) override {
    KJ_REQUIRE(target == r.reservation.target);
    issued = 100 * r.image.through + ++r.grants;
    return issued;
  }
  kj::Promise<Progress> progress(const Database& target) override {
    KJ_REQUIRE(target == r.reservation.target && issued);
    ++r.progress;
    if (r.written) return Progress{r.image, 2, true, r.written};
    return Progress{};
  }
  kj::Promise<bool> readSource(const Bookmark& b, RestorePages& sink) override {
    ++r.reads;
    co_await sink.begin(r.image);
    co_await pause();
    KJ_REQUIRE(b == r.reservation.resolved && !r.written);
    co_await sink.page(1, r.bytes);
    co_return true;
  }
  kj::Promise<bool> stage(const Database& target, Grant g, const RestoreImage& img, uint32_t number,
      std::string_view bytes) override {
    KJ_REQUIRE(target == r.reservation.target && issued == g && img == r.image && number == 1 &&
        bytes == r.bytes && !r.written);
    ++r.stages;
    return true;
  }
  kj::Promise<bool> finish(const Database& target, Grant g, const RestoreImage& img,
      std::function<int64_t()> wallClockMs) override {
    auto ms = wallClockMs();
    KJ_REQUIRE(target == r.reservation.target && issued == g && r.stages == 1 && img == r.image &&
        !r.written && ms > 80);
    r.written = ms;
    return true;
  }
  kj::Promise<void> readTarget(const Database& target, uint32_t past, RestorePages& sink) override {
    KJ_REQUIRE(target == r.reservation.target && past == UINT32_MAX && r.written && r.grants >= 2);
    co_await sink.begin(r.image);
    co_await sink.page(1, r.bytes);
    ++r.verified;
  }
};

struct Tenant final: RestoreIO, RestoreActivation, state::NamespaceReader {
  Request a{'b', 3, true}, b{'c', 6, false};
  state::Manifest m{};
  bool wrong = false;
  int64_t clock = 200;
  Tenant() {
    m.tenantId = "tenant";
    m.status = "active";
    m.revision = 1;
    m.writer = std::string(16, 'a');
    m.deletion = "null";
    m.databases["original"] = {{a.call.source.object.namespaceId, 1, "active", 1024}, {}, {}, {}};
    for (auto r : {&a, &b}) {
      m.databases[r->call.name] = {{r->reservation.target.object.namespaceId, 1, "restoring", 1024},
          r->intent, {}, {}};
    }
  }
  Request& request(std::string_view name) {
    KJ_REQUIRE(name == a.call.name || name == b.call.name);
    return name == a.call.name ? a : b;
  }
  kj::Promise<Reservation> reserve(RestoreCall call) override {
    auto& r = request(call.name);
    KJ_REQUIRE(call == r.call);
    if (wrong) return b.reservation;
    return r.reservation;
  }
  kj::Promise<state::Manifest> live(std::string tenantId) override {
    KJ_REQUIRE(tenantId == m.tenantId);
    return state::decodeManifest(state::encodeManifest(m, {}), m.tenantId, m.revision);
  }
  kj::Promise<void> activate(std::string tenantId, std::string name, std::string id,
      state::RestoreIntent intent, int64_t ms) override {
    auto& r = request(name);
    auto& entry = m.databases.at(name);
    KJ_REQUIRE(tenantId == m.tenantId && id == entry.id && intent == r.intent && r.verified == 1);
    if (entry.status == "active") {
      KJ_REQUIRE(ms == 0 && entry.restoreReceipt == r.intent && entry.restoredAtUnixMs == uint64_t(r.written));
    } else {
      KJ_REQUIRE(entry.restore == intent && ms == r.written && ms > 0);
      entry.status = "active";
      entry.restore.reset();
      entry.restoreReceipt = intent;
      entry.restoredAtUnixMs = ms;
      ++m.revision;
    }
    return kj::READY_NOW;
  }
  kj::Promise<std::optional<state::NamespaceRegistration>> registration(std::string id) override {
    return std::optional<state::NamespaceRegistration>{{id, m.tenantId,
        state::NamespaceRegistration::DATABASE, 1024, 1}};
  }
  kj::Promise<bool> deleted(std::string) override { return false; }

  kj::Promise<Database> start(Request& r, std::function<kj::Promise<void>()> pause =
      []() -> kj::Promise<void> { return kj::READY_NOW; }) {
    return restoreDatabase(*this, *this, *this, r.call,
        [&r, pause = std::move(pause)](RestoreCall call, Reservation held) {
      KJ_REQUIRE(call == r.call && held == r.reservation);
      return std::make_unique<Copy>(r, pause);
    }, [this] { return ++clock; });
  }
};

// Keep accepted requests independently of the initiating port. A pending
// page or finish can still reach the owner after that port is destroyed.
struct Destination {
  using Head = RestoreTarget::Head;
  struct Update {
    Head expected, next;
    std::string bytes;
  };
  enum Step { GRANT, PAGE, FINISH };
  Tenant& tenant;
  Request& r;
  Head head;
  std::map<uint32_t, std::string> data;
  std::optional<Step> hold, lose, mismatch;
  std::optional<Update> queued;
  unsigned refused = 0, commits = 0, acquisitions = 0, releases = 0, uploads = 0;
  unsigned requests = 0, offers = 0;
  uint64_t ownerEpoch = 47;
  Term current{};
  std::optional<FileKey> file;
  std::optional<Head> unresolved;
  std::function<kj::Promise<void>()> acquired;
  std::function<void()> beforePublish;
  std::function<kj::Promise<void>()> beforeRelease;
  std::function<void(Head&, Term&)> corrupt;

  bool registered = true;
  std::function<void()> onRead;

  Destination(Tenant& t, Request& r): tenant(t), r(r) {}

  bool reserved() const {
    auto& entry = tenant.m.databases.at(r.call.name);
    return registered && tenant.m.status == "active" && entry.status == "restoring" &&
        entry.id == r.reservation.target.object.namespaceId &&
        entry.restore == r.intent;
  }

  // An update may already have read the acquired prefix before the
  // publication reply was lost. Resolve that upload before its comparison.
  void settle() {
    if (!unresolved) return;
    KJ_REQUIRE(file.has_value() && file->file.term == unresolved->firstTerm &&
        unresolved->firstFileMs == r.written && head.grant == unresolved->grant,
        "unresolved restore file");
    head = *unresolved;
    unresolved.reset();
  }

  bool apply(Update u) {
    settle();
    if (head != u.expected) {
      ++refused;
      return false;
    }
    if (!reserved()) return false;
    if (!u.bytes.empty()) {
      data[head.next] = std::move(u.bytes);
      ++r.stages;
    }
    if (!head.firstFileMs && u.next.firstFileMs) {
      if (head.ownerEpoch != ownerEpoch || u.next.firstTerm != current) return false;
      KJ_REQUIRE(!file && current.number);
      file = FileKey{r.reservation.target, {File::SNAPSHOT, 1, u.next.image->through, current}};
      r.written = u.next.firstFileMs;
      ++uploads;
    }
    head = u.next;
    ++commits;
    return true;
  }

  kj::Promise<std::optional<Head>> update(Head before, Head after, std::string page) {
    auto step = !page.empty() ? PAGE : after.grant != before.grant ? GRANT : FINISH;
    Update u{before, after, std::move(page)};
    if (hold == step) {
      hold.reset();
      queued = std::move(u);
      return kj::NEVER_DONE;
    }
    auto ok = apply(std::move(u));
    if (ok && lose == step) {
      if (step == FINISH) {
        // The upload and its header survived. The saved copy prefix
        // still predates the unknown publication until settlement.
        unresolved = head;
        head = before;
      }
      lose.reset();
      return KJ_EXCEPTION(DISCONNECTED, "lost destination reply");
    }
    if (!ok) return std::optional<Head>{};
    auto settled = head;
    if (mismatch == step) ++settled.next;
    return std::optional<Head>(settled);
  }

  struct Owner final: RestoreTarget::Attempt {
    Destination& d;
    const Term token;
    Owner(Destination& d, Head head, Term term): Attempt(head, term), d(d), token(d.current) {}
    kj::Promise<std::optional<Head>> publish(Head before, Head after, FileKey first) override {
      ++d.offers;
      auto expected = FileKey{d.r.reservation.target, {File::SNAPSHOT, 1, d.r.image.through, term}};
      KJ_REQUIRE(before == acquired && first == expected && after.firstTerm == term &&
          after.ownerEpoch == before.ownerEpoch, "wrong restore publication");
      if (d.beforePublish) d.beforePublish();
      if (d.current != term) return std::optional<Head>{};
      return d.update(before, after, {});
    }
    kj::Promise<void> release() override {
      if (d.beforeRelease) co_await d.beforeRelease();
      ++d.releases;
      if (d.current == token && (!d.file || d.file->file.term != token)) d.current = {};
    }
  };

  struct Port final: RestoreTarget {
    Destination& d;
    explicit Port(Destination& d): d(d) {}
    kj::Promise<Head> load() override {
      d.settle();
      return d.head;
    }
    kj::Promise<std::optional<Head>> replace(Head before, Head after, std::string page) override {
      KJ_REQUIRE(after.firstFileMs == before.firstFileMs && after.firstTerm == before.firstTerm &&
          after.ownerEpoch == before.ownerEpoch, "published outside the owner");
      return d.update(before, after, std::move(page));
    }
    kj::Promise<std::unique_ptr<Attempt>> acquireForRestore(Head expected) override {
      ++d.requests;
      d.settle();
      if (!d.reserved() || d.head != expected || d.head.firstFileMs) co_return nullptr;
      d.head.ownerEpoch = d.ownerEpoch;
      d.current = {WRITE_GENERATION, 100 + ++d.acquisitions};
      auto head = d.head;
      auto term = d.current;
      if (d.corrupt) d.corrupt(head, term);
      auto owner = std::make_unique<Owner>(d, head, term);
      if (d.acquired) co_await d.acquired();
      co_return std::move(owner);
    }
    kj::Promise<std::string> read(Head snapshot, uint32_t number) override {
      KJ_REQUIRE(d.head == snapshot);
      auto page = d.data.at(number);
      if (snapshot.firstFileMs && number == 1) ++d.r.verified;
      if (d.onRead) d.onRead();
      return page;
    }
  };

  OpenRestoreCopy factory() {
    return nodeRestoreCopy([this](Bookmark point, RestorePages& sink) -> kj::Promise<bool> {
      KJ_REQUIRE(point == r.reservation.resolved);
      ++r.reads;
      co_await sink.begin(r.image);
      co_await sink.page(1, r.bytes);
      co_return true;
    }, [this](RestoreCall call, RestoreIO::Reservation binding) {
      KJ_REQUIRE(call == r.call && binding == r.reservation);
      ++r.opened;
      return std::make_unique<Port>(*this);
    });
  }

  auto restart() {
    return restoreDatabase(tenant, tenant, tenant, r.call, factory(), [&t = tenant] { return ++t.clock; });
  }
};

void stoppedWriter(kj::WaitScope& wait) {
  for (auto step : {Destination::GRANT, Destination::PAGE, Destination::FINISH}) {
    Tenant tenant;
    auto& r = tenant.a;
    Destination d(tenant, r);
    d.hold = step;
    {
      auto stopped = d.restart();
      KJ_REQUIRE(!stopped.poll(wait) && d.queued.has_value());
    }
    KJ_REQUIRE(d.restart().wait(wait) == r.reservation.target);
    auto complete = d.head;
    KJ_REQUIRE(complete.grant == (step == Destination::GRANT ? 2 : 3) &&
        complete.firstFileMs == tenant.clock && r.stages == 1 && r.verified == 1);
    d.data[1] = "subsequent user write";
    KJ_REQUIRE(!d.apply(std::move(*d.queued)) && d.refused == 1, "late update was not fenced");
    auto count = d.commits;
    KJ_REQUIRE(d.restart().wait(wait) == r.reservation.target && d.commits == count &&
        r.opened == 2 && d.head == complete && d.data.at(1) == "subsequent user write",
        "receipt retry changed an active destination");
  }
}

void appliedWithoutReply(kj::WaitScope& wait) {
  for (auto step : {Destination::PAGE, Destination::FINISH}) {
    Tenant tenant;
    auto& r = tenant.a;
    Destination d(tenant, r);
    d.lose = step;
    KJ_REQUIRE(kj::runCatchingExceptions([&] { d.restart().wait(wait); }) != kj::none);
    KJ_REQUIRE(r.stages == 1 && tenant.m.databases.at(r.call.name).status == "restoring");
    auto initialTime = r.written;
    if (step == Destination::FINISH) {
      KJ_REQUIRE(d.unresolved.has_value() && d.file.has_value() && d.releases == 1);
      ++d.ownerEpoch;
    }
    KJ_REQUIRE(d.restart().wait(wait) == r.reservation.target);
    KJ_REQUIRE(d.head.grant == 3, "grant did not advance after a lost reply");
    KJ_REQUIRE(r.reads == 1 && r.stages == 1 && r.written == 201,
        "settled copy was rewritten");
    if (step == Destination::FINISH) {
      KJ_REQUIRE(initialTime == r.written && d.head.firstFileMs == initialTime &&
          d.head.ownerEpoch == 47 && !d.unresolved && d.head.firstTerm == d.file->file.term &&
          d.requests == 1 && d.uploads == 1, "replaced first snapshot on retry");
    }
  }
}

// The first file cannot be dated before ownership. Recovery must reuse
// its actual time even if a new owner would sample a much later clock.
void delayedAcquisition(kj::WaitScope& wait) {
  for (bool staged: {false, true}) {
    Tenant tenant;
    auto& r = tenant.a;
    Destination d(tenant, r);
    if (staged) {
      d.head = {1, r.image, 2, 0};
      d.data[1] = r.bytes;
    }
    auto gate = kj::newPromiseAndFulfiller<void>();
    d.acquired = [&] { return kj::mv(gate.promise); };
    d.lose = Destination::FINISH;
    tenant.clock = 100;
    auto running = d.restart();
    KJ_REQUIRE(!running.poll(wait) && d.acquisitions == 1 && !d.uploads && tenant.clock == 100,
        "sampled before acquisition", staged);
    tenant.clock = 300;
    gate.fulfiller->fulfill();
    auto failure = kj::runCatchingExceptions([&] { running.wait(wait); });
    KJ_REQUIRE(KJ_ASSERT_NONNULL(failure).getDescription().contains("lost destination reply") &&
        r.written == 301 && d.uploads == 1 && r.reads == (staged ? 0 : 1),
        "wrong snapshot time after acquisition", staged);
    d.acquired = {};
    tenant.clock = 500;
    KJ_REQUIRE(d.restart().wait(wait) == r.reservation.target && d.head.firstFileMs == 301 &&
        tenant.m.databases.at(r.call.name).restoredAtUnixMs == 301 && tenant.clock == 500 &&
        d.uploads == 1 && d.acquisitions == 1, "recovery redated a snapshot", staged);
  }
}

void grantAfterLostPublication(kj::WaitScope& wait) {
  Tenant tenant;
  auto& r = tenant.a;
  Destination d(tenant, r);
  auto b = d.factory()(r.call, r.reservation);
  auto gate = kj::newPromiseAndFulfiller<void>();
  d.acquired = [&] { return kj::mv(gate.promise); };
  d.lose = Destination::FINISH;
  auto a = d.restart();
  KJ_REQUIRE(!a.poll(wait) && d.head.grant == 1 && d.head.ownerEpoch == 47);
  d.hold = Destination::GRANT;
  {
    auto pending = b->fence(r.reservation.target);
    KJ_REQUIRE(!pending.poll(wait) && d.queued && d.queued->expected == d.head);
  }
  gate.fulfiller->fulfill();
  KJ_REQUIRE(kj::runCatchingExceptions([&] { a.wait(wait); }) != kj::none && d.unresolved);
  KJ_REQUIRE(!d.apply(std::move(*d.queued)) && !d.unresolved && d.head.firstFileMs == 201,
      "confirmed an advance over an unsettled publication");
  KJ_REQUIRE(b->fence(r.reservation.target).wait(wait) == 2 &&
      b->progress(r.reservation.target).wait(wait).timestampMs == 201 && d.head.grant == 2 &&
      d.uploads == 1, "recovery forgot the new grant");
}

void lateRestoreTerm(kj::WaitScope& wait) {
  for (bool cancel: {false, true}) {
    Tenant tenant;
    auto& r = tenant.a;
    Destination d(tenant, r);
    Destination::Port port(d);
    d.head = {1, r.image, 2, 0};
    d.data[1] = r.bytes;
    auto gate = kj::newPromiseAndFulfiller<void>();
    d.acquired = [&] { return kj::mv(gate.promise); };
    // Retain the server side of the acquisition after the client goes away.
    std::unique_ptr<Destination::Owner> old;
    {
      auto pending = port.acquireForRestore(d.head);
      KJ_REQUIRE(!pending.poll(wait) && d.current.number == 101 && d.head.ownerEpoch == 47);
      old = std::make_unique<Destination::Owner>(d, d.head, d.current);
      if (!cancel) {
        gate.fulfiller->reject(KJ_EXCEPTION(DISCONNECTED, "lost acquisition reply"));
        KJ_REQUIRE(kj::runCatchingExceptions([&] { pending.wait(wait); }) != kj::none);
      }
    }
    d.acquired = {};
    auto completed = old->acquired;
    completed.firstFileMs = 250;
    completed.firstTerm = old->term;
    Destination::Update queued{old->acquired, completed, {}};
    auto next = port.acquireForRestore(old->acquired).wait(wait);
    KJ_REQUIRE(next.get() != nullptr && next->term.number == 102 && next->acquired == old->acquired);
    auto publish = [&](RestoreTarget::Attempt& owner) {
      auto completed = owner.acquired;
      completed.firstFileMs = 300;
      completed.firstTerm = owner.term;
      FileKey key{r.reservation.target, {File::SNAPSHOT, 1, r.image.through, owner.term}};
      return owner.publish(owner.acquired, completed, key).wait(wait);
    };
    KJ_REQUIRE(!d.apply(std::move(queued)) && !d.file, "admitted stale term published", cancel);
    KJ_REQUIRE(!publish(*old) && !d.file && !d.uploads, "stale term published", cancel);
    old->release().wait(wait);
    KJ_REQUIRE(d.current == next->term && !d.file, "stale release retired replacement", cancel);
    KJ_REQUIRE(publish(*next).has_value() && d.uploads == 1 && d.head.firstTerm == next->term);
  }
}

void publicationAndReleaseFailures(kj::WaitScope& wait) {
  Tenant tenant;
  Destination d(tenant, tenant.a);
  d.lose = Destination::FINISH;
  d.beforeRelease = []() -> kj::Promise<void> { return KJ_EXCEPTION(FAILED, "release failed"); };
  auto failure = kj::runCatchingExceptions([&] { d.restart().wait(wait); });
  auto& cause = KJ_ASSERT_NONNULL(failure);
  KJ_REQUIRE(cause.getType() == kj::Exception::Type::DISCONNECTED &&
      cause.getDescription().contains("lost destination reply") &&
      KJ_ASSERT_NONNULL(cause.getContext()).description.contains("release failed"),
      "lost publication or release failure");
}

void restoreAuthority(kj::WaitScope& wait) {
  // Change one field after acquisition, at the uploader boundary.
  for (auto loss : {"reservation", "grant", "epoch", "prefix", "delete", "tenant"}) {
    Tenant tenant;
    auto& r = tenant.a;
    auto& db = r.reservation.target;
    Destination d(tenant, r);
    auto copy = d.factory()(r.call, r.reservation);
    auto grant = copy->fence(db).wait(wait);
    KJ_REQUIRE(copy->stage(db, grant, r.image, 1, r.bytes).wait(wait));
    d.beforePublish = [&] {
      KJ_REQUIRE(d.current.number == 101 && d.head.ownerEpoch == 47 && d.head.grant == 1);
      std::string_view what = loss;
      if (what == "reservation") tenant.m.databases.at(r.call.name).restore = tenant.b.intent;
      if (what == "grant") ++d.head.grant;
      if (what == "epoch") ++d.head.ownerEpoch;
      if (what == "prefix") ++d.head.next;
      if (what == "delete") d.registered = false;
      if (what == "tenant") {
        tenant.m.status = "deleting";
        ++tenant.m.revision;
      }
    };
    auto gate = kj::newPromiseAndFulfiller<void>();
    d.beforeRelease = [&] { return kj::mv(gate.promise); };
    auto finish = copy->finish(db, grant, r.image, [] { return 61; });
    KJ_REQUIRE(!finish.poll(wait) && d.acquisitions == 1 && !d.uploads && !d.releases &&
        !r.written && !d.file, "publication passed lost authority", loss);
    gate.fulfiller->fulfill();
    KJ_REQUIRE(!finish.wait(wait) && d.releases == 1 && !d.current.number &&
        !copy->finish(db, grant, r.image, [] { return 62; }).wait(wait) && d.requests == 1,
        "lost restore term or reused permission", loss);
  }

  // Delay one release across a successor's acquisition and publication.
  Tenant tenant;
  auto& r = tenant.a;
  auto& db = r.reservation.target;
  Destination d(tenant, r);
  auto first = d.factory()(r.call, r.reservation);
  auto grant = first->fence(db).wait(wait);
  KJ_REQUIRE(first->stage(db, grant, r.image, 1, r.bytes).wait(wait));
  auto gate = kj::newPromiseAndFulfiller<void>();
  d.beforePublish = [&] { ++d.ownerEpoch; };
  d.beforeRelease = [&] { return kj::mv(gate.promise); };
  auto late = first->finish(db, grant, r.image, [] { return 50; });
  KJ_REQUIRE(!late.poll(wait) && !d.file, "published after owner replacement");
  d.beforePublish = {};
  auto second = d.factory()(r.call, r.reservation);
  grant = second->fence(db).wait(wait);
  KJ_REQUIRE(second->finish(db, grant, r.image, [] { return 60; }).wait(wait));
  gate.fulfiller->fulfill();
  Term successor{WRITE_GENERATION, 102};
  FileKey expected{db, {File::SNAPSHOT, 1, r.image.through, successor}};
  KJ_REQUIRE(!late.wait(wait) && d.releases == 1 && d.current == successor && d.file == expected &&
      d.head.firstTerm == successor && d.head.ownerEpoch == 48 && d.head.grant == 2 &&
      d.head.firstFileMs == 60 && d.uploads == 1, "late release displaced successor");
}

void malformedAcquisition(kj::WaitScope& wait) {
  for (auto change : {"epoch", "generation", "number", "grant", "image"}) {
    Tenant tenant;
    auto& r = tenant.a;
    auto& db = r.reservation.target;
    Destination d(tenant, r);
    auto copy = d.factory()(r.call, r.reservation);
    auto grant = copy->fence(db).wait(wait);
    KJ_REQUIRE(copy->stage(db, grant, r.image, 1, r.bytes).wait(wait));
    d.corrupt = [&](RestoreTarget::Head& head, Term& term) {
      std::string_view what = change;
      if (what == "epoch") head.ownerEpoch = 0;
      if (what == "generation") ++term.generation;
      if (what == "number") term.number = 0;
      if (what == "grant") ++head.grant;
      if (what == "image") ++head.image->checksum;
    };
    KJ_REQUIRE(kj::runCatchingExceptions([&] { copy->finish(db, grant, r.image, [] { return 55; }).wait(wait); }) != kj::none &&
        !d.offers && !d.file && d.releases == 1 && !d.current.number, "accepted invalid restore acquisition", change);
  }
}

void guardTarget(kj::WaitScope& wait) {
  Tenant tenant;
  auto& r = tenant.a;
  auto& db = r.reservation.target;
  Destination d(tenant, r);
  auto copy = d.factory()(r.call, r.reservation);
  auto grant = copy->fence(db).wait(wait);
  auto fail = [&](auto fn) { KJ_REQUIRE(kj::runCatchingExceptions(fn) != kj::none); };
  fail([&] { copy->fence(tenant.b.reservation.target).wait(wait); });
  auto bad = r.image;
  ++bad.through;
  fail([&] { copy->stage(db, grant, bad, 1, r.bytes).wait(wait); });
  KJ_REQUIRE(!copy->stage(db, grant + 1, r.image, 1, r.bytes).wait(wait), "wrong page grant");
  KJ_REQUIRE(!copy->stage(db, grant, r.image, 1, "short").wait(wait), "wrong page size");
  KJ_REQUIRE(!copy->finish(db, grant, r.image, [] { return 42; }).wait(wait), "finished a partial image");
  KJ_REQUIRE(copy->stage(db, grant, r.image, 1, r.bytes).wait(wait));
  KJ_REQUIRE(!copy->stage(db, grant, r.image, 1, r.bytes).wait(wait), "duplicate staged page");
  KJ_REQUIRE(!copy->finish(db, grant + 1, r.image, [] { return 42; }).wait(wait), "wrong finish grant");
  KJ_REQUIRE(!copy->finish(db, grant, r.image, [] { return 0; }).wait(wait) &&
      !d.offers && d.releases == 1 && !d.current.number, "missing first-file time");
  auto other = d.factory()(r.call, r.reservation);
  auto newer = other->fence(db).wait(wait);
  fail([&] { copy->progress(db).wait(wait); });
  KJ_REQUIRE(!copy->finish(db, grant, r.image, [] { return 10; }).wait(wait), "stale finish");
  KJ_REQUIRE(other->finish(db, newer, r.image, [] { return 20; }).wait(wait));
  KJ_REQUIRE(!other->finish(db, newer, r.image, [] { return 30; }).wait(wait) && d.head.firstFileMs == 20,
      "changed first-file time");
  d.head.grant = UINT64_MAX;
  fail([&] { other->fence(db).wait(wait); });
  KJ_REQUIRE(d.head.grant == UINT64_MAX, "restore grant wrapped");
}

void interruptedVerification(kj::WaitScope& wait) {
  Tenant tenant;
  auto& r = tenant.a;
  Destination d(tenant, r);
  d.onRead = [&] { ++d.head.grant; };
  KJ_REQUIRE(kj::runCatchingExceptions([&] { d.restart().wait(wait); }) != kj::none,
      "superseded read activated");
  KJ_REQUIRE(tenant.m.databases.at(r.call.name).status == "restoring");
}

void racingGrant(kj::WaitScope& wait) {
  Tenant tenant;
  auto& r = tenant.a;
  auto& db = r.reservation.target;
  Destination d(tenant, r);
  auto a = d.factory()(r.call, r.reservation);
  auto b = d.factory()(r.call, r.reservation);
  auto first = a->fence(db).wait(wait);
  d.hold = Destination::GRANT;
  {
    auto pending = b->fence(db);
    KJ_REQUIRE(!pending.poll(wait) && d.queued.has_value());
  }
  // A page settles between the other port's read and conditional update.
  KJ_REQUIRE(a->stage(db, first, r.image, 1, r.bytes).wait(wait));
  KJ_REQUIRE(!d.apply(std::move(*d.queued)) && d.head.next == 2, "grant erased staged progress");
  auto second = b->fence(db).wait(wait);
  KJ_REQUIRE(second > first && b->progress(db).wait(wait).next == 2);
  d.registered = false;
  KJ_REQUIRE(!b->finish(db, second, r.image, [] { return 81; }).wait(wait), "unregistered destination finished");
  d.registered = true;
  KJ_REQUIRE(!b->finish(db, second, r.image, [] { return 82; }).wait(wait), "refused grant reused");
  KJ_REQUIRE(!r.written);
}

void readPrefix(kj::WaitScope& wait) {
  Tenant tenant;
  auto& r = tenant.a;
  auto& db = r.reservation.target;
  Destination d(tenant, r);
  auto copy = d.factory()(r.call, r.reservation);
  auto image = r.image;
  image.pageCount = 3;
  auto grant = copy->fence(db).wait(wait);
  for (unsigned n = 1; n <= 2; ++n) {
    KJ_REQUIRE(copy->stage(db, grant, image, n, r.bytes).wait(wait));
  }
  struct Inspect final: RestorePages {
    unsigned starts = 0, pages = 0;
    kj::Promise<void> begin(const RestoreImage& image) override {
      KJ_REQUIRE(image.pageCount == 3);
      ++starts;
      return kj::READY_NOW;
    }
    kj::Promise<void> page(uint32_t n, std::string_view) override {
      ++pages;
      KJ_REQUIRE(n == pages);
      return kj::READY_NOW;
    }
  } inspect;
  unsigned reads = 0;
  d.onRead = [&] { ++reads; };
  copy->readTarget(db, 2, inspect).wait(wait);
  KJ_REQUIRE(inspect.starts == 1 && inspect.pages == 1 && reads == 1, "read beyond requested prefix");
  KJ_REQUIRE(kj::runCatchingExceptions([&] { copy->readTarget(db, 4, inspect).wait(wait); }) != kj::none,
      "accepted an unavailable prefix");
  KJ_REQUIRE(inspect.starts == 1 && reads == 1, "streamed an unavailable prefix");
}

void changedPrefix(kj::WaitScope& wait) {
  Tenant tenant;
  auto& r = tenant.a;
  Destination d(tenant, r);
  auto& db = r.reservation.target;
  auto a = d.factory()(r.call, r.reservation);
  auto grant = a->fence(db).wait(wait);
  KJ_REQUIRE(a->stage(db, grant, r.image, 1, r.bytes).wait(wait));
  d.data.at(1)[1] ^= 1;
  KJ_REQUIRE(kj::runCatchingExceptions([&] { d.restart().wait(wait); }) != kj::none);
  KJ_REQUIRE(!r.written && !r.reads && tenant.m.databases.at(r.call.name).status == "restoring");
  d.data.at(1).resize(100);
  struct Inspect final: RestorePages {
    kj::Promise<void> begin(const RestoreImage&) override { return kj::READY_NOW; }
    kj::Promise<void> page(uint32_t, std::string_view) override { return kj::READY_NOW; }
  } inspect;
  a->fence(db).wait(wait);
  KJ_REQUIRE(kj::runCatchingExceptions([&] { a->readTarget(db, 2, inspect).wait(wait); }) != kj::none,
      "forwarded a short page");
  KJ_REQUIRE(kj::runCatchingExceptions([&] { d.restart().wait(wait); }) != kj::none);
  KJ_REQUIRE(!r.written);
}

void lockBoundary(kj::WaitScope& wait) {
  Tenant tenant;
  auto& r = tenant.a;
  auto& db = r.reservation.target;
  Destination d(tenant, r);
  auto copy = d.factory()(r.call, r.reservation);
  const uint32_t width = 65536, lock = 0x40000000u / width + 1;
  auto image = RestoreImage{width, lock + 1, r.image.through, r.image.checksum};
  d.head = {27, image, lock - 1, 0, 47};
  auto grant = copy->fence(db).wait(wait);
  std::string bytes(width, 'p');
  KJ_REQUIRE(copy->stage(db, grant, image, lock - 1, bytes).wait(wait));
  KJ_REQUIRE(d.head.ownerEpoch == 47 && d.head.grant == 28, "forgot staged owner epoch");
  KJ_REQUIRE(d.head.next == lock + 1, "lock page staged");
  KJ_REQUIRE(!copy->stage(db, grant, image, lock, bytes).wait(wait));
  KJ_REQUIRE(copy->stage(db, grant, image, lock + 1, bytes).wait(wait));
  KJ_REQUIRE(copy->finish(db, grant, image, [] { return 42; }).wait(wait));
  KJ_REQUIRE(!d.data.contains(lock));
}

void clearedTarget(kj::WaitScope& wait) {
  Tenant tenant;
  auto& r = tenant.a;
  auto& db = r.reservation.target;
  Destination d(tenant, r);
  auto copy = d.factory()(r.call, r.reservation);
  auto image = r.image;
  image.pageCount = 0;
  auto first = copy->fence(db).wait(wait);
  KJ_REQUIRE(!copy->stage(db, first, image, 1, r.bytes).wait(wait), "staged nonexistent page");
  KJ_REQUIRE(copy->finish(db, first, image, [] { return 150; }).wait(wait));
  auto next = copy->fence(db).wait(wait);
  auto p = copy->progress(db).wait(wait);
  KJ_REQUIRE(p.image == image && p.complete && p.next == 1 && p.timestampMs == 150,
      "lost empty destination");
  KJ_REQUIRE(!copy->finish(db, next, image, [] { return 151; }).wait(wait), "refinished empty destination");
}

void lateReservation(kj::WaitScope& wait) {
  Tenant tenant;
  auto& r = tenant.a;
  Destination d(tenant, r);
  auto& db = r.reservation.target;
  auto stale = d.factory()(r.call, r.reservation);
  auto first = stale->fence(db).wait(wait);
  KJ_REQUIRE(d.restart().wait(wait) == db);
  d.data[1] = "live";
  KJ_REQUIRE(!stale->stage(db, first, r.image, 1, r.bytes).wait(wait) && d.refused == 1,
      "old grant changed a live database");
  KJ_REQUIRE(kj::runCatchingExceptions([&] { stale->fence(db).wait(wait); }) != kj::none,
      "advanced grant after activation");
  KJ_REQUIRE(d.data.at(1) == "live" && r.stages == 1);
}

void unexpectedResult(kj::WaitScope& wait) {
  for (auto step : {Destination::GRANT, Destination::PAGE, Destination::FINISH}) {
    Tenant tenant;
    auto& r = tenant.a;
    auto& db = r.reservation.target;
    Destination d(tenant, r);
    auto copy = d.factory()(r.call, r.reservation);
    d.mismatch = step;
    KJ_REQUIRE(kj::runCatchingExceptions([&] {
      auto grant = copy->fence(db).wait(wait);
      if (step == Destination::GRANT) return;
      copy->stage(db, grant, r.image, 1, r.bytes).wait(wait);
      if (step == Destination::FINISH) copy->finish(db, grant, r.image, [] { return 41; }).wait(wait);
    }) != kj::none, "accepted a different settled head");
    KJ_REQUIRE(kj::runCatchingExceptions([&] { copy->progress(db).wait(wait); }) != kj::none);
  }
}

void invalidProgress(kj::WaitScope& wait) {
  Tenant tenant;
  auto& r = tenant.a;
  Destination d(tenant, r);
  auto& db = r.reservation.target;
  auto copy = d.factory()(r.call, r.reservation);
  auto reject = [&](RestoreTarget::Head head) {
    d.head = head;
    KJ_REQUIRE(kj::runCatchingExceptions([&] { copy->fence(db).wait(wait); }) != kj::none &&
        d.head == head, "accepted corrupt progress");
  };
  reject({1, r.image, 2, 70, 0, {WRITE_GENERATION, 29}});
  reject({1, r.image, 2, 70, 17, {WRITE_GENERATION, 0}});
  reject({1, r.image, 2, 70, 17, {WRITE_GENERATION + 1, 29}});
  reject({1, r.image, 2, 0, 17, {WRITE_GENERATION, 29}});
  reject({1, {}, 2, 0});
  reject({1, r.image, 1, 0});
  reject({1, r.image, 3, 0});
  auto image = r.image;
  image.pageCount = 2;
  reject({1, image, 2, 70, 17, {WRITE_GENERATION, 29}});
  image.pageSize = 513;
  reject({1, image, 2, 0});
  image = r.image;
  image.pageCount = UINT32_MAX;
  reject({1, image, 2, 0});

  // A malformed first declaration has no prefix to validate on load.
  d.head = {};
  auto grant = copy->fence(db).wait(wait);
  KJ_REQUIRE(kj::runCatchingExceptions([&] {
    copy->stage(db, grant, image, 1, r.bytes).wait(wait);
  }) != kj::none && r.stages == 0, "unrepresentable page count");
}

void selection(kj::WaitScope& wait) {
  Request r('b', 3, true);
  unsigned opened = 0;
  auto factory = [&](const Database& db) {
    ++opened;
    KJ_REQUIRE(db == r.call.source);
    return std::make_unique<History>(r);
  };
  for (bool byTime : {true, false}) {
    auto original = byTime ? r.call.requested : decltype(r.call.requested)(r.reservation.resolved);
    auto promise = nodeRestoreSelector(factory, 1000)(r.call.source, original);
    auto result = promise.wait(wait);
    KJ_REQUIRE(result.has_value() && result->requested == original && result->resolved == r.reservation.resolved &&
        result->sourceNamespaceId == r.call.source.object.namespaceId);
  }
  auto select = nodeRestoreSelector(factory, 1000);
  KJ_REQUIRE(!select(r.call.source, int64_t{79}).wait(wait));
  auto other = r.call.source;
  other.number = 1;
  KJ_REQUIRE(kj::runCatchingExceptions([&] { select(other, r.call.requested).wait(wait); }) != kj::none);
  KJ_REQUIRE(opened == 3);
}

void pendingCopy(kj::WaitScope& wait) {
  Tenant t;
  for (auto r: {&t.a, &t.b}) {
    auto run = [&](std::string operation) {
      return copyReservedDatabase(t, [&](std::string tenant) { return t.live(std::move(tenant)); },
          r->call.tenantId, r->call.name, r->reservation.target.object.namespaceId, std::move(operation),
          [r](RestoreCall call, RestoreIO::Reservation held) {
        KJ_REQUIRE(call == r->call && held == r->reservation);
        return std::make_unique<Copy>(*r, []() -> kj::Promise<void> { return kj::READY_NOW; });
      }, [&t] { return ++t.clock; });
    };
    KJ_REQUIRE(kj::runCatchingExceptions([&] { run("Restore-Different").wait(wait); }) != kj::none &&
        !r->opened);
    auto ms = run(r->call.operationId).wait(wait);
    KJ_REQUIRE(ms == r->written && r->verified == 1 && t.m.databases.at(r->call.name).restore == r->intent);
  }
}

void overlap(kj::WaitScope& wait) {
  Tenant t;
  t.wrong = true;
  KJ_REQUIRE(kj::runCatchingExceptions([&] { t.start(t.a).wait(wait); }) != kj::none);
  KJ_REQUIRE(!t.a.opened && !t.b.opened);
  t.wrong = false;
  {
    auto cancelled = t.start(t.a, []() -> kj::Promise<void> { return kj::NEVER_DONE; });
    KJ_REQUIRE(!cancelled.poll(wait) && t.a.reads == 1);
  }
  KJ_REQUIRE(t.a.closed == 1 && !t.a.stages);
  auto gate = kj::newPromiseAndFulfiller<void>();
  auto first = t.start(t.a, [&] { return kj::mv(gate.promise); });
  KJ_REQUIRE(!first.poll(wait) && t.a.reads == 2 && !t.a.stages);
  KJ_REQUIRE(t.start(t.b).wait(wait) == t.b.reservation.target && t.b.written == 201 && !t.a.written);
  gate.fulfiller->fulfill();
  KJ_REQUIRE(first.wait(wait) == t.a.reservation.target && t.a.written == 202);
  for (auto r : {&t.a, &t.b}) {
    auto attempts = r == &t.a ? 2u : 1u;
    KJ_REQUIRE(t.start(*r).wait(wait) == r->reservation.target);
    auto receipt = t.live(r->call.tenantId).wait(wait).databases.at(r->call.name);
    KJ_REQUIRE(receipt.restoreReceipt == r->intent && receipt.restoredAtUnixMs == uint64_t(r->written));
    KJ_REQUIRE(r->opened == attempts && r->closed == attempts && r->reads == attempts &&
        r->grants == attempts + 1 && r->progress == attempts + 1 && r->stages == 1 && r->verified == 1);
  }
}
}  // namespace

int main() {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  selection(wait);
  pendingCopy(wait);
  overlap(wait);
  delayedAcquisition(wait);
  grantAfterLostPublication(wait);
  lateRestoreTerm(wait);
  publicationAndReleaseFailures(wait);
  restoreAuthority(wait);
  malformedAcquisition(wait);
  appliedWithoutReply(wait);
  stoppedWriter(wait);
  guardTarget(wait);
  racingGrant(wait);
  readPrefix(wait);
  changedPrefix(wait);
  lockBoundary(wait);
  interruptedVerification(wait);
  clearedTarget(wait);
  lateReservation(wait);
  unexpectedResult(wait);
  invalidProgress(wait);
}
