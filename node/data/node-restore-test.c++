#include "node-restore.h"
#include "../../apiserver/state/restore-reservation.h"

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
  kj::Promise<bool> finish(const Database& target, Grant g, const RestoreImage& img, int64_t ms) override {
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
  overlap(wait);
}
