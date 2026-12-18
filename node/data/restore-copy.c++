#include "restore-copy.h"

#include <kj/debug.h>

#include <algorithm>
#include <utility>

namespace coworkerd::data {
namespace {

using Grant = RestoreCopy::Grant;

Database root(const std::string& namespaceId) {
  return {{namespaceId, state::databaseRootId(namespaceId)}, 0};
}

// A requested bookmark and a resolved position identify a committed image.
bool committed(const Bookmark& point) {
  return point.through > 0 && (point.checksum >> 63) == 1 && point.hasImageDigest();
}

state::RestorePosition position(const Bookmark& point) {
  return {point.database.object.objectId, point.database.number, point.through, point.checksum,
      point.imageSha256};
}

// The Restore object the destination entry must hold, unchanged from the
// reservation into the receipt (bucket-format.md §§4.1, 9).
state::RestoreIntent intent(const RestoreCall& call, const RestoreIO::Reservation& r) {
  const auto& source = call.source.object.namespaceId;
  KJ_REQUIRE(r.target == root(r.target.object.namespaceId) && r.target.object.namespaceId != source &&
      r.resolved.database == call.source && committed(r.resolved), "invalid restore binding");
  state::RestoreIntent result{call.operationId, source, {}, position(r.resolved)};
  if (auto time = std::get_if<int64_t>(&call.requested)) {
    result.requested = *time;
  } else {
    KJ_REQUIRE(std::get<Bookmark>(call.requested) == r.resolved, "different restore bookmark");
    result.requested = result.resolved;
  }
  return result;
}

enum class Live { PENDING, ACTIVE };

// Only the live entry decides. A deleting, released or reused name and a
// different request never supply success or permit a write. While source
// pages are needed, the source entry must be active too (§9 step 1).
Live live(const state::Manifest& m, const RestoreCall& call, const std::string& target,
    const state::RestoreIntent& expected, bool source = false) {
  KJ_REQUIRE(m.tenantId == call.tenantId && m.status == "active", "restore tenant unavailable");
  auto it = m.databases.find(call.name);
  KJ_REQUIRE(it != m.databases.end() && it->second.id == target, "restore destination released");
  const auto& db = it->second;
  if (db.status == "restoring" && db.restore == expected && !db.restoreReceipt) {
    KJ_REQUIRE(!source || std::ranges::any_of(m.databases, [&](const auto& entry) {
      return entry.second.id == call.source.object.namespaceId && entry.second.status == "active";
    }), "restore source unavailable");
    return Live::PENDING;
  }
  if (db.status == "active" && db.restoreReceipt == expected && !db.restore) return Live::ACTIVE;
  KJ_FAIL_REQUIRE("restore destination released");
}

uint32_t after(uint32_t number, uint32_t pageSize) {
  return ++number == 0x40000000u / pageSize + 1 ? number + 1 : number;
}

// Hash staged destination pages below past into the resumed image.
struct Prefix final: RestorePages {
  RestoreImageDigest& digest;
  const RestoreImage& expected;
  uint32_t past, next = 1;
  Prefix(RestoreImageDigest& digest, const RestoreImage& expected, uint32_t past)
      : digest(digest), expected(expected), past(past) {}
  kj::Promise<void> begin(const RestoreImage& stored) override {
    KJ_REQUIRE(stored == expected, "restore target changed");
    return kj::READY_NOW;
  }
  kj::Promise<void> page(uint32_t number, std::string_view bytes) override {
    KJ_REQUIRE(number == next && number < past, "restore target changed");
    digest.page(number, bytes);
    next = after(number, expected.pageSize);
    return kj::READY_NOW;
  }
};

// Read the complete destination image as stored (§10).
struct Whole final: RestorePages {
  RestoreImageDigest digest;
  std::optional<RestoreImage> image;
  kj::Promise<void> begin(const RestoreImage& stored) override {
    KJ_REQUIRE(!image, "restore target changed");
    image = stored;
    digest.begin(stored.pageSize, stored.pageCount);
    return kj::READY_NOW;
  }
  kj::Promise<void> page(uint32_t number, std::string_view bytes) override {
    KJ_REQUIRE(image.has_value(), "restore target changed");
    digest.page(number, bytes);
    return kj::READY_NOW;
  }
};

struct Attempt {
  RestoreCopy& copy;
  ReadRestoreManifest read;
  state::NamespaceReader& names;
  RestoreCall call;
  RestoreIO::Reservation r;
  state::RestoreIntent expected;
  std::function<int64_t()> wallClockMs;
  int64_t firstFileMs = 0;  // read back by verify

  const std::string& targetId() const { return r.target.object.namespaceId; }

  kj::Promise<Live> current(bool source = false) {
    co_return live(co_await read(call.tenantId), call, targetId(), expected, source);
  }

  // A receipt answers only once published (§6.1 step 3). For an entry that
  // already holds it, activate commits nothing and completes publication.
  // Before verify, firstFileMs is 0 and activate commits nothing.
  kj::Promise<Database> done(RestoreActivation& activation) {
    co_await activation.activate(call.tenantId, call.name, targetId(), expected, firstFileMs);
    auto state = co_await current();
    KJ_REQUIRE(state == Live::ACTIVE, "restore activation unconfirmed");
    co_return r.target;
  }

  // The first file carries the time at which this restore writes it, not
  // the source commit's time (decision 131).
  kj::Promise<void> finishCopy(Grant grant, const RestoreImage& image) {
    bool finished = co_await copy.finish(r.target, grant, image, std::move(wallClockMs));
    KJ_REQUIRE(finished, "restore attempt superseded");
  }

  kj::Promise<void> registered(std::string namespaceId) {
    bool active = co_await state::namespaceActive(names, namespaceId, call.tenantId);
    KJ_REQUIRE(active, "restore namespace deleted");
  }

  // Stream the reserved image. Skip what the destination already holds and
  // hash that prefix as stored instead (§10).
  struct Copier final: RestorePages {
    Attempt& a;
    Grant grant;
    RestoreCopy::Progress staged;
    RestoreImageDigest digest;
    std::optional<RestoreImage> image;
    uint32_t resumeAt = 1;
    Copier(Attempt& a, Grant grant, RestoreCopy::Progress staged): a(a), grant(grant), staged(staged) {}

    kj::Promise<void> begin(const RestoreImage& source) override {
      const auto& point = a.r.resolved;
      KJ_REQUIRE(!image && source.through == point.through && source.checksum == point.checksum,
          "restore source changed");
      image = source;
      digest.begin(source.pageSize, source.pageCount);
      if (staged.image != source || staged.next <= 1) co_return;
      Prefix prefix(digest, source, staged.next);
      co_await a.copy.readTarget(a.r.target, staged.next, prefix);
      KJ_REQUIRE(prefix.next == staged.next, "restore target changed");
      resumeAt = staged.next;
    }
    kj::Promise<void> page(uint32_t number, std::string_view bytes) override {
      KJ_REQUIRE(image.has_value(), "restore source changed");
      if (number < resumeAt) co_return;
      digest.page(number, bytes);
      bool written = co_await a.copy.stage(a.r.target, grant, *image, number, bytes);
      KJ_REQUIRE(written, "restore attempt superseded");
    }
  };

  // Every page is staged when the declaration matches the reserved commit
  // and next is past the last page. Then the source is not needed.
  bool staged(const RestoreCopy::Progress& p) const {
    return p.image && p.image->through == r.resolved.through && p.image->checksum == r.resolved.checksum &&
        p.next > p.image->pageCount;
  }

  kj::Promise<void> resume(Grant grant, RestoreCopy::Progress progress) {
    const auto& point = r.resolved;
    if (staged(progress)) {
      RestoreImageDigest digest;
      digest.begin(progress.image->pageSize, progress.image->pageCount);
      Prefix prefix(digest, *progress.image, progress.next);
      co_await copy.readTarget(r.target, progress.next, prefix);
      KJ_REQUIRE(prefix.next == progress.next && digest.finish() == point.imageSha256, "restore image changed");
      co_await finishCopy(grant, *progress.image);
      co_return;
    }
    Copier copier(*this, grant, progress);
    bool found = co_await copy.readSource(point, copier);
    // Missing history leaves the partial target unserved. Never reselect.
    KJ_REQUIRE(found && copier.image.has_value(), "restore history unavailable");
    KJ_REQUIRE(copier.digest.finish() == point.imageSha256, "restore image changed");
    co_await finishCopy(grant, *copier.image);
  }

  // The final check reads the complete destination.
  kj::Promise<void> verify() {
    auto progress = co_await copy.progress(r.target);
    KJ_REQUIRE(progress.complete && progress.image && progress.timestampMs > 0, "restore target incomplete");
    Whole whole;
    co_await copy.readTarget(r.target, UINT32_MAX, whole);
    const auto& point = r.resolved;
    KJ_REQUIRE(whole.image == progress.image && whole.image->through == point.through &&
        whole.image->checksum == point.checksum && whole.digest.finish() == point.imageSha256,
        "restore target changed");
    firstFileMs = progress.timestampMs;
  }

  kj::Promise<void> copyPending() {
    if (co_await current() == Live::ACTIVE) co_return;
    // Take the grant first. It excludes every earlier attempt, a stopped one
    // included, before progress is read.
    auto grant = co_await copy.fence(r.target);
    auto progress = co_await copy.progress(r.target);
    // Authorize copying: namespaces first, then the live reservation.
    bool source = !progress.complete && !staged(progress);
    co_await registered(targetId());
    if (source) co_await registered(call.source.object.namespaceId);
    if (co_await current(source) == Live::ACTIVE) co_return;
    if (!progress.complete) co_await resume(grant, progress);
    // Take another grant before the last read, also for a target that was
    // already complete. Delayed writes under every earlier grant, ours and
    // those of a writer that finished, settle or are fenced, so none can
    // land on the active database. A later grant finds the target complete
    // and writes nothing.
    co_await copy.fence(r.target);
    co_await verify();
    co_await registered(targetId());
    if (co_await current() == Live::ACTIVE) firstFileMs = 0;
  }

  // A lost reply, a later attempt or a user write after activation can fail
  // a step. Only a matching live receipt turns that into success.
  kj::Promise<Database> settle(RestoreActivation& activation) {
    std::optional<kj::Exception> failure;
    try {
      co_await copyPending();
      co_return co_await done(activation);
    } catch (...) {
      failure.emplace(kj::getCaughtExceptionAsKj());
    }
    // An unreadable live state leaves the outcome unknown. Return that error.
    auto m = co_await read(call.tenantId);
    bool active = false;
    try {
      active = live(m, call, targetId(), expected) == Live::ACTIVE;
    } catch (...) {
    }
    if (!active) kj::throwFatalException(kj::mv(*failure));
    co_return co_await done(activation);
  }
};

void validate(const RestoreCall& call) {
  KJ_REQUIRE(state::validRestoreOperationId(call.operationId) &&
      call.source == root(call.source.object.namespaceId), "invalid restore request");
  if (auto point = std::get_if<Bookmark>(&call.requested)) {
    KJ_REQUIRE(point->database == call.source && committed(*point), "invalid restore bookmark");
  }
}

}  // namespace

kj::Promise<int64_t> verifyReservedRestore(RestoreCopy& copy, state::NamespaceReader& names,
    ReadRestoreManifest read, RestoreCall call, RestoreIO::Reservation reservation,
    std::function<int64_t()> wallClockMs) {
  validate(call);
  auto expected = intent(call, reservation);
  Attempt attempt{copy, std::move(read), names, std::move(call), std::move(reservation),
      std::move(expected), std::move(wallClockMs)};
  co_await attempt.copyPending();
  KJ_REQUIRE(attempt.firstFileMs > 0, "restore is already active");
  co_return attempt.firstFileMs;
}

kj::Promise<Database> restore(RestoreIO& io, RestoreCopy& copy, RestoreActivation& activation,
    state::NamespaceReader& names, RestoreCall call, std::function<int64_t()> wallClockMs) {
  validate(call);
  auto reservation = co_await io.reserve(call);
  auto expected = intent(call, reservation);
  auto read = [&activation](std::string tenant) { return activation.live(std::move(tenant)); };
  Attempt attempt{copy, std::move(read), names, std::move(call), std::move(reservation),
      std::move(expected), std::move(wallClockMs)};
  co_return co_await attempt.settle(activation);
}

}  // namespace coworkerd::data
