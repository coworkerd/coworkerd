#include "restore-copy.h"

#include <kj/debug.h>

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
// different request never supply success or permit a write.
Live live(const state::Manifest& m, const RestoreCall& call, const std::string& target,
    const state::RestoreIntent& expected) {
  KJ_REQUIRE(m.tenantId == call.tenantId && m.status == "active", "restore tenant unavailable");
  auto it = m.databases.find(call.name);
  KJ_REQUIRE(it != m.databases.end() && it->second.id == target, "restore destination released");
  const auto& db = it->second;
  if (db.status == "restoring" && db.restore == expected && !db.restoreReceipt) return Live::PENDING;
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
  RestoreActivation& activation;
  state::NamespaceReader& names;
  RestoreCall call;
  RestoreIO::Reservation r;
  state::RestoreIntent expected;

  const std::string& targetId() const { return r.target.object.namespaceId; }

  kj::Promise<Live> current() {
    co_return live(co_await activation.live(call.tenantId), call, targetId(), expected);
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
      bool finished = co_await copy.finish(r.target, grant, *progress.image);
      KJ_REQUIRE(finished, "restore attempt superseded");
      co_return;
    }
    Copier copier(*this, grant, progress);
    bool found = co_await copy.readSource(point, copier);
    // Missing history leaves the partial target unserved. Never reselect.
    KJ_REQUIRE(found && copier.image.has_value(), "restore history unavailable");
    KJ_REQUIRE(copier.digest.finish() == point.imageSha256, "restore image changed");
    bool finished = co_await copy.finish(r.target, grant, *copier.image);
    KJ_REQUIRE(finished, "restore attempt superseded");
  }

  // The final check reads the complete destination.
  kj::Promise<void> verify() {
    auto progress = co_await copy.progress(r.target);
    KJ_REQUIRE(progress.complete && progress.image, "restore target incomplete");
    Whole whole;
    co_await copy.readTarget(r.target, UINT32_MAX, whole);
    const auto& point = r.resolved;
    KJ_REQUIRE(whole.image == progress.image && whole.image->through == point.through &&
        whole.image->checksum == point.checksum && whole.digest.finish() == point.imageSha256,
        "restore target changed");
  }

  kj::Promise<Database> run() {
    if (co_await current() == Live::ACTIVE) co_return r.target;
    // Take the grant first, even for a complete target. It excludes every
    // earlier attempt, a stopped one included, before anything is read.
    auto grant = co_await copy.fence(r.target);
    auto progress = co_await copy.progress(r.target);
    // Authorize copying: namespaces first, then the live reservation.
    co_await registered(targetId());
    if (!progress.complete && !staged(progress)) co_await registered(call.source.object.namespaceId);
    if (co_await current() == Live::ACTIVE) co_return r.target;
    if (!progress.complete) co_await resume(grant, progress);
    // Only a later grant writes now, and it finds the target complete.
    co_await verify();
    co_await registered(targetId());
    if (co_await current() == Live::ACTIVE) co_return r.target;
    co_await activation.activate(call.tenantId, call.name, targetId(), expected);
    auto state = co_await current();
    KJ_REQUIRE(state == Live::ACTIVE, "restore activation unconfirmed");
    co_return r.target;
  }

  // A lost reply, a later attempt or a user write after activation can fail
  // a step. Only a matching live receipt turns that into success.
  kj::Promise<Database> settle() {
    std::optional<kj::Exception> failure;
    try {
      co_return co_await run();
    } catch (...) {
      failure.emplace(kj::getCaughtExceptionAsKj());
    }
    std::optional<Live> state;
    try {
      state = co_await current();
    } catch (...) {
    }
    if (state == Live::ACTIVE) co_return r.target;
    kj::throwFatalException(kj::mv(*failure));
  }
};

}  // namespace

kj::Promise<Database> restore(RestoreIO& io, RestoreCopy& copy, RestoreActivation& activation,
    state::NamespaceReader& names, RestoreCall call) {
  KJ_REQUIRE(state::validRestoreOperationId(call.operationId) &&
      call.source == root(call.source.object.namespaceId), "invalid restore request");
  if (auto point = std::get_if<Bookmark>(&call.requested)) {
    KJ_REQUIRE(point->database == call.source && committed(*point), "invalid restore bookmark");
  }
  auto reservation = co_await io.reserve(call);
  auto expected = intent(call, reservation);
  Attempt attempt{copy, activation, names, std::move(call), std::move(reservation), std::move(expected)};
  co_return co_await attempt.settle();
}

}  // namespace coworkerd::data
