#include "node-restore.h"
#include "bucket-history.h"

#include <kj/debug.h>

#include <bit>

namespace coworkerd::data {
namespace {

kj::Promise<std::optional<RestoreRequest>> select(OpenRestoreSource open, uint64_t retentionMs,
    Database source, std::variant<int64_t, Bookmark> requested) {
  KJ_REQUIRE(source.number == 0 &&
      source.object.objectId == state::databaseRootId(source.object.namespaceId),
      "restore requires a database root");
  auto history = open(source);
  KJ_REQUIRE(history.get() != nullptr, "no restore history reader");
  co_return co_await selectRestore(*history, bucketReadRules(), std::move(source),
      std::move(requested), retentionMs);
}

uint32_t following(uint32_t number, uint32_t size) {
  auto next = number + 1;
  return next == 0x40000000u / size + 1 ? next + 1 : next;
}

class DestinationCopy final: public RestoreCopy {
  using Head = RestoreTarget::Head;
  RestoreIO::Reservation binding;
  ReadRestorePoint source;
  std::unique_ptr<RestoreTarget> target;
  std::optional<Head> held;

  void check(const Database& db) const {
    KJ_REQUIRE(db == binding.target, "wrong restore destination");
  }

  void validate(const RestoreImage& image) const {
    KJ_REQUIRE(image.through == binding.resolved.through && image.checksum == binding.resolved.checksum &&
        image.pageSize >= 512 && image.pageSize <= 65536 && std::has_single_bit(image.pageSize) &&
        image.pageCount < UINT32_MAX, "invalid restore declaration");
  }

  void validate(const Head& head) const {
    if (head.firstFileMs) {
      KJ_REQUIRE(head.ownerEpoch && head.firstTerm.generation == WRITE_GENERATION &&
          head.firstTerm.number, "missing restore owner or file term");
    } else {
      KJ_REQUIRE(head.firstTerm == Term{}, "file term without a snapshot");
    }
    if (!head.image) {
      KJ_REQUIRE(head.next == 1 && !head.firstFileMs, "missing restore declaration");
      return;
    }
    const auto& image = *head.image;
    validate(image);
    auto end = following(image.pageCount, image.pageSize);
    KJ_REQUIRE(head.grant && head.next && head.next <= end &&
        head.next != 0x40000000u / image.pageSize + 1 &&
        (image.pageCount ? head.next > 1 : head.firstFileMs > 0) &&
        (!head.firstFileMs || (head.firstFileMs > 0 && head.next == end)), "invalid restore prefix");
  }

  // Drop local permission before yielding. A cancellation or a lost reply
  // leaves no cached permission to write from the old prefix.
  kj::Promise<bool> write(Head next, std::string bytes) {
    auto expected = *held;
    held.reset();
    auto settled = co_await target->replace(expected, next, std::move(bytes));
    if (!settled) co_return false;
    KJ_REQUIRE(*settled == next, "unexpected restore write result");
    held = *settled;
    co_return true;
  }

public:
  DestinationCopy(RestoreIO::Reservation binding, ReadRestorePoint source,
      std::unique_ptr<RestoreTarget> target)
      : binding(std::move(binding)), source(std::move(source)), target(std::move(target)) {}

  kj::Promise<Grant> fence(const Database& db) override {
    check(db);
    held.reset();
    auto before = co_await target->load();
    validate(before);
    KJ_REQUIRE(before.grant < UINT64_MAX, "restore grant exhausted");
    auto after = before;
    ++after.grant;
    auto settled = co_await target->replace(before, after, {});
    KJ_REQUIRE(settled == after, "restore grant superseded");
    held = *settled;
    co_return settled->grant;
  }

  kj::Promise<Progress> progress(const Database& db) override {
    check(db);
    KJ_REQUIRE(held.has_value(), "missing restore grant");
    auto now = co_await target->load();
    KJ_REQUIRE(held == now, "restore target changed");
    co_return Progress{now.image, now.next, now.firstFileMs > 0, now.firstFileMs};
  }

  kj::Promise<bool> readSource(const Bookmark& point, RestorePages& sink) override {
    KJ_REQUIRE(held.has_value() && point == binding.resolved, "unreserved restore point");
    return source(point, sink);
  }

  kj::Promise<void> readTarget(const Database& db, uint32_t past, RestorePages& sink) override {
    check(db);
    KJ_REQUIRE(held.has_value() && held->image, "missing restore prefix");
    auto snapshot = *held;
    auto image = *snapshot.image;
    KJ_REQUIRE(past <= snapshot.next || (past == UINT32_MAX && snapshot.firstFileMs > 0),
        "unavailable restore prefix");
    co_await sink.begin(image);
    for (uint32_t n = 1; n < snapshot.next && n < past; n = following(n, image.pageSize)) {
      auto page = co_await target->read(snapshot, n);
      KJ_REQUIRE(page.size() == image.pageSize, "short target page");
      co_await sink.page(n, page);
    }
    KJ_REQUIRE((co_await target->load()) == snapshot, "restore changed during read");
  }

  kj::Promise<bool> stage(const Database& db, Grant grant, const RestoreImage& image,
      uint32_t n, std::string_view bytes) override {
    check(db);
    validate(image);
    if (!held || held->grant != grant || held->firstFileMs || n != held->next ||
        n > image.pageCount || bytes.size() != image.pageSize ||
        (held->image && *held->image != image)) return false;
    auto next = *held;
    next.image = image;
    next.next = following(n, image.pageSize);
    return write(next, std::string(bytes));
  }

  kj::Promise<bool> finish(const Database& db, Grant grant, const RestoreImage& image,
      std::function<int64_t()> wallClockMs) override {
    check(db);
    validate(image);
    if (!held || held->grant != grant || held->firstFileMs || !wallClockMs ||
        held->next <= image.pageCount || (held->image && *held->image != image)) return false;
    return publish(*held, image, std::move(wallClockMs));
  }

private:
  kj::Promise<bool> publish(Head expected, RestoreImage image, std::function<int64_t()> wallClockMs) {
    held.reset();
    auto attempt = co_await target->acquireForRestore(expected);
    if (!attempt) co_return false;
    kj::Maybe<kj::Exception> failure;
    try {
      expected.ownerEpoch = attempt->acquired.ownerEpoch;
      auto term = attempt->term;
      KJ_REQUIRE(expected.ownerEpoch && attempt->acquired == expected &&
          term.generation == WRITE_GENERATION && term.number, "invalid restore acquisition");
      auto complete = expected;
      complete.image = image;
      complete.firstTerm = term;
      FileKey first{binding.target, {File::SNAPSHOT, 1, image.through, term}};
      complete.firstFileMs = wallClockMs();
      if (complete.firstFileMs > 0) {
        auto result = co_await attempt->publish(expected, complete, std::move(first));
        if (result) {
          KJ_REQUIRE(*result == complete, "unexpected restore publication result");
          held = complete;
          co_return true;
        }
      }
    } catch (...) {
      failure = kj::getCaughtExceptionAsKj();
    }
    try {
      co_await attempt->release();
    } catch (...) {
      KJ_IF_SOME(error, failure) {
        auto releaseError = kj::getCaughtExceptionAsKj();
        error.wrapContext(__FILE__, __LINE__, kj::str("restore release: ", releaseError.getDescription()));
      } else {
        throw;
      }
    }
    KJ_IF_SOME(error, failure) { kj::throwRecoverableException(kj::mv(error)); }
    co_return false;
  }
};

// restore() calls reserve internally. Capture its result in the same
// coroutine frame as the copy so overlapping requests cannot rebind it.
class Invocation final: public RestoreIO, public RestoreCopy {
public:
  Invocation(RestoreIO& tenant, OpenRestoreCopy open): tenant(tenant), open(std::move(open)) {}

  kj::Promise<Reservation> reserve(RestoreCall call) override {
    KJ_REQUIRE(!binding, "duplicate reservation on one restore");
    auto reserved = co_await tenant.reserve(call);
    binding.emplace(Binding{std::move(call), reserved});
    co_return reserved;
  }

  kj::Promise<Grant> fence(const Database& target) override {
    check(target);
    if (!copy) {
      copy = open(binding->call, binding->reservation);
      KJ_REQUIRE(copy.get() != nullptr, "no restore copy adapter");
    }
    grant.reset();
    grant = co_await copy->fence(target);
    co_return *grant;
  }
  kj::Promise<Progress> progress(const Database& target) override {
    return writer(target).progress(target);
  }
  kj::Promise<bool> readSource(const Bookmark& point, RestorePages& pages) override {
    KJ_REQUIRE(binding.has_value() && grant && binding->reservation.resolved == point,
        "wrong restore source");
    return copy->readSource(point, pages);
  }
  kj::Promise<void> readTarget(const Database& target, uint32_t past, RestorePages& pages) override {
    return writer(target).readTarget(target, past, pages);
  }
  kj::Promise<bool> stage(const Database& target, Grant current, const RestoreImage& image,
      uint32_t number, std::string_view bytes) override {
    return writer(target, current, image).stage(target, current, image, number, bytes);
  }
  kj::Promise<bool> finish(const Database& target, Grant current, const RestoreImage& image,
      std::function<int64_t()> wallClockMs) override {
    return writer(target, current, image).finish(target, current, image, std::move(wallClockMs));
  }

private:
  struct Binding {
    RestoreCall call;
    Reservation reservation;
  };
  RestoreIO& tenant;
  OpenRestoreCopy open;
  std::optional<Binding> binding;
  std::unique_ptr<RestoreCopy> copy;
  std::optional<Grant> grant;

  void check(const Database& target) const {
    KJ_REQUIRE(binding.has_value() && binding->reservation.target == target, "wrong restore target");
  }
  RestoreCopy& writer(const Database& target) const {
    check(target);
    KJ_REQUIRE(grant.has_value(), "unfenced restore target");
    return *copy;
  }
  RestoreCopy& writer(const Database& target, Grant current, const RestoreImage& image) const {
    auto& result = writer(target);
    const auto& point = binding->reservation.resolved;
    KJ_REQUIRE(*grant == current && image.through == point.through && image.checksum == point.checksum,
        "wrong restore grant or commit");
    return result;
  }
};

}  // namespace

OpenRestoreCopy nodeRestoreCopy(ReadRestorePoint read, OpenRestoreTarget open) {
  return [read = std::move(read), open = std::move(open)](RestoreCall call, RestoreIO::Reservation r) {
    auto target = open(std::move(call), r);
    KJ_REQUIRE(target.get() != nullptr, "missing restore destination");
    return std::make_unique<DestinationCopy>(std::move(r), read, std::move(target));
  };
}

NodeRestoreSelector nodeRestoreSelector(OpenRestoreSource open, uint64_t retentionMs) {
  // Return the promise directly. The lookup outlives a temporary selector.
  return [open = std::move(open), retentionMs](Database source, std::variant<int64_t, Bookmark> requested) {
    return select(open, retentionMs, std::move(source), std::move(requested));
  };
}

kj::Promise<int64_t> copyReservedDatabase(state::NamespaceReader& names, ReadRestoreManifest read,
    std::string tenant, std::string name, std::string destination, std::string operation,
    OpenRestoreCopy open, std::function<int64_t()> wallClockMs) {
  auto manifest = co_await read(tenant);
  auto it = manifest.databases.find(name);
  KJ_REQUIRE(manifest.tenantId == tenant && manifest.status == "active" && it != manifest.databases.end(),
      "restore tenant or database unavailable");
  auto& db = it->second;
  KJ_REQUIRE(db.id == destination && db.status == "restoring" && db.restore && !db.restoreReceipt &&
      db.restore->operationId == operation, "restore reservation changed");
  const auto& saved = *db.restore;
  auto& pos = saved.resolved;
  Database source{{saved.sourceNamespaceId, state::databaseRootId(saved.sourceNamespaceId)}, 0};
  KJ_REQUIRE(source.object.objectId == pos.objectId && !pos.database && saved.sourceNamespaceId != destination,
      "incorrect restore root");
  Bookmark point{source, pos.through, pos.checksum, pos.imageSha256};
  RestoreCall call{std::move(tenant), std::move(name), std::move(operation), std::move(source), point};
  if (auto time = std::get_if<int64_t>(&saved.requested)) {
    call.requested = *time;
  } else {
    KJ_REQUIRE(std::get<state::RestorePosition>(saved.requested) == pos, "restore bookmark changed");
  }
  RestoreIO::Reservation reservation{{{destination, state::databaseRootId(destination)}, 0}, std::move(point)};
  auto copy = open(call, reservation);
  KJ_REQUIRE(copy.get() != nullptr, "missing restore copy");
  co_return co_await verifyReservedRestore(*copy, names, std::move(read), std::move(call),
      std::move(reservation), std::move(wallClockMs));
}

kj::Promise<Database> restoreDatabase(RestoreIO& tenant, RestoreActivation& activation,
    state::NamespaceReader& names, RestoreCall call, OpenRestoreCopy open,
    std::function<int64_t()> wallClockMs) {
  Invocation invocation(tenant, std::move(open));
  co_return co_await restore(invocation, invocation, activation, names, std::move(call),
      std::move(wallClockMs));
}

}  // namespace coworkerd::data
