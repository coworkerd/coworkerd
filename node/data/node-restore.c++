#include "node-restore.h"
#include "bucket-history.h"

#include <kj/debug.h>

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
      int64_t timestampMs) override {
    return writer(target, current, image).finish(target, current, image, timestampMs);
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

NodeRestoreSelector nodeRestoreSelector(OpenRestoreSource open, uint64_t retentionMs) {
  // Return the promise directly. The lookup outlives a temporary selector.
  return [open = std::move(open), retentionMs](Database source, std::variant<int64_t, Bookmark> requested) {
    return select(open, retentionMs, std::move(source), std::move(requested));
  };
}

kj::Promise<Database> restoreDatabase(RestoreIO& tenant, RestoreActivation& activation,
    state::NamespaceReader& names, RestoreCall call, OpenRestoreCopy open,
    std::function<int64_t()> wallClockMs) {
  Invocation invocation(tenant, std::move(open));
  co_return co_await restore(invocation, invocation, activation, names, std::move(call),
      std::move(wallClockMs));
}

}  // namespace coworkerd::data
