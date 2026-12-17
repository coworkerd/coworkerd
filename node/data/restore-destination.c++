#include "restore-destination.h"

#include <kj/debug.h>

#include <algorithm>

namespace coworkerd::data {
namespace {

UploadStore& checked(const std::unique_ptr<UploadStore>& store) {
  KJ_REQUIRE(bool(store), "missing restore upload store");
  return *store;
}

uint32_t past(const RestoreImage& image) {
  uint32_t n = image.pageCount + 1;
  return n == 1 + 0x40000000u / image.pageSize ? n + 1 : n;
}

// The lookup already materialized a private, immutable file and charged
// it to this tenant. Encode directly from that file on a recovery worker.
ltx::Pages snapshotPages(RestoreSelection image) {
  return [image = std::move(image)](const ltx::Page& visit) {
    auto& h = image->image;
    auto lock = 1 + 0x40000000u / h.pageSize;
    for (uint64_t n = 1; n <= h.pageCount;) {
      auto bytes = image->read(n);
      KJ_REQUIRE(!bytes.empty() && !(bytes.size() % h.pageSize));
      for (size_t at = 0; at < bytes.size(); at += h.pageSize, ++n) {
        if (n != lock) visit(n, std::string_view(bytes).substr(at, h.pageSize));
      }
    }
  };
}

}  // namespace

RestoreDestination::RestoreDestination(RestoreCall call, RestoreIO::Reservation reservation,
    Term term, uint64_t ownerEpoch, std::unique_ptr<UploadStore> store)
    : call(std::move(call)), reservation(std::move(reservation)), term(term), epoch(ownerEpoch),
      store(std::move(store)), uploader(checked(this->store), ltx::codec(), ltx::checksums()) {
  auto& db = this->reservation.target;
  KJ_REQUIRE(term.generation == WRITE_GENERATION && term.number && epoch && !db.number &&
      db.object.objectId == state::databaseRootId(db.object.namespaceId) &&
      this->call.source == this->reservation.resolved.database && db != this->call.source,
      "invalid restore destination");
}

int64_t RestoreDestination::firstFileTime(const std::function<int64_t()>& now) {
  KJ_REQUIRE(busy && head.ownerEpoch == epoch && !head.firstFileMs, "no pending restore publication");
  if (!sampledMs) sampledMs = now();
  return *sampledMs;
}

class RestoreDestination::Port final: public RestoreTarget {
  RestoreDestination& owner;
  RestoreWorkers& workers;
  Lease lease;
  ScheduleRestore schedule;
  RestoreWindow window;
  RestoreSelection published;
  bool loaded = false;
  uint32_t first = 0;
  std::string buffer;
  uint32_t offered = 0;
  std::string_view offeredBytes;

  void check() const {
    KJ_REQUIRE(owner.busy && lease.current(), "lost restore ownership");
  }

  // Recovery reads the destination key, even when the original source
  // has expired. Never satisfy a target read with the source scratch.
  kj::Promise<void> recover(LocalPosition position) {
    auto point = owner.reservation.resolved;
    point.database = owner.reservation.target;
    KJ_REQUIRE(position.through == point.through && position.checksum == point.checksum &&
        position.term <= owner.term, "different destination position");
    auto image = co_await schedule(point.database, point);
    check();
    File expected{File::SNAPSHOT, 1, point.through, position.term};
    KJ_REQUIRE(bool(image) && image->request.resolved == point && image->lastFile == expected &&
        image->unixMs > 0 && image->image.through == point.through && image->image.checksum == point.checksum,
        "reserved first snapshot unavailable");
    auto& head = owner.head;
    if (head.firstFileMs) {
      KJ_REQUIRE(head.firstTerm == position.term && head.firstFileMs == image->unixMs &&
          head.image == image->image, "different first snapshot");
    }
    head = {std::max<uint64_t>(1, head.grant), image->image, past(image->image),
        image->unixMs, owner.epoch, position.term};
    published = std::move(image);
    first = 0;
    buffer.clear();
  }

  kj::Promise<bool> settle() {
    auto& binding = owner.reservation;
    return owner.uploader.settle({binding.target, {File::SNAPSHOT, 1, binding.resolved.through, owner.term}},
        lease.current);
  }

  struct Acquisition final: Attempt {
    Port& port;
    explicit Acquisition(Port& port): Attempt(port.owner.head, port.owner.term), port(port) {}

    kj::Promise<std::optional<Head>> publish(Head expected, Head completed, FileKey file) override {
      auto& owner = port.owner;
      port.check();
      KJ_REQUIRE(expected == acquired && owner.head == acquired && acquired.ownerEpoch == owner.epoch &&
          file.database == owner.reservation.target && file.file.term == term &&
          owner.staged && completed.image == owner.staged->image && completed.firstTerm == term &&
          completed.grant == acquired.grant, "superseded restore upload");
      auto current = [this] {
        return port.owner.head == acquired && port.lease.current();
      };
      RestoreUploader::Access access{owner.call.tenantId, current, port.lease.confirm,
          [&workers = port.workers](auto work) { return workers.stage(std::move(work)); }};
      auto& image = *completed.image;
      co_await owner.uploader.publish(file,
          {0, 0, image.pageSize, image.pageCount, 1, image.through, 0, completed.firstFileMs},
          image.checksum, snapshotPages(owner.staged), std::move(access));
      KJ_REQUIRE(current());
      // Release the source charge before admitting the destination
      // lookup. A single recovery slot suffices for an entire copy.
      owner.staged.reset();
      co_await port.recover({term, image.through, image.checksum});
      KJ_REQUIRE(owner.head == completed, "first file differs from this publication");
      co_return completed;
    }

    kj::Promise<void> release() override {
      auto& owner = port.owner;
      if (owner.head != acquired) co_return;
      co_await port.settle();
      if (owner.head == acquired) co_await port.lease.release();
    }
  };

public:
  Port(RestoreDestination& owner, RestoreWorkers& workers, Lease lease)
      : owner(owner), workers(workers), lease(std::move(lease)),
        schedule(workers.schedule(owner.call.tenantId)), window(workers.window()) {
    KJ_REQUIRE(!owner.busy && this->lease.current && this->lease.confirm && this->lease.release &&
        this->lease.current(), "busy or inactive restore owner");
    owner.busy = true;
  }

  ~Port() override { owner.busy = false; }

  kj::Promise<Head> load() override {
    check();
    if (!loaded) {
      // An earlier release may itself have lost the abort or probe reply.
      // If the first file landed after measurement, require a fresh open.
      auto visible = co_await settle();
      check();
      KJ_REQUIRE(!visible || lease.position.through, "restore measurement predates publication");
      if (lease.position.through) {
        owner.staged.reset();
        co_await recover(lease.position);
      } else {
        KJ_REQUIRE(lease.position == LocalPosition{} && !owner.head.firstFileMs, "lost destination history");
      }
      loaded = true;
    }
    co_return owner.head;
  }

  kj::Promise<std::optional<Head>> replace(Head expected, Head next, std::string bytes) override {
    check();
    if (!loaded || owner.head != expected) co_return std::nullopt;
    if (next.grant != expected.grant) {
      KJ_REQUIRE(bytes.empty() && next.grant && next.grant == expected.grant + 1);
      auto advanced = expected;
      advanced.grant = next.grant;
      KJ_REQUIRE(next == advanced, "grant changed restore data");
      co_await lease.confirm();
      check();
      if (owner.head != expected) co_return std::nullopt;
    } else {
      KJ_REQUIRE(offered && offered == expected.next && bytes == offeredBytes &&
          owner.staged && next.image == owner.staged->image && !expected.firstFileMs,
          "unverified restore page");
    }
    owner.head = next;
    co_return next;
  }

  kj::Promise<std::unique_ptr<Attempt>> acquireForRestore(Head expected) override {
    co_await lease.confirm();
    check();
    if (!loaded || !expected.grant || expected.firstFileMs || owner.head != expected) co_return nullptr;
    owner.head.ownerEpoch = owner.epoch;
    co_return std::make_unique<Acquisition>(*this);
  }

  kj::Promise<std::string> read(Head expected, uint32_t n) override {
    check();
    auto file = expected.firstFileMs ? published : owner.staged;
    KJ_REQUIRE(bool(file) && expected == owner.head && expected.image == file->image && n && n < expected.next);
    auto size = file->image.pageSize;
    if (!first || n < first || n - first >= buffer.size() / size) {
      buffer = co_await window(file, n);
      check();
      KJ_REQUIRE(expected == owner.head);
      first = n;
    }
    co_return buffer.substr(size_t(n - first) * size, size);
  }

  kj::Promise<bool> source(Bookmark point, RestorePages& output) {
    check();
    KJ_REQUIRE(point == owner.reservation.resolved && !owner.head.firstFileMs);
    auto file = co_await schedule(point.database, point);
    check();
    if (!file) co_return false;
    KJ_REQUIRE(file->request.resolved == point && file->request.requested == RestoreAddress(point));
    // Keep the existing prefix available through begin(). It is checked
    // by the copy digest before the new immutable file supplies its suffix.
    struct Staging final: RestorePages {
      Port& port;
      RestorePages& output;
      RestoreSelection file;
      Staging(Port& port, RestorePages& output, RestoreSelection file)
          : port(port), output(output), file(std::move(file)) {}
      kj::Promise<void> begin(const RestoreImage& image) override {
        co_await output.begin(image);
        port.check();
        port.owner.staged = file;
        port.first = 0;
        port.buffer.clear();
      }
      kj::Promise<void> page(uint32_t n, std::string_view bytes) override {
        port.offered = n;
        port.offeredBytes = bytes;
        KJ_DEFER({ port.offered = 0; port.offeredBytes = {}; });
        co_await output.page(n, bytes);
      }
    } staging(*this, output, file);
    co_return co_await streamRestore(std::move(file), point, staging, window);
  }
};

std::unique_ptr<RestoreCopy> RestoreDestination::open(const RestoreCall& request,
    const RestoreIO::Reservation& saved, RestoreWorkers& workers, Lease lease) {
  KJ_REQUIRE(request == call && saved == reservation, "wrong restore reservation");
  auto port = std::make_unique<Port>(*this, workers, std::move(lease));
  auto read = [target = port.get()](Bookmark point, RestorePages& sink) {
    return target->source(std::move(point), sink);
  };
  auto open = nodeRestoreCopy(std::move(read), [&port](RestoreCall, RestoreIO::Reservation) {
    return std::move(port);
  });
  return open(request, saved);
}

}  // namespace coworkerd::data
