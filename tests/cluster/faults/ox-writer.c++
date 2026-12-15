// Linked only against the matching workerd fork's factory test storage.
// The isolated caller supplies a fresh directory and two connected sockets.
#include <workerd/server/factory/coworkerd-durable-test-storage.h>
#include <workerd/server/factory/coworkerd-wal-wire.h>
#include "kernel-admission.h"
#include "kernel-image.h"

#include <iostream>
#include <type_traits>
#include <unistd.h>

namespace {
using namespace workerd;
using namespace workerd::server;
using namespace coworkerd::data;

class Channel final: public DurableWalChannel {
public:
  Channel(kj::AsyncIoStream& stream, bool fenced, uint64_t id = 23)
      : stream(stream), fenced(fenced), id(id) {}
  kj::PromiseFulfillerPair<void> disconnected = kj::newPromiseAndFulfiller<void>();
  bool unanswered = false;
  bool enabled() const override { return true; }
  uint64_t nextRequest() override { return ++last; }
  uint64_t registerShipper(DurableLogShipper&) override { return id; }
  void unregisterShipper(DurableLogShipper&) override {}
  void send(uint64_t, kj::Array<kj::byte>) override {}
  kj::Promise<void> sendFrames(DurableLogShipper& shipper, kj::Array<kj::byte> bytes,
      uint64_t request, kj::Timer&) override {
    co_await stream.write(bytes.asPtr());
    kj::byte reply[14];
    auto n = co_await stream.tryRead(reply, sizeof(reply), sizeof(reply));
    if (fenced) {
      KJ_REQUIRE(!n, "fenced writer received a reply");
      unanswered = true;
      disconnected.fulfiller->fulfill();
      co_await kj::Promise<void>(kj::NEVER_DONE);
    }
    KJ_REQUIRE(n == sizeof(reply) && reply[0] == 10 && !reply[1] && !reply[2] && !reply[3] &&
        reply[4] == 1 && !reply[13], "missing owner confirmation");
    uint64_t echoed = 0;
    for (size_t i = 0; i < 8; ++i) echoed |= uint64_t(reply[5 + i]) << (8 * i);
    KJ_REQUIRE(echoed == request, "unrelated shipper receipt");
    shipper.onAcked(request);
  }

private:
  kj::AsyncIoStream& stream;
  bool fenced;
  uint64_t id;
  uint64_t last = 0;
};

// Private, local fixture transport. There is no change to the kernel's
// WAL messages or the peer protocol. The first writer leaves one real
// SQLite commit beyond the sealed prefix, with no owner grant or ACK.
class Tail final: public SqliteDatabase::WalReservation {
public:
  void checkLive() override { checked = true; }
  void settle(SqliteDatabase::WalOutcome outcome) noexcept override {
    if (!checked || outcome != SqliteDatabase::WalOutcome::COMMITTED) std::abort();
  }
private:
  bool checked = false;
};

void saveCursor(const kj::Directory& directory, const DurablePosition& cursor, uint64_t checksum) {
  auto file = directory.replaceFile(kj::Path({"position"}), kj::WriteMode::CREATE | kj::WriteMode::MODIFY);
  std::array<uint64_t, 5> point{cursor.openId, cursor.through, cursor.pageSize, cursor.frames, checksum};
  file->get().writeAll(kj::arrayPtr(point.data(), point.size()).asBytes());
  file->get().write(sizeof(point), kj::arrayPtr(cursor.end.data(), cursor.end.size()));
  file->get().write(sizeof(point) + cursor.end.size(),
      kj::arrayPtr(cursor.database.data(), cursor.database.size()).asBytes());
  file->get().sync();
  file->commit();
  directory.sync();
}

void write(int control, int frames, bool batch, bool fenced, bool record, bool checkpoint) {
  auto io = kj::setupAsyncIo();
  auto fs = kj::newDiskFilesystem();
  DurableStorage storage(fs->getCurrent().clone());
  auto socket = io.lowLevelProvider->wrapSocketFd(kj::OwnFd(frames));
  Channel channel(*socket, fenced);
  auto ns = kj::str(std::string(64, 'a').c_str());
  auto key = kj::str("coworkerd-do-root-v1-", ns);
  auto id = kj::str("0000000000000003", std::string(48, 'f').c_str());
  KernelCheckpoint<DurablePosition> checkpointed([&](const auto& position, uint64_t checksum) {
    saveCursor(fs->getCurrent(), position, checksum);
  });
  auto db = storage.open(key, id);
  auto log = storage.ship(key, {.objectName = kj::str("obj"), .storageId = kj::str(id)},
      *db, io.provider->getTimer(), channel, {}, 0);
  log->startPositions(0, kj::Function<void(const DurablePosition&)>(
      [&](const auto& base) { checkpointed.backfilled(base); }));
  bool tail = false;
  auto check = KernelAdmission::check<SqliteDatabase>(std::make_shared<KernelAdmission>(kj::OwnFd(control)));
  db->setWalAdmission({kj::str(ns), kj::str(id), 0},
      [&, check = std::move(check)](const SqliteDatabase::WalProposal& request) -> SqliteDatabase::WalDecision {
    if (tail) return {request.attempt, kj::Own<SqliteDatabase::WalReservation>(kj::heap<Tail>())};
    return check(request);
  });
  auto publish = [&](uint64_t through) {
    log->onCommit().wait(io.waitScope);
    KJ_REQUIRE(!log->hasPendingWrites());
    auto image = log->snapshot();
    KJ_REQUIRE(image.through() == through);
    std::cout << "confirmed " << through << " " << kernelChecksum(image) << std::endl;
  };
  db->run("CREATE TABLE proof(value INTEGER, payload BLOB)");
  if (!batch) publish(1);
  db->run("INSERT INTO proof VALUES(42,randomblob(150000))");
  if (fenced) {
    auto receipt = log->onCommit();
    kj::mv(receipt).exclusiveJoin(kj::mv(channel.disconnected.promise)).wait(io.waitScope);
    KJ_REQUIRE(channel.unanswered && log->hasPendingWrites());
    std::cout << "unconfirmed 2" << std::endl;
  } else {
    publish(2);
  }
  KJ_REQUIRE(db->run("SELECT SUM(value) FROM proof").getInt(0) == 42);
  if (record) {
    auto saved = log->position();
    auto sum = kernelChecksum(log->snapshot());
    if (checkpoint) {
      log->onCheckpointAsked();
      KJ_REQUIRE(log->position() == saved);
    }
    KJ_REQUIRE(checkpointed.record(*log, saved, sum));
    saved = log->position();
    KJ_REQUIRE((saved.frames == 0) == checkpoint);
    tail = true;
    db->run("INSERT INTO proof(value) VALUES(99)");
    KJ_REQUIRE(log->position().frames == saved.frames + 1);
    _exit(0);  // Do not checkpoint the unrecorded tail during teardown.
  }
}

template <typename Byte, typename Transfer>
void exchangeBytes(int fd, Byte* buffer, size_t length, Transfer transfer) {
  auto pos = reinterpret_cast<std::conditional_t<std::is_const_v<Byte>, const char, char>*>(buffer);
  while (length) {
    auto n = transfer(fd, pos, length);
    if (n < 0 && errno == EINTR) continue;
    KJ_REQUIRE(n > 0, "interrupted test writer exchange");
    length -= n;
    pos += n;
  }
}

void resume(int control, int frames) {
  auto io = kj::setupAsyncIo();
  auto fs = kj::newDiskFilesystem();
  auto& dir = fs->getCurrent();
  auto ns = kj::str(std::string(64, 'a').c_str());
  auto key = kj::str("coworkerd-do-root-v1-", ns);
  auto id = kj::str("0000000000000003", std::string(48, 'f').c_str());
  std::array<uint64_t, 2> request;
  exchangeBytes(control, request.data(), sizeof(request), ::read);
  auto file = dir.openFile(kj::Path({"position"}));
  std::array<uint64_t, 5> point;
  auto data = file->readAllBytes();
  DurablePosition saved{};
  KJ_REQUIRE(data.size() > sizeof(point) + saved.end.size());
  memcpy(point.data(), data.begin(), sizeof(point));
  memcpy(saved.end.data(), data.begin() + sizeof(point), saved.end.size());
  auto name = data.asChars().slice(sizeof(point) + saved.end.size());
  saved.database = std::string(name.begin(), name.size());
  saved.openId = point[0];
  saved.through = point[1];
  saved.pageSize = point[2];
  saved.frames = point[3];
  KJ_REQUIRE(point[0] == 23 && saved.through == request[0] && request[1] == point[4] &&
      saved.pageSize == point[2] && saved.frames == point[3]);

  DurableStorage storage(dir.clone());
  auto wal = storage.walImage(key, id, 0);
  auto before = readDurableWalPosition(dir, wal.path);
  KJ_REQUIRE(before.frames == saved.frames + 1);
  auto [db, prepared] = reopenKernelPrefix(saved, request[1], [&](auto& position, auto verify) {
    DurableStorage::Reopen reopen{position, [&](const DurableSnapshot& snapshot) { return verify(snapshot); }};
    return storage.open(key, id, SqliteObserver::DEFAULT, 0, 0, kj::maxValue, {}, reopen);
  }, [&] { return readDurableWalPosition(dir, wal.path); });

  auto socket = io.lowLevelProvider->wrapSocketFd(kj::OwnFd(frames));
  Channel channel(*socket, false, 24);
  auto log = storage.ship(key, {.objectName = kj::str("obj"), .storageId = kj::str(id)},
      *db, io.provider->getTimer(), channel, prepared, 0);
  log->startPositions(saved.through, kj::Function<void(const DurablePosition&)>([](auto&) {}));
  {
    auto pin = log->snapshot();
    KJ_REQUIRE(kernelChecksum(pin) == request[1] && pin.through() == saved.through);
    std::array<uint64_t, 4> header{pin.pageSize(), pin.pageCount(), prepared.frames, before.frames};
    exchangeBytes(control, header.data(), sizeof(header), ::write);
    if (prepared.frames) {
      exchangeBytes(control, prepared.header.data(), prepared.header.size(), ::write);
      exchangeBytes(control, saved.end.data(), saved.end.size(), ::write);
    }
    uint32_t next = 1;
    kernelPages(pin)([&](uint32_t n, std::string_view page) {
      if (next == 0x40000000u / pin.pageSize() + 1) ++next;
      KJ_REQUIRE(n == next++ && page.size() == pin.pageSize());
      exchangeBytes(control, page.data(), page.size(), ::write);
    });
  }
  char serve;
  exchangeBytes(control, &serve, 1, ::read);
  KJ_REQUIRE(serve == 's' && db->run("SELECT SUM(value) FROM proof").getInt(0) == 42);
  db->setWalAdmission({kj::str(ns), kj::str(id), 0}, KernelAdmission::check<SqliteDatabase>(
      std::make_shared<KernelAdmission>(kj::OwnFd(control))));
  db->run("INSERT INTO proof(value) VALUES(7)");
  log->onCommit().wait(io.waitScope);
  KJ_REQUIRE(!log->hasPendingWrites() && log->position().frames == prepared.frames + 1 &&
      db->run("SELECT SUM(value) FROM proof").getInt(0) == 49);
  auto actual = dir.openFile(wal.path)->readAllBytes();
  auto length = saved.pageSize + 24;
  auto frame = actual.slice(32 + uint64_t(prepared.frames) * length);
  KJ_REQUIRE(frame.size() == length);
  dir.openFile(kj::Path({"next.frame"}), kj::WriteMode::CREATE)->writeAll(frame);
  std::cout << "reopened " << before.frames << " " << prepared.frames << " " << log->position().frames
      << " " << kernelChecksum(log->snapshot()) << std::endl;
}
}  // namespace

int main(int argc, char** argv) {
  KJ_REQUIRE(argc == 4);
  workerd::installSqliteCustomAllocator();
  std::string_view mode = argv[3];
  if (mode == "resume") {
    resume(std::stoi(argv[1]), std::stoi(argv[2]));
    return 0;
  }
  bool record = mode == "record" || mode == "record-base";
  KJ_REQUIRE(mode == "single" || mode == "batch" || mode == "fenced" || record);
  write(std::stoi(argv[1]), std::stoi(argv[2]), mode == "batch" || mode == "fenced",
      mode == "fenced", record, mode == "record-base");
}
