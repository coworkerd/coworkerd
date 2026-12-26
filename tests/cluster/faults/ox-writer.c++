// Linked only against the matching workerd fork's factory test storage.
// The isolated caller supplies a fresh directory and two connected sockets.
#include <workerd/server/factory/coworkerd-durable-test-storage.h>
#include <workerd/server/factory/coworkerd-wal-wire.h>
#include "kernel-admission.h"
#include "kernel-image.h"

#include <iostream>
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

void write(int control, int frames, bool batch, bool fenced) {
  auto io = kj::setupAsyncIo();
  auto fs = kj::newDiskFilesystem();
  DurableStorage storage(fs->getCurrent().clone());
  auto socket = io.lowLevelProvider->wrapSocketFd(kj::OwnFd(frames));
  Channel channel(*socket, fenced);
  auto ns = kj::str(std::string(64, 'a').c_str());
  auto key = kj::str("coworkerd-do-root-v1-", ns);
  auto id = kj::str("0000000000000003", std::string(48, 'f').c_str());
  auto db = storage.open(key, id);
  auto log = storage.ship(key, {.objectName = kj::str("obj"), .storageId = kj::str(id)},
      *db, io.provider->getTimer(), channel, {}, 0);
  log->startPositions(0, kj::Function<void(const DurablePosition&)>([](const auto&) {}));
  auto check = KernelAdmission::check<SqliteDatabase>(std::make_shared<KernelAdmission>(kj::OwnFd(control)));
  db->setWalAdmission({kj::str(ns), kj::str(id), 0},
      [check = std::move(check)](const SqliteDatabase::WalProposal& request) -> SqliteDatabase::WalDecision {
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
}

}  // namespace

int main(int argc, char** argv) {
  KJ_REQUIRE(argc == 4);
  workerd::installSqliteCustomAllocator();
  std::string_view mode = argv[3];
  KJ_REQUIRE(mode == "single" || mode == "batch" || mode == "fenced");
  write(std::stoi(argv[1]), std::stoi(argv[2]), mode == "batch" || mode == "fenced", mode == "fenced");
}
