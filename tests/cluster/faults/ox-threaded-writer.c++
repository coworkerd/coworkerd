// Direct threaded kernel process used only by the disposable-bucket fixture.
#include <workerd/server/factory/coworkerd-threaded-wal.h>
#include "kernel-image.h"

#include <fcntl.h>
#include <iostream>
#include <unistd.h>

int main(int argc, char** argv) {
  using namespace workerd;
  using namespace workerd::server;
  KJ_REQUIRE(argc == 2);
  auto io = kj::setupAsyncIo();
  auto fs = kj::newDiskFilesystem();
  auto& timer = io.provider->getTimer();
  DurableStorage storage(fs->getCurrent().clone());
  // The descriptor had to survive exec. Restore the flag as in the
  // threaded server before WalWire wraps it with ALREADY_CLOEXEC.
  auto fd = std::stoi(argv[1]);
  KJ_REQUIRE(fd > STDERR_FILENO);
  KJ_SYSCALL(fcntl(fd, F_SETFD, FD_CLOEXEC));
  int flags;
  KJ_SYSCALL(flags = fcntl(fd, F_GETFD));
  KJ_REQUIRE(flags & FD_CLOEXEC);
  ThreadedWalLog log(fd, 7, 10 * kj::SECONDS);
  auto ready = [&]() -> kj::Promise<void> {
    while (!log.ready()) co_await timer.afterDelay(kj::MILLISECONDS);
  };
  timer.timeoutAfter(15 * kj::SECONDS, ready()).wait(io.waitScope);
  auto home = log.attachHome([](uint64_t, ThreadedWalLog::CloseReason) {
    KJ_FAIL_REQUIRE("unexpected close during write");
  });
  auto unique = kj::str("coworkerd-do-root-v1-", std::string(64, 'a').c_str());
  auto name = kj::str(std::string(64, 'a').c_str(), "/0000000000000003", std::string(48, 'f').c_str(), "/1");
  // Independent durableHostId vector for this namespace and data epoch.
  auto id = kj::str("3889297b898775418e556aa3d2061766c4501e52208a4aaf08d941e79bac9c16");
  auto wal = storage.walImage(unique, id, 0);
  auto reserved = log.prepareOpen(kj::mv(wal.storageKey), 1, 0).wait(io.waitScope);
  auto writer = reserved.open(storage, unique, {.objectName = kj::mv(name), .storageId = kj::str(id)},
      SqliteObserver::DEFAULT, timer, *home, 0, 64u << 20, kj::maxValue, {});
  auto& shipper = *writer.shipper;
  home->waitForOpen(shipper.getOpenId(), timer).wait(io.waitScope);
  KJ_REQUIRE(writer.database->hasWalAdmission() && shipper.position().through == 0);
  auto publish = [&](uint64_t number) {
    shipper.onCommit().wait(io.waitScope);
    KJ_REQUIRE(!shipper.hasPendingWrites() && shipper.position().through == number);
    auto sum = coworkerd::data::kernelChecksum(shipper.snapshot());
    std::cout << "confirmed " << number << ' ' << sum << std::endl;
  };
  writer.database->run("CREATE TABLE proof(value INTEGER, payload BLOB)");
  publish(1);
  writer.database->run("INSERT INTO proof VALUES(42,randomblob(150000))");
  publish(2);
  KJ_REQUIRE(writer.database->run("SELECT SUM(value) FROM proof").getInt(0) == 42);
  shipper.onCheckpointAsked();
  KJ_REQUIRE(!shipper.position().frames && shipper.position().through == 2);
}
