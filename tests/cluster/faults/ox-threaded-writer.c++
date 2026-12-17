// Direct threaded kernel process used only by the disposable-bucket fixture.
#include <workerd/io/actor-sqlite.h>
#include <workerd/io/io-gate.h>
#include <workerd/server/factory/coworkerd-threaded-wal.h>
#include <workerd/util/sqlite-metadata.h>
#include "kernel-image.h"

#include <fcntl.h>
#include <iostream>
#include <unistd.h>

int main(int argc, char** argv) {
  using namespace workerd;
  using namespace workerd::server;
  bool reopen = argc == 3 && std::string_view(argv[2]) == "reopen";
  KJ_REQUIRE(argc == 2 || reopen || (argc == 3 && std::string_view(argv[2]) == "dispatch"));
  auto io = kj::setupAsyncIo();
  auto fs = kj::newDiskFilesystem();
  auto& timer = io.provider->getTimer();
  // The descriptor had to survive exec. Restore the flag as in the
  // threaded server before WalWire wraps it with ALREADY_CLOEXEC.
  auto fd = std::stoi(argv[1]);
  KJ_REQUIRE(fd > STDERR_FILENO);
  KJ_SYSCALL(fcntl(fd, F_SETFD, FD_CLOEXEC));
  int flags;
  KJ_SYSCALL(flags = fcntl(fd, F_GETFD));
  KJ_REQUIRE(flags & FD_CLOEXEC);
  ThreadedWalLog log(fd, reopen ? 8 : 7, 10 * kj::SECONDS);
  auto ready = [&]() -> kj::Promise<void> {
    while (!log.ready()) co_await timer.afterDelay(kj::MILLISECONDS);
  };
  timer.timeoutAfter(15 * kj::SECONDS, ready()).wait(io.waitScope);
  bool drain = false, shared = reopen, pair = false, split = false;
  bool alarm = false, clear = false, erase = false;
  if (argc == 3) {
    // The process is ready, but the node has not yet dispatched an
    // invocation. This private fixture delivers it on stdin.
    std::cout << "ready" << std::endl;
    std::string event;
    std::getline(std::cin, event);
    drain = event == "run-close";
    pair = event == "run-pair";
    split = event == "run-split";
    clear = event == "run-alarm-clear";
    alarm = clear || event == "run-alarm";
    erase = event == (reopen ? "read-clear" : "run-clear");
    if (!reopen) shared = pair || split || alarm || erase || event == "run-shared";
    KJ_REQUIRE((reopen ? erase || event == "read" : drain || shared || event == "run"));
  }
  DurableStorage storage(shared ? fs->getCurrent().openSubdir(kj::Path({"ox-stack", "do"}), kj::WriteMode::MODIFY)
                                : fs->getCurrent().clone());
  auto close = kj::newPromiseAndFulfiller<uint64_t>();
  auto home = log.attachHome([&](uint64_t id, ThreadedWalLog::CloseReason reason) {
    KJ_REQUIRE(drain && reason == ThreadedWalLog::CloseReason::DRAIN && close.fulfiller->isWaiting());
    close.fulfiller->fulfill(kj::mv(id));
  });
  // Keep a different tenant's empty root attached to the same Home
  // while the next root commits. Deliberately reuse the object id.
  ThreadedWalLog::PreparedOpen::Writer empty;
  if (pair) {
    auto key = kj::str("coworkerd-do-root-v1-", std::string(64, 'b').c_str());
    auto object = kj::str(std::string(64, 'b').c_str(), "/0000000000000003", std::string(48, 'f').c_str(), "/1");
    auto storageId = kj::str("79ff91c50ef6d95313cdee25309f4478ec2e5a5b8667a84aa9c801551bdcf221");
    auto image = storage.walImage(key, storageId, 0);
    auto first = log.prepareOpen(kj::mv(image.storageKey), 1, 0).wait(io.waitScope);
    empty = first.open(storage, key, {.objectName = kj::mv(object), .storageId = kj::mv(storageId)},
        SqliteObserver::DEFAULT, timer, *home, 0, 64u << 20, kj::maxValue, {});
    auto initial = readDurableAlarm(*empty.database);
    KJ_REQUIRE(initial == kj::none && !empty.shipper->position().through);
    empty.shipper->reportAlarm(initial);
    home->waitForOpen(empty.shipper->getOpenId(), timer).wait(io.waitScope);
    empty.shipper->reportActorReset("DO_CODE_UPDATED"_kj);
  }
  auto unique = kj::str("coworkerd-do-root-v1-", std::string(64, 'a').c_str());
  auto name = kj::str(std::string(64, 'a').c_str(), "/0000000000000003", std::string(48, 'f').c_str(), "/1");
  // Independent durableHostId vector for this namespace and data epoch.
  auto id = kj::str("3889297b898775418e556aa3d2061766c4501e52208a4aaf08d941e79bac9c16");
  auto wal = storage.walImage(unique, id, 0);
  auto reserved = log.prepareOpen(kj::mv(wal.storageKey), 1, 0).wait(io.waitScope);
  auto writer = reserved.open(storage, unique, {.objectName = kj::mv(name), .storageId = kj::str(id)},
      SqliteObserver::DEFAULT, timer, *home, 0, 64u << 20, kj::maxValue, {});
  auto& shipper = *writer.shipper;
  // makeDurableActor reports the stored alarm on every root open,
  // including a new database without an alarm.
  shipper.reportAlarm(readDurableAlarm(*writer.database));
  home->waitForOpen(shipper.getOpenId(), timer).wait(io.waitScope);
  KJ_REQUIRE(writer.database->hasWalAdmission());
  if (reopen) {
    KJ_REQUIRE(shipper.position().through == 2 && !shipper.position().frames);
    if (erase) {
      KJ_REQUIRE(writer.database->run("PRAGMA page_count").getInt(0) == 1 &&
          writer.database->run("SELECT name FROM sqlite_schema").isDone());
    } else {
      auto row = writer.database->run("SELECT value, length(payload), count(*) FROM proof");
      KJ_REQUIRE(row.getInt(0) == 42 && row.getInt(1) == 150000 && row.getInt(2) == 1);
    }
    auto sum = coworkerd::data::kernelChecksum(shipper.snapshot());
    std::cout << "reopened 2 " << sum << std::endl;
    return 0;
  }
  KJ_REQUIRE(shipper.position().through == 0);
  auto confirmed = [&](uint64_t number) {
    KJ_REQUIRE(!shipper.hasPendingWrites() && shipper.position().through == number);
    auto sum = coworkerd::data::kernelChecksum(shipper.snapshot());
    std::cout << "confirmed " << number << ' ' << sum << std::endl;
  };
  auto publish = [&](uint64_t number) {
    shipper.onCommit().wait(io.waitScope);
    confirmed(number);
  };
  if (erase) {
    auto& db = *writer.database;
    db.run("BEGIN; CREATE TABLE proof(value INTEGER, payload BLOB); "
           "INSERT INTO proof VALUES(42,randomblob(150000)); COMMIT");
    publish(1);
    KJ_REQUIRE(db.run("PRAGMA page_count").getInt(0) > 1 &&
        db.run("SELECT length(payload) FROM proof").getInt(0) == 150000);

    // No facets in this case. Exercise the actor's implicit transaction
    // and ordinary confirmation callback on the original open.
    OutputGate gate;
    ActorSqlite actor(kj::mv(writer.database), gate,
        [owner = kj::mv(writer.shipper)](SpanParent) mutable { return owner->onCommit(); });
    auto result = actor.deleteAll({}, nullptr);
    KJ_REQUIRE_NONNULL(result.backpressure).wait(io.waitScope);
    gate.wait(nullptr).wait(io.waitScope);
    confirmed(2);
    KJ_REQUIRE(db.run("PRAGMA page_count").getInt(0) == 1 &&
        db.run("SELECT name FROM sqlite_schema").isDone());
    shipper.onCheckpointAsked();
    KJ_REQUIRE(!shipper.position().frames && shipper.position().through == 2);
    return 0;
  }
  if (alarm) {
    SqliteMetadata metadata(*writer.database);
    auto time = kj::UNIX_EPOCH + 1234 * kj::MILLISECONDS;
    writer.database->run("BEGIN");
    writer.database->run("CREATE TABLE proof(value INTEGER, payload BLOB)");
    if (clear) metadata.setAlarm(time, false);
    writer.database->run("COMMIT");
    // In the clear case ship both SQLite commits together. Only the
    // first has a setter, and the final image has no alarm.
    if (!clear) publish(1);
    writer.database->run("BEGIN");
    writer.database->run("INSERT INTO proof VALUES(42,randomblob(150000))");
    metadata.setAlarm(clear ? kj::Maybe<kj::Date>() : time, false);
    writer.database->run("COMMIT");
  } else if (split) {
    // Each transaction adds 40 MiB on distinct pages. The random
    // payloads defeat compression without one oversized SQL value.
    for (int value: {20, 22}) {
      writer.database->run("BEGIN");
      if (value == 20) writer.database->run("CREATE TABLE proof(value INTEGER, payload BLOB)");
      for (unsigned i = 0; i < 40; ++i) {
        writer.database->run("INSERT INTO proof VALUES(?, randomblob(1048576))", i ? 0 : value);
      }
      writer.database->run("COMMIT");
      if (value == 20) publish(1);
    }
  } else {
    writer.database->run("CREATE TABLE proof(value INTEGER, payload BLOB)");
    publish(1);
    writer.database->run("INSERT INTO proof VALUES(42,randomblob(150000))");
  }
  publish(2);
  KJ_REQUIRE(writer.database->run("SELECT SUM(value) FROM proof").getInt(0) == 42);
  shipper.onCheckpointAsked();
  KJ_REQUIRE(!shipper.position().frames && shipper.position().through == 2);
  if (alarm) {
    // The fixture kills this child after confirmation and before a live
    // notification. Only the metadata captured at admission survives.
    std::cout << "before-alarm-report" << std::endl;
    std::string unexpected;
    std::getline(std::cin, unexpected);
    KJ_FAIL_REQUIRE("expected process termination before alarm notification");
  }
  if (pair) {
    KJ_REQUIRE(shipper.getOpenId() != empty.shipper->getOpenId() &&
        !empty.shipper->position().through && !empty.shipper->hasPendingWrites());
  }
  if (drain) {
    shipper.reportActorReset("DO_CODE_UPDATED"_kj);
    std::cout << "checkpointed" << std::endl;
    auto id = timer.timeoutAfter(10 * kj::SECONDS, kj::mv(close.promise)).wait(io.waitScope);
    KJ_REQUIRE(id == shipper.getOpenId());
    writer.shipper = nullptr;
    writer.database = nullptr;
    KJ_REQUIRE(!home->hasRegistrations() && !log.unconfirmedCloseIdentities());
    std::string exit;
    std::getline(std::cin, exit);
    KJ_REQUIRE(exit == "exit");
  }
}
